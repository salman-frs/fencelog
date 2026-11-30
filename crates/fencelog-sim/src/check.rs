use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use fencelog_core::format::{Chunk, ChunkHeader, Segment, SegmentHeader};
use fencelog_core::{ChunkId, Manifest, SegmentId};

use crate::store::SimStore;
use crate::world::History;

pub(crate) struct FinalLog {
    pub(crate) trim_before: u64,
    /// Every live record by offset.
    pub(crate) records: BTreeMap<u64, Bytes>,
    pub(crate) stale_segments: u64,
}

/// Reads the store directly and checks the protocol invariants on what it holds.
pub(crate) fn check_final_log(store: &SimStore, history: &History) -> Result<FinalLog, String> {
    let manifest = store.manifest().ok_or("the log has no manifest")?;
    let manifest = Manifest::decode(manifest).map_err(|e| e.to_string())?;
    check_collected(store, history, &manifest)?;

    let mut log = LiveLog {
        manifest: &manifest,
        records: BTreeMap::new(),
        payloads: BTreeSet::new(),
        stale_segments: 0,
    };
    log.read_chunks(store)?;
    log.read_segments(store)?;

    for (what, seen) in [
        ("acknowledged", &history.acked),
        ("delivered", &history.observed),
    ] {
        for (offset, payload) in seen.range(manifest.trim_before..) {
            if log.records.get(offset) != Some(payload) {
                return Err(format!("{what} offset {offset} is not in the final log"));
            }
        }
    }

    Ok(FinalLog {
        trim_before: manifest.trim_before,
        records: log.records,
        stale_segments: log.stale_segments,
    })
}

/// Whether a data segment counts, by the rule in spec/format.md rather than the core's
/// implementation: each of the `depends_on` slots before it holds a data segment of the same
/// writer, or lies below the floor.
fn counts(
    headers: &BTreeMap<SegmentId, SegmentHeader>,
    floor: SegmentId,
    header: &SegmentHeader,
) -> bool {
    let depends_from = header.segment.0 - u64::from(header.depends_on);
    !header.is_fence()
        && (depends_from.max(floor.0)..header.segment.0).all(|slot| {
            headers
                .get(&SegmentId(slot))
                .is_some_and(|before| !before.is_fence() && before.writer_id == header.writer_id)
        })
}

/// Counting segments that `chunk` replaces, as first created in each slot.
pub(crate) fn counting_segments(
    created: &BTreeMap<SegmentId, Bytes>,
    chunk: &ChunkHeader,
) -> Result<u64, String> {
    let mut headers = BTreeMap::new();
    for (&slot, body) in created.range(chunk.first_segment..chunk.end_segment) {
        let header = SegmentHeader::decode(body).map_err(|e| e.to_string())?;
        headers.insert(slot, header);
    }
    let counting = headers
        .values()
        .filter(|header| counts(&headers, chunk.first_segment, header))
        .count();
    Ok(counting as u64)
}

/// Only objects that were deleted at least once and then created again by a late write may
/// exist below the collected bounds, and only fences among the segments.
fn check_collected(store: &SimStore, history: &History, manifest: &Manifest) -> Result<(), String> {
    let collected_segments = store
        .segment_ids()
        .filter(|&s| s < manifest.segments_collected_before);
    for segment in collected_segments {
        let header =
            SegmentHeader::decode(store.segment(segment).unwrap()).map_err(|e| e.to_string())?;
        if !header.is_fence() && !history.deleted_segments.contains(&segment) {
            return Err(format!("data segment {segment} survived collection"));
        }
    }
    let collected_chunks = store
        .chunk_ids()
        .filter(|&c| c < manifest.chunks_collected_before);
    for chunk in collected_chunks {
        if !history.deleted_chunks.contains(&chunk) {
            return Err(format!("chunk {chunk} survived collection"));
        }
    }
    Ok(())
}

struct LiveLog<'a> {
    manifest: &'a Manifest,
    records: BTreeMap<u64, Bytes>,
    payloads: BTreeSet<Bytes>,
    stale_segments: u64,
}

impl LiveLog<'_> {
    /// The live chunks exist, replace consecutive runs of segments up to the segment floor, and
    /// hold consecutive offsets up to `compacted_before`.
    fn read_chunks(&mut self, store: &SimStore) -> Result<(), String> {
        let manifest = self.manifest;
        let mut next_segment: Option<SegmentId> = None;
        let mut next_offset: Option<u64> = None;
        for number in manifest.chunk_floor.0..manifest.next_chunk.0 {
            let slot = ChunkId(number);
            let body = store
                .chunk(slot)
                .ok_or(format!("live chunk {slot} is missing"))?;
            let Chunk { header, records } =
                Chunk::decode(body.clone()).map_err(|e| e.to_string())?;
            if header.log_id != manifest.log_id || header.chunk != slot {
                return Err(format!("chunk {slot} has a foreign header"));
            }
            if next_segment.is_some_and(|expected| header.first_segment != expected) {
                return Err(format!("chunk {slot} does not follow the chunk before it"));
            }
            next_segment = Some(header.end_segment);
            if header.record_count == 0 {
                continue;
            }
            match next_offset {
                Some(expected) if header.first_offset != expected => {
                    return Err(format!(
                        "chunk {slot} starts at {} instead of {expected}",
                        header.first_offset
                    ));
                }
                None if header.first_offset > manifest.trim_before => {
                    return Err(format!("first live chunk {slot} starts after trim_before"));
                }
                _ => {}
            }
            self.insert(header.first_offset, records)?;
            next_offset = Some(header.end_offset());
        }
        if next_segment.is_some_and(|end| end != manifest.segment_floor) {
            return Err("the live chunks do not end at the segment floor".into());
        }
        let compacted_before = next_offset.unwrap_or(manifest.trim_before);
        if compacted_before != manifest.segments_from() {
            return Err(format!(
                "the live chunks end at {compacted_before}, not at {}",
                manifest.segments_from()
            ));
        }
        Ok(())
    }

    /// Segments from the floor exist without gaps, and those that count continue the chunks.
    /// A data segment that does not count starts past the end of the counting segments before
    /// it, so that searches by offset never pass the segment that holds their offset.
    fn read_segments(&mut self, store: &SimStore) -> Result<(), String> {
        let manifest = self.manifest;
        let floor = manifest.segment_floor;
        let live: Vec<SegmentId> = store.segment_ids().filter(|&s| s >= floor).collect();
        for (index, segment) in live.iter().enumerate() {
            if segment.0 != floor.0 + index as u64 {
                return Err(format!("segment {segment} exists after a missing segment"));
            }
        }
        let mut headers = BTreeMap::new();
        for &segment in &live {
            let body = store.segment(segment).unwrap();
            let header = SegmentHeader::decode(body).map_err(|e| e.to_string())?;
            if header.log_id != manifest.log_id || header.segment != segment {
                return Err(format!("segment {segment} has a foreign header"));
            }
            headers.insert(segment, header);
        }
        let has_live_chunks = manifest.compacted_before > manifest.trim_before;
        let mut next_offset = has_live_chunks.then_some(manifest.compacted_before);
        let mut highest_epoch = 0;
        for segment in live {
            let body = store.segment(segment).unwrap().clone();
            let Segment { header, records } = Segment::decode(body).map_err(|e| e.to_string())?;
            if header.is_fence() {
                highest_epoch = highest_epoch.max(header.epoch);
                continue;
            }
            if !counts(&headers, floor, &header) {
                self.stale_segments += 1;
                if next_offset.is_some_and(|end| header.first_offset <= end) {
                    return Err(format!(
                        "stale segment {segment} starts at {}, within the log",
                        header.first_offset
                    ));
                }
                continue;
            }
            match next_offset {
                Some(expected) if header.first_offset != expected => {
                    return Err(format!(
                        "segment {segment} starts at {} instead of {expected}",
                        header.first_offset
                    ));
                }
                None if header.first_offset > manifest.trim_before => {
                    return Err(format!(
                        "first live segment {segment} starts after trim_before"
                    ));
                }
                _ => {}
            }
            if header.epoch < highest_epoch {
                return Err(format!(
                    "data segment {segment} from epoch {} follows epoch {highest_epoch}",
                    header.epoch
                ));
            }
            highest_epoch = highest_epoch.max(header.epoch);
            self.insert(header.first_offset, records)?;
            next_offset = Some(header.end_offset());
        }
        if next_offset.is_some_and(|end| end < manifest.trim_before) {
            return Err("trim_before is past the end of the log".into());
        }
        Ok(())
    }

    fn insert(&mut self, first_offset: u64, records: Vec<Bytes>) -> Result<(), String> {
        for (offset, payload) in (first_offset..).zip(records) {
            if offset < self.manifest.trim_before {
                continue;
            }
            if !self.payloads.insert(payload.clone()) {
                return Err(format!("payload {payload:?} appears twice"));
            }
            self.records.insert(offset, payload);
        }
        Ok(())
    }
}
