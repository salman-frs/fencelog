use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use fencelog_core::format::{Segment, SegmentHeader};
use fencelog_core::{Manifest, SegmentId};

use crate::store::SimStore;
use crate::world::History;

pub(crate) struct FinalLog {
    pub(crate) trim_before: u64,
    /// Every live record by offset.
    pub(crate) records: BTreeMap<u64, Bytes>,
}

/// Reads the store directly and checks the protocol invariants on what it holds.
pub(crate) fn check_final_log(store: &SimStore, history: &History) -> Result<FinalLog, String> {
    let manifest = store.manifest().ok_or("the log has no manifest")?;
    let manifest = Manifest::decode(manifest).map_err(|e| e.to_string())?;
    let segments: Vec<SegmentId> = store.segment_ids().collect();

    for &segment in segments.iter().filter(|&&s| s < manifest.collected_before) {
        let header =
            SegmentHeader::decode(store.segment(segment).unwrap()).map_err(|e| e.to_string())?;
        if !header.is_fence() && !history.deleted.contains(&segment) {
            return Err(format!("data segment {segment} survived collection"));
        }
    }

    let live: Vec<SegmentId> = segments
        .into_iter()
        .filter(|&s| s >= manifest.trim_segment)
        .collect();
    for (index, segment) in live.iter().enumerate() {
        if segment.0 != manifest.trim_segment.0 + index as u64 {
            return Err(format!("segment {segment} exists after a missing segment"));
        }
    }

    let mut records = BTreeMap::new();
    let mut payloads = BTreeSet::new();
    let mut next_offset = None;
    let mut highest_epoch = 0;
    for segment in live {
        let body = store.segment(segment).unwrap().clone();
        let Segment {
            header,
            records: data,
        } = Segment::decode(body).map_err(|e| e.to_string())?;
        if header.log_id != manifest.log_id || header.segment != segment {
            return Err(format!("segment {segment} has a foreign header"));
        }
        if header.is_fence() {
            highest_epoch = highest_epoch.max(header.epoch);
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
        for (offset, payload) in (header.first_offset..header.end_offset()).zip(data) {
            if offset < manifest.trim_before {
                continue;
            }
            if !payloads.insert(payload.clone()) {
                return Err(format!("payload {payload:?} appears twice"));
            }
            records.insert(offset, payload);
        }
        next_offset = Some(header.end_offset());
    }
    if next_offset.is_some_and(|end| end < manifest.trim_before) {
        return Err("trim_before is past the end of the log".into());
    }

    for (what, seen) in [
        ("acknowledged", &history.acked),
        ("delivered", &history.observed),
    ] {
        for (offset, payload) in seen.range(manifest.trim_before..) {
            if records.get(offset) != Some(payload) {
                return Err(format!("{what} offset {offset} is not in the final log"));
            }
        }
    }

    Ok(FinalLog {
        trim_before: manifest.trim_before,
        records,
    })
}
