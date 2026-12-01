//! Object names and binary encodings. All integers are little-endian.

use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::Error;

pub const FORMAT_VERSION: u16 = 3;
pub const MANIFEST_KEY: &str = "manifest";
/// Directory of the segments, relative to the log's root.
pub const SEGMENTS_DIR: &str = "segments";
/// Directory of the chunks, relative to the log's root.
pub const CHUNKS_DIR: &str = "chunks";
pub const MANIFEST_LEN: usize = 110;
pub const SEGMENT_HEADER_LEN: usize = 74;
pub const CHUNK_HEADER_LEN: usize = 62;
/// Length and checksum in front of each record.
pub const RECORD_PREFIX_LEN: usize = 8;
/// Upper bound on the length of a segment or chunk object, header included.
pub const MAX_SEGMENT_LEN: usize = 64 << 20;
/// Largest record that fits in a segment.
pub const MAX_RECORD_LEN: usize = MAX_SEGMENT_LEN - SEGMENT_HEADER_LEN - RECORD_PREFIX_LEN;

const MANIFEST_MAGIC: &[u8; 4] = b"FLMF";
const SEGMENT_MAGIC: &[u8; 4] = b"FLSG";
const CHUNK_MAGIC: &[u8; 4] = b"FLCK";
const CRC_LEN: usize = 4;

/// Bytes a record takes up in a segment.
pub(crate) fn stored_record_len(record: &[u8]) -> usize {
    RECORD_PREFIX_LEN + record.len()
}

/// Position of a segment in the log. Segments are numbered from 1 without gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId(pub u64);

impl SegmentId {
    pub const FIRST: SegmentId = SegmentId(1);

    pub fn next(self) -> SegmentId {
        SegmentId(self.0 + 1)
    }

    /// Object name relative to the log's root.
    pub fn key(self) -> String {
        format!("{SEGMENTS_DIR}/{:020}", self.0)
    }

    /// The segment named by `key`, or `None` if `key` names no segment.
    pub fn from_key(key: &str) -> Option<SegmentId> {
        numbered_key(key, SEGMENTS_DIR).map(SegmentId)
    }
}

impl fmt::Display for SegmentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Position of a chunk, which holds the records of a run of compacted segments. Chunks are
/// numbered from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkId(pub u64);

impl ChunkId {
    pub const FIRST: ChunkId = ChunkId(1);

    pub fn next(self) -> ChunkId {
        ChunkId(self.0 + 1)
    }

    /// Object name relative to the log's root.
    pub fn key(self) -> String {
        format!("{CHUNKS_DIR}/{:020}", self.0)
    }

    /// The chunk named by `key`, or `None` if `key` names no chunk.
    pub fn from_key(key: &str) -> Option<ChunkId> {
        numbered_key(key, CHUNKS_DIR).map(ChunkId)
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

fn numbered_key(key: &str, dir: &str) -> Option<u64> {
    let number = key.strip_prefix(dir)?.strip_prefix('/')?;
    let padded = number.len() == 20 && number.bytes().all(|byte| byte.is_ascii_digit());
    if padded { number.parse().ok() } else { None }
}

/// Random identity of a log, fixed when its manifest is first written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LogId(pub u128);

/// Random identity of one writer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriterId(pub u128);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub log_id: LogId,
    /// Epoch of the latest claim. Every claim increments it.
    pub epoch: u64,
    /// Writer that made the latest claim.
    pub writer_id: WriterId,
    /// First live offset.
    pub trim_before: u64,
    /// Live records below this offset are in chunks.
    pub compacted_before: u64,
    /// Readers never read segments below this one, whose records are trimmed or compacted. It
    /// only changes together with `next_chunk`.
    pub segment_floor: SegmentId,
    /// Every data segment below this one was deleted. Fence segments are kept. A late write may
    /// create a data segment here again, which only a [`crate::Sweep`] deletes.
    pub segments_collected_before: SegmentId,
    /// First live chunk. Every chunk below it ends at or before `trim_before`.
    pub chunk_floor: ChunkId,
    /// Chunk that compaction writes next.
    pub next_chunk: ChunkId,
    /// Every chunk below this one was deleted. A late write may create one here again, which
    /// only a [`crate::Sweep`] deletes.
    pub chunks_collected_before: ChunkId,
    /// At least the pipeline depth of every writer that may still have segment writes in
    /// flight, and at least 1.
    pub pipeline_depth: u32,
}

impl Manifest {
    pub fn new(log_id: LogId, writer_id: WriterId) -> Manifest {
        Manifest {
            log_id,
            epoch: 1,
            writer_id,
            trim_before: 0,
            compacted_before: 0,
            segment_floor: SegmentId::FIRST,
            segments_collected_before: SegmentId::FIRST,
            chunk_floor: ChunkId::FIRST,
            next_chunk: ChunkId::FIRST,
            chunks_collected_before: ChunkId::FIRST,
            pipeline_depth: 1,
        }
    }

    /// Live records from this offset on are in segments, at or after `segment_floor`.
    pub fn segments_from(&self) -> u64 {
        self.trim_before.max(self.compacted_before)
    }

    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(MANIFEST_LEN);
        buf.put_slice(MANIFEST_MAGIC);
        buf.put_u16_le(FORMAT_VERSION);
        buf.put_u128_le(self.log_id.0);
        buf.put_u64_le(self.epoch);
        buf.put_u128_le(self.writer_id.0);
        buf.put_u64_le(self.trim_before);
        buf.put_u64_le(self.compacted_before);
        buf.put_u64_le(self.segment_floor.0);
        buf.put_u64_le(self.segments_collected_before.0);
        buf.put_u64_le(self.chunk_floor.0);
        buf.put_u64_le(self.next_chunk.0);
        buf.put_u64_le(self.chunks_collected_before.0);
        buf.put_u32_le(self.pipeline_depth);
        buf.put_u32_le(crc32c::crc32c(&buf));
        buf.freeze()
    }

    pub fn decode(bytes: &[u8]) -> Result<Manifest, Error> {
        if bytes.len() != MANIFEST_LEN {
            return Err(corrupt(format!("manifest has {} bytes", bytes.len())));
        }
        let mut fields = checked_fields(bytes, MANIFEST_MAGIC, "manifest")?;
        let manifest = Manifest {
            log_id: LogId(fields.get_u128_le()),
            epoch: fields.get_u64_le(),
            writer_id: WriterId(fields.get_u128_le()),
            trim_before: fields.get_u64_le(),
            compacted_before: fields.get_u64_le(),
            segment_floor: SegmentId(fields.get_u64_le()),
            segments_collected_before: SegmentId(fields.get_u64_le()),
            chunk_floor: ChunkId(fields.get_u64_le()),
            next_chunk: ChunkId(fields.get_u64_le()),
            chunks_collected_before: ChunkId(fields.get_u64_le()),
            pipeline_depth: fields.get_u32_le(),
        };
        let segments_in_order = SegmentId::FIRST <= manifest.segments_collected_before
            && manifest.segments_collected_before <= manifest.segment_floor
            && manifest.segment_floor.0 < u64::MAX;
        let chunks_in_order = ChunkId::FIRST <= manifest.chunks_collected_before
            && manifest.chunks_collected_before <= manifest.chunk_floor
            && manifest.chunk_floor <= manifest.next_chunk
            && manifest.next_chunk.0 < u64::MAX;
        if !segments_in_order || !chunks_in_order || manifest.pipeline_depth == 0 {
            return Err(corrupt("manifest bounds are out of order"));
        }
        let has_live_chunks = manifest.chunk_floor < manifest.next_chunk;
        if has_live_chunks != (manifest.compacted_before > manifest.trim_before) {
            return Err(corrupt("manifest chunk bounds disagree with its offsets"));
        }
        Ok(manifest)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    pub log_id: LogId,
    pub segment: SegmentId,
    pub epoch: u64,
    pub writer_id: WriterId,
    /// Not reliable in a fence: a claim that was paused across a trim may have written it.
    pub first_offset: u64,
    /// Zero for a fence segment, which a writer writes when it claims the log.
    pub record_count: u32,
    /// Slots right before this one that its writer had written without seeing the outcome. The
    /// segment counts only if they hold data segments of the same writer. Zero for a fence.
    pub depends_on: u32,
}

impl SegmentHeader {
    pub fn end_offset(&self) -> u64 {
        self.first_offset + u64::from(self.record_count)
    }

    pub fn is_fence(&self) -> bool {
        self.record_count == 0
    }

    /// Decodes the header from the first [`SEGMENT_HEADER_LEN`] bytes of a segment.
    pub fn decode(bytes: &[u8]) -> Result<SegmentHeader, Error> {
        let Some(bytes) = bytes.get(..SEGMENT_HEADER_LEN) else {
            return Err(corrupt(format!("segment header has {} bytes", bytes.len())));
        };
        let mut fields = checked_fields(bytes, SEGMENT_MAGIC, "segment header")?;
        let header = SegmentHeader {
            log_id: LogId(fields.get_u128_le()),
            segment: SegmentId(fields.get_u64_le()),
            epoch: fields.get_u64_le(),
            writer_id: WriterId(fields.get_u128_le()),
            first_offset: fields.get_u64_le(),
            record_count: fields.get_u32_le(),
            depends_on: fields.get_u32_le(),
        };
        if header
            .first_offset
            .checked_add(u64::from(header.record_count))
            .is_none()
        {
            return Err(corrupt("segment header offsets overflow"));
        }
        let pipelined_fence = header.is_fence() && header.depends_on > 0;
        let depends_before_first = u64::from(header.depends_on) >= header.segment.0;
        if pipelined_fence || depends_before_first {
            return Err(corrupt("segment header pipeline fields are inconsistent"));
        }
        Ok(header)
    }

    /// Decodes a header and checks that it is `segment` of log `log_id`.
    pub(crate) fn decode_checked(
        bytes: &[u8],
        log_id: LogId,
        segment: SegmentId,
    ) -> Result<SegmentHeader, Error> {
        let header = SegmentHeader::decode(bytes)?;
        header.check_identity(log_id, segment)?;
        Ok(header)
    }

    pub(crate) fn check_identity(&self, log_id: LogId, segment: SegmentId) -> Result<(), Error> {
        if self.log_id != log_id {
            return Err(corrupt(format!("segment {segment} belongs to another log")));
        }
        if self.segment != segment {
            return Err(corrupt(format!(
                "segment {segment} has the header of segment {}",
                self.segment
            )));
        }
        Ok(())
    }

    fn encode_into(&self, buf: &mut BytesMut) {
        let start = buf.len();
        buf.put_slice(SEGMENT_MAGIC);
        buf.put_u16_le(FORMAT_VERSION);
        buf.put_u128_le(self.log_id.0);
        buf.put_u64_le(self.segment.0);
        buf.put_u64_le(self.epoch);
        buf.put_u128_le(self.writer_id.0);
        buf.put_u64_le(self.first_offset);
        buf.put_u32_le(self.record_count);
        buf.put_u32_le(self.depends_on);
        buf.put_u32_le(crc32c::crc32c(&buf[start..]));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub header: SegmentHeader,
    pub records: Vec<Bytes>,
}

impl Segment {
    pub fn encode(&self) -> Bytes {
        let mut buf = records_buffer(SEGMENT_HEADER_LEN, self.header.record_count, &self.records);
        self.header.encode_into(&mut buf);
        encode_records(&mut buf, &self.records);
        buf.freeze()
    }

    pub fn decode(body: Bytes) -> Result<Segment, Error> {
        check_object_len(&body, "segment")?;
        let header = SegmentHeader::decode(&body)?;
        let records = decode_records(&body, SEGMENT_HEADER_LEN, header.record_count, "segment")?;
        Ok(Segment { header, records })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkHeader {
    pub log_id: LogId,
    pub chunk: ChunkId,
    /// First segment whose records the chunk holds.
    pub first_segment: SegmentId,
    /// Segment after the last one whose records the chunk holds.
    pub end_segment: SegmentId,
    pub first_offset: u64,
    /// Zero if the segments it replaces are all fences.
    pub record_count: u32,
}

impl ChunkHeader {
    pub fn end_offset(&self) -> u64 {
        self.first_offset + u64::from(self.record_count)
    }

    /// Decodes the header from the first [`CHUNK_HEADER_LEN`] bytes of a chunk.
    pub fn decode(bytes: &[u8]) -> Result<ChunkHeader, Error> {
        let Some(bytes) = bytes.get(..CHUNK_HEADER_LEN) else {
            return Err(corrupt(format!("chunk header has {} bytes", bytes.len())));
        };
        let mut fields = checked_fields(bytes, CHUNK_MAGIC, "chunk header")?;
        let header = ChunkHeader {
            log_id: LogId(fields.get_u128_le()),
            chunk: ChunkId(fields.get_u64_le()),
            first_segment: SegmentId(fields.get_u64_le()),
            end_segment: SegmentId(fields.get_u64_le()),
            first_offset: fields.get_u64_le(),
            record_count: fields.get_u32_le(),
        };
        if header.first_segment >= header.end_segment {
            return Err(corrupt("chunk header replaces no segments"));
        }
        if header
            .first_offset
            .checked_add(u64::from(header.record_count))
            .is_none()
        {
            return Err(corrupt("chunk header offsets overflow"));
        }
        Ok(header)
    }

    /// Decodes a header and checks that it is `chunk` of log `log_id`.
    pub(crate) fn decode_checked(
        bytes: &[u8],
        log_id: LogId,
        chunk: ChunkId,
    ) -> Result<ChunkHeader, Error> {
        let header = ChunkHeader::decode(bytes)?;
        header.check_identity(log_id, chunk)?;
        Ok(header)
    }

    pub(crate) fn check_identity(&self, log_id: LogId, chunk: ChunkId) -> Result<(), Error> {
        if self.log_id != log_id {
            return Err(corrupt(format!("chunk {chunk} belongs to another log")));
        }
        if self.chunk != chunk {
            return Err(corrupt(format!(
                "chunk {chunk} has the header of chunk {}",
                self.chunk
            )));
        }
        Ok(())
    }

    fn encode_into(&self, buf: &mut BytesMut) {
        let start = buf.len();
        buf.put_slice(CHUNK_MAGIC);
        buf.put_u16_le(FORMAT_VERSION);
        buf.put_u128_le(self.log_id.0);
        buf.put_u64_le(self.chunk.0);
        buf.put_u64_le(self.first_segment.0);
        buf.put_u64_le(self.end_segment.0);
        buf.put_u64_le(self.first_offset);
        buf.put_u32_le(self.record_count);
        buf.put_u32_le(crc32c::crc32c(&buf[start..]));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub header: ChunkHeader,
    pub records: Vec<Bytes>,
}

impl Chunk {
    pub fn encode(&self) -> Bytes {
        let mut buf = records_buffer(CHUNK_HEADER_LEN, self.header.record_count, &self.records);
        self.header.encode_into(&mut buf);
        encode_records(&mut buf, &self.records);
        buf.freeze()
    }

    pub fn decode(body: Bytes) -> Result<Chunk, Error> {
        check_object_len(&body, "chunk")?;
        let header = ChunkHeader::decode(&body)?;
        let records = decode_records(&body, CHUNK_HEADER_LEN, header.record_count, "chunk")?;
        Ok(Chunk { header, records })
    }
}

fn records_buffer(header_len: usize, record_count: u32, records: &[Bytes]) -> BytesMut {
    assert_eq!(
        record_count as usize,
        records.len(),
        "record_count must match the records"
    );
    let records_len: usize = records.iter().map(|record| stored_record_len(record)).sum();
    BytesMut::with_capacity(header_len + records_len)
}

fn encode_records(buf: &mut BytesMut, records: &[Bytes]) {
    for record in records {
        let len = u32::try_from(record.len()).expect("record length must fit in u32");
        buf.put_u32_le(len);
        buf.put_u32_le(crc32c::crc32c(record));
        buf.put_slice(record);
    }
}

fn check_object_len(body: &[u8], what: &str) -> Result<(), Error> {
    if body.len() > MAX_SEGMENT_LEN {
        return Err(corrupt(format!("{what} has {} bytes", body.len())));
    }
    Ok(())
}

/// Decodes exactly `record_count` records that follow a header of `header_len` bytes.
fn decode_records(
    body: &Bytes,
    header_len: usize,
    record_count: u32,
    what: &str,
) -> Result<Vec<Bytes>, Error> {
    let fits = (body.len() - header_len) / RECORD_PREFIX_LEN;
    let mut records = Vec::with_capacity(fits.min(record_count as usize));
    let mut position = header_len;
    for _ in 0..record_count {
        let Some(mut prefix) = body.get(position..position + RECORD_PREFIX_LEN) else {
            return Err(corrupt(format!("{what} ends inside a record prefix")));
        };
        let len = prefix.get_u32_le() as usize;
        let crc = prefix.get_u32_le();
        let start = position + RECORD_PREFIX_LEN;
        let Some(record) = body.get(start..start + len) else {
            return Err(corrupt(format!("{what} ends inside a record")));
        };
        if crc32c::crc32c(record) != crc {
            return Err(corrupt("record checksum mismatch"));
        }
        records.push(body.slice(start..start + len));
        position = start + len;
    }
    if position != body.len() {
        return Err(corrupt(format!("{what} has trailing bytes")));
    }
    Ok(records)
}

/// Verifies checksum, magic and version, and returns the fields that follow them.
fn checked_fields<'a>(bytes: &'a [u8], magic: &[u8; 4], what: &str) -> Result<&'a [u8], Error> {
    let (content, mut crc) = bytes.split_at(bytes.len() - CRC_LEN);
    if crc32c::crc32c(content) != crc.get_u32_le() {
        return Err(corrupt(format!("{what} checksum mismatch")));
    }
    let (found_magic, mut rest) = content.split_at(magic.len());
    if found_magic != magic {
        return Err(corrupt(format!("{what} has wrong magic")));
    }
    let version = rest.get_u16_le();
    if version != FORMAT_VERSION {
        return Err(corrupt(format!(
            "{what} has unsupported format version {version}"
        )));
    }
    Ok(rest)
}

fn corrupt(reason: impl Into<String>) -> Error {
    Error::Corrupt(reason.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(record_count: u32) -> SegmentHeader {
        SegmentHeader {
            log_id: LogId(7),
            segment: SegmentId(3),
            epoch: 2,
            writer_id: WriterId(9),
            first_offset: 100,
            record_count,
            depends_on: 0,
        }
    }

    fn segment() -> Segment {
        Segment {
            header: header(3),
            records: vec![
                Bytes::from_static(b"a"),
                Bytes::new(),
                Bytes::from_static(b"ccc"),
            ],
        }
    }

    fn chunk() -> Chunk {
        Chunk {
            header: ChunkHeader {
                log_id: LogId(7),
                chunk: ChunkId(4),
                first_segment: SegmentId(3),
                end_segment: SegmentId(9),
                first_offset: 100,
                record_count: 2,
            },
            records: vec![Bytes::from_static(b"a"), Bytes::from_static(b"bb")],
        }
    }

    fn compacted_manifest() -> Manifest {
        Manifest {
            epoch: 4,
            trim_before: 10,
            compacted_before: 25,
            segment_floor: SegmentId(8),
            segments_collected_before: SegmentId(2),
            chunk_floor: ChunkId(3),
            next_chunk: ChunkId(5),
            chunks_collected_before: ChunkId(2),
            ..Manifest::new(LogId(1), WriterId(2))
        }
    }

    #[test]
    fn manifest_round_trips() {
        let manifest = compacted_manifest();
        let bytes = manifest.encode();
        assert_eq!(bytes.len(), MANIFEST_LEN);
        assert_eq!(Manifest::decode(&bytes), Ok(manifest));
    }

    #[test]
    fn manifests_with_inconsistent_bounds_are_rejected() {
        let valid = compacted_manifest();
        for manifest in [
            Manifest {
                segments_collected_before: SegmentId(9),
                ..valid.clone()
            },
            Manifest {
                chunk_floor: ChunkId(6),
                ..valid.clone()
            },
            Manifest {
                chunks_collected_before: ChunkId(4),
                ..valid.clone()
            },
            Manifest {
                trim_before: 25,
                ..valid.clone()
            },
            Manifest {
                chunk_floor: ChunkId(5),
                ..valid.clone()
            },
            Manifest {
                pipeline_depth: 0,
                ..valid.clone()
            },
        ] {
            assert!(
                Manifest::decode(&manifest.encode()).is_err(),
                "{manifest:?}"
            );
        }
    }

    #[test]
    fn chunk_round_trips() {
        let chunk = chunk();
        let body = chunk.encode();
        assert_eq!(ChunkHeader::decode(&body), Ok(chunk.header.clone()));
        assert_eq!(Chunk::decode(body), Ok(chunk));
    }

    #[test]
    fn every_flipped_bit_of_a_chunk_is_detected() {
        let body = chunk().encode();
        for byte in 0..body.len() {
            for bit in 0..8 {
                let mut damaged = body.to_vec();
                damaged[byte] ^= 1 << bit;
                assert!(
                    Chunk::decode(Bytes::from(damaged)).is_err(),
                    "flip at byte {byte} bit {bit} went unnoticed"
                );
            }
        }
    }

    #[test]
    fn every_segment_fits_in_one_chunk() {
        let largest = Chunk {
            header: ChunkHeader {
                record_count: 1,
                ..chunk().header
            },
            records: vec![Bytes::from(vec![0; MAX_RECORD_LEN])],
        };
        let body = largest.encode();
        assert!(body.len() <= MAX_SEGMENT_LEN);
        assert_eq!(Chunk::decode(body), Ok(largest));
    }

    #[test]
    fn segment_round_trips() {
        let segment = segment();
        let body = segment.encode();
        assert_eq!(SegmentHeader::decode(&body), Ok(segment.header.clone()));
        assert_eq!(Segment::decode(body), Ok(segment));
    }

    #[test]
    fn fence_is_header_only() {
        let fence = Segment {
            header: header(0),
            records: Vec::new(),
        };
        let body = fence.encode();
        assert_eq!(body.len(), SEGMENT_HEADER_LEN);
        assert!(Segment::decode(body).unwrap().header.is_fence());
    }

    #[test]
    fn every_flipped_bit_is_detected() {
        let body = segment().encode();
        for byte in 0..body.len() {
            for bit in 0..8 {
                let mut damaged = body.to_vec();
                damaged[byte] ^= 1 << bit;
                assert!(
                    Segment::decode(Bytes::from(damaged)).is_err(),
                    "flip at byte {byte} bit {bit} went unnoticed"
                );
            }
        }
    }

    #[test]
    fn truncation_and_trailing_bytes_are_detected() {
        let body = segment().encode();
        for len in 0..body.len() {
            assert!(Segment::decode(body.slice(..len)).is_err(), "length {len}");
        }
        let mut extended = body.to_vec();
        extended.push(0);
        assert!(Segment::decode(Bytes::from(extended)).is_err());
    }

    #[test]
    fn hostile_headers_are_rejected_without_large_allocations() {
        for header in [
            header(u32::MAX),
            SegmentHeader {
                first_offset: u64::MAX,
                ..header(1)
            },
        ] {
            let mut body = BytesMut::new();
            header.encode_into(&mut body);
            assert!(Segment::decode(body.freeze()).is_err());
        }
    }

    #[test]
    fn inconsistent_pipeline_fields_are_rejected() {
        let pipelined = SegmentHeader {
            depends_on: 2,
            ..header(1)
        };
        let mut body = BytesMut::new();
        pipelined.encode_into(&mut body);
        assert_eq!(SegmentHeader::decode(&body), Ok(pipelined.clone()));

        for header in [
            SegmentHeader {
                depends_on: 1,
                ..header(0)
            },
            SegmentHeader {
                depends_on: 3,
                ..pipelined
            },
        ] {
            let mut body = BytesMut::new();
            header.encode_into(&mut body);
            assert!(SegmentHeader::decode(&body).is_err(), "{header:?}");
        }
    }

    #[test]
    fn segments_over_the_maximum_length_are_rejected() {
        let largest = Segment {
            header: header(1),
            records: vec![Bytes::from(vec![0; MAX_RECORD_LEN])],
        };
        let body = largest.encode();
        assert_eq!(body.len(), MAX_SEGMENT_LEN);
        assert_eq!(Segment::decode(body), Ok(largest));

        let too_long = Segment {
            header: header(2),
            records: vec![Bytes::from(vec![0; MAX_RECORD_LEN]), Bytes::new()],
        };
        assert!(Segment::decode(too_long.encode()).is_err());
    }

    #[test]
    fn object_keys_sort_numerically() {
        assert_eq!(ChunkId(1).key(), "chunks/00000000000000000001");
        assert!(ChunkId(9).key() < ChunkId(10).key());
        assert_eq!(SegmentId(1).key(), "segments/00000000000000000001");
        assert!(SegmentId(9).key() < SegmentId(10).key());
        assert_eq!(SegmentId(u64::MAX).key().len(), "segments/".len() + 20);
    }

    #[test]
    fn object_keys_parse_back() {
        for number in [1, 10, u64::MAX] {
            assert_eq!(
                SegmentId::from_key(&SegmentId(number).key()),
                Some(SegmentId(number))
            );
            assert_eq!(
                ChunkId::from_key(&ChunkId(number).key()),
                Some(ChunkId(number))
            );
        }
        for foreign in [
            "segments/1",
            "segments/0000000000000000000a",
            "segments/99999999999999999999",
            "segments/00000000000000000001.tmp",
            "chunks/00000000000000000001",
            "manifest",
        ] {
            assert_eq!(SegmentId::from_key(foreign), None, "{foreign}");
        }
        assert_eq!(ChunkId::from_key(&SegmentId(1).key()), None);
    }
}
