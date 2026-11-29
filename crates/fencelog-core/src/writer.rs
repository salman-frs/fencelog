use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::format::{
    CHUNK_HEADER_LEN, Chunk, ChunkHeader, ChunkId, MAX_RECORD_LEN, MAX_SEGMENT_LEN, Manifest,
    SEGMENT_HEADER_LEN, Segment, SegmentHeader, SegmentId, WriterId, stored_record_len,
};
use crate::io::{
    Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, Version, earliest, unexpected,
};
use crate::search::Search;
use crate::{Error, WriterConfig};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriterEvent {
    /// Every offset below `next_offset` is durable.
    Durable { next_offset: u64 },
    /// Every offset below `trim_before` is trimmed.
    Trimmed { trim_before: u64 },
    /// Every trim that no `Trimmed` event covered yet failed with this error. The log may or may
    /// not be trimmed, and the writer keeps running.
    TrimFailed(Error),
    /// The writer accepts no more work. Pending appends and trims failed with this error.
    Stopped(Error),
}

/// The owner of a log, created by a successful [`crate::Claim`].
///
/// Appends are grouped into batches, and each batch is committed by creating the next segment.
/// Only one segment write is in flight at a time, and appends that arrive meanwhile are split
/// into segments of at most [`WriterConfig::max_batch_bytes`]. Trims, compaction and deletions
/// run on a second lane so they never delay commits. Only [`Error::Fenced`] and
/// [`Error::Corrupt`] from that lane stop the writer. After any other failure it waits
/// [`RetryPolicy::max_backoff`] and starts over, failing the trim in progress but not the
/// compaction or deletion, which are tried again.
///
/// [`RetryPolicy::max_backoff`]: crate::RetryPolicy::max_backoff
pub struct Writer {
    config: WriterConfig,
    writer_id: WriterId,
    manifest: Manifest,
    manifest_version: Version,
    outbox: Outbox,
    events: VecDeque<WriterEvent>,
    stopped: Option<Error>,

    next_segment: SegmentId,
    durable_offset: u64,
    next_offset: u64,
    last_commit_at: Duration,
    batch: Batch,
    commit: Commit,
    commit_lane: Lane,

    trim_requested: Option<u64>,
    collection: Option<ScheduledCollection>,
    maintenance: Maintenance,
    maintenance_lane: Lane,
}

/// Appended records that no segment write holds yet.
#[derive(Default)]
struct Batch {
    records: VecDeque<Bytes>,
    stored_len: usize,
    started_at: Duration,
}

impl Batch {
    fn push(&mut self, record: Bytes, now: Duration) {
        if self.records.is_empty() {
            self.started_at = now;
        }
        self.stored_len += stored_record_len(&record);
        self.records.push_back(record);
    }

    fn segment_len(&self) -> usize {
        SEGMENT_HEADER_LEN + self.stored_len
    }

    /// Takes the oldest records that fit in a segment of `max_len` bytes, and at least one.
    fn take_segment(&mut self, max_len: usize) -> Vec<Bytes> {
        let mut segment_len = SEGMENT_HEADER_LEN;
        let mut count = 0;
        for record in &self.records {
            let record_len = stored_record_len(record);
            if count > 0 && segment_len + record_len > max_len {
                break;
            }
            segment_len += record_len;
            count += 1;
        }
        self.stored_len -= segment_len - SEGMENT_HEADER_LEN;
        self.records.drain(..count).collect()
    }
}

enum Commit {
    Idle,
    Writing(Segment),
    CheckingOwner(Segment),
}

#[derive(Clone, Copy)]
struct ScheduledCollection {
    up_to: Collection,
    at: Duration,
}

/// Deletes data segments and chunks below these, once the grace period has passed.
#[derive(Clone, Copy)]
struct Collection {
    segments: SegmentId,
    chunks: ChunkId,
}

/// Trims, compaction and deletions. Deletion keeps fence segments: a writer that was fenced
/// while paused may still try to create the segment right after its last commit, and that slot
/// always holds the fence of the claim that followed it.
enum Maintenance {
    Idle,
    Paused {
        until: Duration,
    },
    FindTrimChunk {
        target: u64,
        search: Search<ChunkHeader>,
    },
    FindTrimSegment {
        target: u64,
        search: Search<SegmentHeader>,
    },
    ReadForChunk(ChunkBuilder),
    WriteChunk(ChunkHeader),
    CheckChunkWrite(ChunkHeader),
    UpdateManifest(Proposal),
    CheckManifestUpdate(Proposal),
    Inspect {
        up_to: Collection,
        cursor: SegmentId,
    },
    Delete {
        up_to: Collection,
        cursor: SegmentId,
    },
    DeleteChunk {
        up_to: Collection,
        cursor: ChunkId,
    },
}

/// The records of the segments from the segment floor up to `cursor`, which go into the next
/// chunk.
struct ChunkBuilder {
    cursor: SegmentId,
    end: SegmentId,
    max_len: usize,
    len: usize,
    first_offset: Option<u64>,
    next_offset: u64,
    records: Vec<Bytes>,
}

impl ChunkBuilder {
    fn fits(&self, segment: &Segment) -> bool {
        self.records.is_empty() || self.len + stored_records_len(&segment.records) <= self.max_len
    }

    /// Takes the records of the segment at `cursor`, which must continue the earlier ones.
    fn add(&mut self, segment: Segment, segments_from: u64) -> Result<(), Error> {
        let header = &segment.header;
        if !header.is_fence() {
            let continues = match self.first_offset {
                Some(_) => header.first_offset == self.next_offset,
                None => header.first_offset <= segments_from,
            };
            // Only a newer writer changes the segments between the floor and this writer's tail.
            if !continues {
                return Err(Error::Fenced);
            }
            self.first_offset.get_or_insert(header.first_offset);
            self.next_offset = header.end_offset();
            self.len += stored_records_len(&segment.records);
            self.records.extend(segment.records);
        }
        self.cursor = self.cursor.next();
        Ok(())
    }
}

fn stored_records_len(records: &[Bytes]) -> usize {
    records.iter().map(|record| stored_record_len(record)).sum()
}

struct Proposal {
    manifest: Manifest,
    body: Bytes,
}

impl Writer {
    pub(crate) fn new(
        config: WriterConfig,
        writer_id: WriterId,
        manifest: Manifest,
        manifest_version: Version,
        fence: &SegmentHeader,
        now: Duration,
    ) -> Writer {
        let mut writer = Writer {
            config,
            writer_id,
            manifest,
            manifest_version,
            outbox: Outbox::default(),
            events: VecDeque::new(),
            stopped: None,
            next_segment: fence.segment.next(),
            durable_offset: fence.first_offset,
            next_offset: fence.first_offset,
            last_commit_at: now,
            batch: Batch::default(),
            commit: Commit::Idle,
            commit_lane: Lane::default(),
            trim_requested: None,
            collection: None,
            maintenance: Maintenance::Idle,
            maintenance_lane: Lane::default(),
        };
        writer.schedule_collection(now);
        writer
    }

    pub fn epoch(&self) -> u64 {
        self.manifest.epoch
    }

    /// Every offset below this one is durable.
    pub fn durable_offset(&self) -> u64 {
        self.durable_offset
    }

    /// Queues a record and returns its offset. The record is durable once a
    /// [`WriterEvent::Durable`] covers the offset.
    pub fn append(&mut self, record: Bytes, now: Duration) -> Result<u64, Error> {
        if let Some(error) = &self.stopped {
            return Err(error.clone());
        }
        if record.len() > MAX_RECORD_LEN {
            return Err(Error::InvalidArgument(
                "record is larger than MAX_RECORD_LEN bytes",
            ));
        }
        self.batch.push(record, now);
        let offset = self.next_offset;
        self.next_offset += 1;
        self.make_progress(now);
        Ok(offset)
    }

    /// Trims every offset below `offset`. Completion is reported with [`WriterEvent::Trimmed`].
    pub fn trim_before(&mut self, offset: u64, now: Duration) -> Result<(), Error> {
        if let Some(error) = &self.stopped {
            return Err(error.clone());
        }
        if offset > self.durable_offset {
            return Err(Error::InvalidArgument(
                "cannot trim past the durable end of the log",
            ));
        }
        self.trim_requested = self.trim_requested.max(Some(offset));
        self.make_progress(now);
        Ok(())
    }

    pub fn poll_request(&mut self) -> Option<Request> {
        self.outbox.pop()
    }

    pub fn poll_event(&mut self) -> Option<WriterEvent> {
        self.events.pop_front()
    }

    pub fn poll_timeout(&self) -> Option<Duration> {
        if self.stopped.is_some() {
            return None;
        }
        let batch_due = (matches!(self.commit, Commit::Idle) && !self.batch.records.is_empty())
            .then(|| self.batch_deadline());
        let maintenance_due = match self.maintenance {
            Maintenance::Idle => self.collection.map(|c| c.at),
            Maintenance::Paused { until } => Some(until),
            _ => None,
        };
        earliest([
            self.commit_lane.deadline(),
            self.maintenance_lane.deadline(),
            batch_due,
            maintenance_due,
        ])
    }

    pub fn handle_timeout(&mut self, now: Duration) {
        if self.stopped.is_some() {
            return;
        }
        self.commit_lane.handle_timeout(now, &mut self.outbox);
        self.maintenance_lane.handle_timeout(now, &mut self.outbox);
        self.make_progress(now);
    }

    pub fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        if self.stopped.is_some() {
            return;
        }
        let outcome = if self.commit_lane.owns(id) {
            match self.commit_lane.complete(result, now, &self.config.retry) {
                Completion::Done(result) => self.on_commit_result(result, now),
                Completion::Retrying => Ok(()),
            }
        } else if self.maintenance_lane.owns(id) {
            match self
                .maintenance_lane
                .complete(result, now, &self.config.retry)
            {
                Completion::Done(result) => self.on_maintenance_result(result, now),
                Completion::Retrying => Ok(()),
            }
        } else {
            Ok(())
        };
        match outcome {
            Ok(()) => self.make_progress(now),
            Err(error) => self.stop(error),
        }
    }

    fn make_progress(&mut self, now: Duration) {
        if matches!(self.commit, Commit::Idle) && self.batch_is_due(now) {
            self.write_batch();
        }
        if let Maintenance::Paused { until } = self.maintenance
            && until <= now
        {
            self.maintenance = Maintenance::Idle;
        }
        if matches!(self.maintenance, Maintenance::Idle) {
            self.start_maintenance(now);
        }
    }

    fn batch_is_due(&self, now: Duration) -> bool {
        !self.batch.records.is_empty()
            && (self.batch.segment_len() >= self.max_segment_len() || now >= self.batch_deadline())
    }

    fn max_segment_len(&self) -> usize {
        self.config.max_batch_bytes.min(MAX_SEGMENT_LEN)
    }

    fn batch_deadline(&self) -> Duration {
        self.batch
            .started_at
            .max(self.last_commit_at)
            .saturating_add(self.config.linger)
    }

    fn write_batch(&mut self) {
        let records = self.batch.take_segment(self.max_segment_len());
        let record_count =
            u32::try_from(records.len()).expect("a segment holds fewer than 2^32 records");
        let header = SegmentHeader {
            log_id: self.manifest.log_id,
            segment: self.next_segment,
            epoch: self.manifest.epoch,
            writer_id: self.writer_id,
            first_offset: self.durable_offset,
            record_count,
        };
        self.write_segment(Segment { header, records });
    }

    fn write_segment(&mut self, segment: Segment) {
        let op = Op::PutSegment {
            segment: segment.header.segment,
            body: segment.encode(),
        };
        self.commit_lane.start(op, &mut self.outbox);
        self.commit = Commit::Writing(segment);
    }

    fn on_commit_result(&mut self, result: IoResult, now: Duration) -> Result<(), Error> {
        match (std::mem::replace(&mut self.commit, Commit::Idle), result) {
            (Commit::Writing(segment), Ok(_)) => self.committed(&segment, now),
            (Commit::Writing(segment), Err(IoError::Conflict)) => {
                let op = Op::GetSegmentHeader {
                    segment: segment.header.segment,
                };
                self.commit_lane.start(op, &mut self.outbox);
                self.commit = Commit::CheckingOwner(segment);
            }
            (Commit::CheckingOwner(mut segment), Ok(response)) => {
                let slot = segment.header.segment;
                let found =
                    SegmentHeader::decode_checked(&response.body, self.manifest.log_id, slot)?;
                if found == segment.header {
                    self.committed(&segment, now);
                } else if found.is_fence() && found.epoch < self.manifest.epoch {
                    // A claim that lost to ours still placed its fence here. It holds no
                    // records, so the batch moves to the next slot.
                    self.next_segment = slot.next();
                    segment.header.segment = self.next_segment;
                    self.write_segment(segment);
                } else {
                    return Err(Error::Fenced);
                }
            }
            (Commit::CheckingOwner(_), Err(IoError::NotFound)) => return Err(Error::Fenced),
            (_, Err(error)) => return Err(unexpected(error)),
            (Commit::Idle, Ok(_)) => unreachable!("an idle commit lane has no request"),
        }
        Ok(())
    }

    fn committed(&mut self, segment: &Segment, now: Duration) {
        self.durable_offset = segment.header.end_offset();
        self.last_commit_at = now;
        self.next_segment = segment.header.segment.next();
        self.events.push_back(WriterEvent::Durable {
            next_offset: self.durable_offset,
        });
    }

    fn start_maintenance(&mut self, now: Duration) {
        if let Some(target) = self.trim_requested.take() {
            if target > self.manifest.trim_before {
                self.start_trim(target);
                return;
            }
            self.events.push_back(WriterEvent::Trimmed {
                trim_before: self.manifest.trim_before,
            });
        }
        if let Some(collection) = self.collection
            && collection.at <= now
        {
            self.inspect(collection.up_to, self.manifest.segments_collected_before);
        }
        if matches!(self.maintenance, Maintenance::Idle) {
            self.start_compaction();
        }
    }

    fn start_trim(&mut self, target: u64) {
        let manifest = &self.manifest;
        if target < manifest.compacted_before {
            let search = Search::offset_below(manifest.chunk_floor, manifest.next_chunk, target);
            self.continue_chunk_trim(target, search);
        } else {
            let search = Search::offset(manifest.segment_floor, target);
            self.continue_segment_trim(target, search);
        }
    }

    fn continue_chunk_trim(&mut self, target: u64, search: Search<ChunkHeader>) {
        if let Some(chunk) = search.probe() {
            let op = Op::GetChunkHeader { chunk };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::FindTrimChunk { target, search };
            return;
        }
        let found = search.found().expect("search has finished");
        self.propose(Manifest {
            trim_before: target,
            chunk_floor: found.at,
            ..self.manifest.clone()
        });
    }

    fn continue_segment_trim(&mut self, target: u64, search: Search<SegmentHeader>) {
        if let Some(segment) = search.probe() {
            let op = Op::GetSegmentHeader { segment };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::FindTrimSegment { target, search };
            return;
        }
        let segment_floor = search.found().expect("search has finished").at;
        // An earlier attempt to write the next chunk may still land, and it starts at the floor
        // it was built from, so a new floor needs a new chunk number.
        let next_chunk = if segment_floor == self.manifest.segment_floor {
            self.manifest.next_chunk
        } else {
            self.manifest.next_chunk.next()
        };
        self.propose(Manifest {
            trim_before: target,
            segment_floor,
            chunk_floor: next_chunk,
            next_chunk,
            ..self.manifest.clone()
        });
    }

    /// Starts reading the segments for the next chunk once enough of them follow the floor.
    fn start_compaction(&mut self) {
        let Some(compaction) = &self.config.compaction else {
            return;
        };
        let floor = self.manifest.segment_floor;
        let chunk_segments = compaction.chunk_segments.max(1);
        if self.next_segment.0.saturating_sub(floor.0) < chunk_segments {
            return;
        }
        let builder = ChunkBuilder {
            cursor: floor,
            end: SegmentId(floor.0 + chunk_segments),
            max_len: compaction.max_chunk_bytes.min(MAX_SEGMENT_LEN),
            len: CHUNK_HEADER_LEN,
            first_offset: None,
            next_offset: 0,
            records: Vec::new(),
        };
        self.read_for_chunk(builder);
    }

    fn read_for_chunk(&mut self, builder: ChunkBuilder) {
        let op = Op::GetSegment {
            segment: builder.cursor,
        };
        self.maintenance_lane.start(op, &mut self.outbox);
        self.maintenance = Maintenance::ReadForChunk(builder);
    }

    fn write_chunk(&mut self, builder: ChunkBuilder) {
        let header = ChunkHeader {
            log_id: self.manifest.log_id,
            chunk: self.manifest.next_chunk,
            first_segment: self.manifest.segment_floor,
            end_segment: builder.cursor,
            first_offset: builder
                .first_offset
                .unwrap_or(self.manifest.compacted_before),
            record_count: u32::try_from(builder.records.len())
                .expect("a chunk holds fewer than 2^32 records"),
        };
        let op = Op::PutChunk {
            chunk: header.chunk,
            body: Chunk {
                header: header.clone(),
                records: builder.records,
            }
            .encode(),
        };
        self.maintenance_lane.start(op, &mut self.outbox);
        self.maintenance = Maintenance::WriteChunk(header);
    }

    /// Replaces the segments that `chunk` holds with it, whichever writer created it.
    fn chunk_written(&mut self, chunk: &ChunkHeader) {
        let manifest = &self.manifest;
        let compacted_before = if chunk.record_count > 0 {
            chunk.end_offset()
        } else {
            manifest.compacted_before
        };
        let next_chunk = chunk.chunk.next();
        let chunk_floor = if compacted_before > manifest.trim_before {
            manifest.chunk_floor
        } else {
            next_chunk
        };
        self.propose(Manifest {
            compacted_before,
            segment_floor: chunk.end_segment,
            chunk_floor,
            next_chunk,
            ..manifest.clone()
        });
    }

    /// Deletes data segments and then chunks from the collected bounds up to `up_to`, one at a
    /// time.
    fn inspect(&mut self, up_to: Collection, cursor: SegmentId) {
        if cursor < up_to.segments {
            let op = Op::GetSegmentHeader { segment: cursor };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::Inspect { up_to, cursor };
        } else {
            self.delete_chunk(up_to, self.manifest.chunks_collected_before);
        }
    }

    fn delete_chunk(&mut self, up_to: Collection, cursor: ChunkId) {
        let manifest = &self.manifest;
        if cursor < up_to.chunks {
            let op = Op::DeleteChunk { chunk: cursor };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::DeleteChunk { up_to, cursor };
        } else if up_to.segments > manifest.segments_collected_before
            || up_to.chunks > manifest.chunks_collected_before
        {
            self.propose(Manifest {
                segments_collected_before: up_to.segments.max(manifest.segments_collected_before),
                chunks_collected_before: up_to.chunks.max(manifest.chunks_collected_before),
                ..manifest.clone()
            });
        }
    }

    fn propose(&mut self, manifest: Manifest) {
        let body = manifest.encode();
        let op = Op::PutManifest {
            body: body.clone(),
            expected: Some(self.manifest_version.clone()),
        };
        self.maintenance_lane.start(op, &mut self.outbox);
        self.maintenance = Maintenance::UpdateManifest(Proposal { manifest, body });
    }

    fn on_maintenance_result(&mut self, result: IoResult, now: Duration) -> Result<(), Error> {
        let trimming = self.trim_in_progress();
        match self.advance_maintenance(result, now) {
            Err(error @ Error::Unavailable(_)) => {
                if trimming {
                    self.trim_requested = None;
                    self.events.push_back(WriterEvent::TrimFailed(error));
                }
                self.maintenance = Maintenance::Paused {
                    until: now.saturating_add(self.config.retry.max_backoff),
                };
                Ok(())
            }
            outcome => outcome,
        }
    }

    fn trim_in_progress(&self) -> bool {
        match &self.maintenance {
            Maintenance::FindTrimChunk { .. } | Maintenance::FindTrimSegment { .. } => true,
            Maintenance::UpdateManifest(proposal) | Maintenance::CheckManifestUpdate(proposal) => {
                proposal.manifest.trim_before > self.manifest.trim_before
            }
            _ => false,
        }
    }

    fn advance_maintenance(&mut self, result: IoResult, now: Duration) -> Result<(), Error> {
        let log_id = self.manifest.log_id;
        match (
            std::mem::replace(&mut self.maintenance, Maintenance::Idle),
            result,
        ) {
            (Maintenance::FindTrimChunk { target, mut search }, result) => {
                let chunk = search.probe().expect("search is running");
                let header = match result {
                    Ok(response) => ChunkHeader::decode_checked(&response.body, log_id, chunk)?,
                    Err(IoError::NotFound) => return Err(Error::Fenced),
                    Err(error) => return Err(unexpected(error)),
                };
                search.observe(chunk, Some(header));
                self.continue_chunk_trim(target, search);
            }
            (Maintenance::FindTrimSegment { target, mut search }, result) => {
                let segment = search.probe().expect("search is running");
                search.observe(segment, self.optional_header(result, segment)?);
                self.continue_segment_trim(target, search);
            }
            (Maintenance::ReadForChunk(mut builder), Ok(response)) => {
                let segment = Segment::decode(response.body)?;
                segment.header.check_identity(log_id, builder.cursor)?;
                if !builder.fits(&segment) {
                    self.write_chunk(builder);
                    return Ok(());
                }
                builder.add(segment, self.manifest.segments_from())?;
                if builder.cursor < builder.end {
                    self.read_for_chunk(builder);
                } else {
                    self.write_chunk(builder);
                }
            }
            (Maintenance::ReadForChunk(_), Err(IoError::NotFound)) => return Err(Error::Fenced),
            (Maintenance::WriteChunk(chunk), Ok(_)) => self.chunk_written(&chunk),
            (Maintenance::WriteChunk(chunk), Err(IoError::Conflict)) => {
                let op = Op::GetChunkHeader { chunk: chunk.chunk };
                self.maintenance_lane.start(op, &mut self.outbox);
                self.maintenance = Maintenance::CheckChunkWrite(chunk);
            }
            (Maintenance::CheckChunkWrite(chunk), Ok(response)) => {
                let slot = chunk.chunk;
                let found = ChunkHeader::decode_checked(&response.body, log_id, slot)?;
                if found.first_segment != chunk.first_segment {
                    return Err(Error::Corrupt(format!(
                        "chunk {slot} starts at segment {} instead of the segment floor",
                        found.first_segment
                    )));
                }
                self.chunk_written(&found);
            }
            (Maintenance::CheckChunkWrite(_), Err(IoError::NotFound)) => {
                return Err(Error::Fenced);
            }
            (Maintenance::UpdateManifest(proposal), Ok(response)) => {
                self.manifest_updated(proposal.manifest, response.version, now);
            }
            (Maintenance::UpdateManifest(proposal), Err(IoError::Conflict | IoError::NotFound)) => {
                self.maintenance_lane
                    .start(Op::GetManifest, &mut self.outbox);
                self.maintenance = Maintenance::CheckManifestUpdate(proposal);
            }
            (Maintenance::CheckManifestUpdate(proposal), Ok(response)) => {
                if response.body == proposal.body {
                    self.manifest_updated(proposal.manifest, response.version, now);
                    return Ok(());
                }
                // Only this writer changes the manifest at its epoch, so this is an earlier
                // write of ours that failed or timed out and still took effect.
                let current = Manifest::decode(&response.body)?;
                if current.epoch != self.manifest.epoch || current.writer_id != self.writer_id {
                    return Err(Error::Fenced);
                }
                if proposal.manifest.trim_before > self.manifest.trim_before {
                    self.trim_requested =
                        self.trim_requested.max(Some(proposal.manifest.trim_before));
                }
                self.manifest_updated(current, response.version, now);
            }
            (Maintenance::Inspect { up_to, cursor }, result) => {
                match self.optional_header(result, cursor)? {
                    Some(header) if !header.is_fence() => {
                        let op = Op::DeleteSegment { segment: cursor };
                        self.maintenance_lane.start(op, &mut self.outbox);
                        self.maintenance = Maintenance::Delete { up_to, cursor };
                    }
                    _ => self.inspect(up_to, cursor.next()),
                }
            }
            (Maintenance::Delete { up_to, cursor }, Ok(_) | Err(IoError::NotFound)) => {
                self.inspect(up_to, cursor.next());
            }
            (Maintenance::DeleteChunk { up_to, cursor }, Ok(_) | Err(IoError::NotFound)) => {
                self.delete_chunk(up_to, cursor.next());
            }
            (_, Err(error)) => return Err(unexpected(error)),
            (Maintenance::Idle | Maintenance::Paused { .. }, Ok(_)) => {
                unreachable!("an idle maintenance lane has no request")
            }
        }
        Ok(())
    }

    fn optional_header(
        &self,
        result: IoResult,
        segment: SegmentId,
    ) -> Result<Option<SegmentHeader>, Error> {
        match result {
            Ok(response) => {
                SegmentHeader::decode_checked(&response.body, self.manifest.log_id, segment)
                    .map(Some)
            }
            Err(IoError::NotFound) => Ok(None),
            Err(error) => Err(unexpected(error)),
        }
    }

    fn manifest_updated(&mut self, manifest: Manifest, version: Version, now: Duration) {
        let trimmed = manifest.trim_before > self.manifest.trim_before;
        self.manifest = manifest;
        self.manifest_version = version;
        if trimmed {
            self.events.push_back(WriterEvent::Trimmed {
                trim_before: self.manifest.trim_before,
            });
        }
        if self.collection.is_some_and(|c| {
            c.up_to.segments <= self.manifest.segments_collected_before
                && c.up_to.chunks <= self.manifest.chunks_collected_before
        }) {
            self.collection = None;
        }
        self.schedule_collection(now);
    }

    /// Deletion waits for the grace period so that readers can finish trimmed and compacted
    /// objects.
    fn schedule_collection(&mut self, now: Duration) {
        let manifest = &self.manifest;
        let pending = manifest.segments_collected_before < manifest.segment_floor
            || manifest.chunks_collected_before < manifest.chunk_floor;
        if self.collection.is_none() && pending {
            self.collection = Some(ScheduledCollection {
                up_to: Collection {
                    segments: manifest.segment_floor,
                    chunks: manifest.chunk_floor,
                },
                at: now.saturating_add(self.config.deletion_grace),
            });
        }
    }

    fn stop(&mut self, error: Error) {
        self.stopped = Some(error.clone());
        self.events.push_back(WriterEvent::Stopped(error));
        self.outbox.clear();
        self.commit_lane.abandon();
        self.maintenance_lane.abandon();
        self.batch = Batch::default();
    }
}
