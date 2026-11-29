use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::format::{
    MAX_RECORD_LEN, MAX_SEGMENT_LEN, Manifest, SEGMENT_HEADER_LEN, Segment, SegmentHeader,
    SegmentId, WriterId, stored_record_len,
};
use crate::io::{
    Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, Version, earliest, unexpected,
};
use crate::search::SegmentSearch;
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
/// into segments of at most [`WriterConfig::max_batch_bytes`]. Trims and deletions run on a
/// second lane so they never delay commits. Only [`Error::Fenced`] and [`Error::Corrupt`] from
/// that lane stop the writer. After any other failure it waits [`RetryPolicy::max_backoff`] and starts over,
/// failing the trim in progress but not the deletion, which is tried again.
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

struct ScheduledCollection {
    up_to: SegmentId,
    at: Duration,
}

/// Trims and deletions. Deletion keeps fence segments: a writer that was fenced while paused
/// may still try to create the segment right after its last commit, and that slot always holds
/// the fence of the claim that followed it.
enum Maintenance {
    Idle,
    Paused { until: Duration },
    FindTrimSegment { target: u64, search: SegmentSearch },
    UpdateManifest(Proposal),
    CheckManifestUpdate(Proposal),
    Inspect { up_to: SegmentId, cursor: SegmentId },
    Delete { up_to: SegmentId, cursor: SegmentId },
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
            Maintenance::Idle => self.collection.as_ref().map(|c| c.at),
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
                let search = SegmentSearch::offset(self.manifest.trim_segment, target);
                self.continue_trim(target, search);
                return;
            }
            self.events.push_back(WriterEvent::Trimmed {
                trim_before: self.manifest.trim_before,
            });
        }
        if let Some(collection) = &self.collection
            && collection.at <= now
        {
            self.inspect(collection.up_to, self.manifest.collected_before);
        }
    }

    fn continue_trim(&mut self, target: u64, search: SegmentSearch) {
        if let Some(segment) = search.probe() {
            let op = Op::GetSegmentHeader { segment };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::FindTrimSegment { target, search };
            return;
        }
        let found = search.found().expect("search has finished");
        self.propose(Manifest {
            trim_before: target,
            trim_segment: found.segment,
            ..self.manifest.clone()
        });
    }

    /// Deletes data segments from `cursor` up to `up_to`, one at a time.
    fn inspect(&mut self, up_to: SegmentId, cursor: SegmentId) {
        if cursor < up_to {
            let op = Op::GetSegmentHeader { segment: cursor };
            self.maintenance_lane.start(op, &mut self.outbox);
            self.maintenance = Maintenance::Inspect { up_to, cursor };
        } else if up_to > self.manifest.collected_before {
            self.propose(Manifest {
                collected_before: up_to,
                ..self.manifest.clone()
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
            Maintenance::FindTrimSegment { .. } => true,
            Maintenance::UpdateManifest(proposal) | Maintenance::CheckManifestUpdate(proposal) => {
                proposal.manifest.trim_before > self.manifest.trim_before
            }
            _ => false,
        }
    }

    fn advance_maintenance(&mut self, result: IoResult, now: Duration) -> Result<(), Error> {
        match (
            std::mem::replace(&mut self.maintenance, Maintenance::Idle),
            result,
        ) {
            (Maintenance::FindTrimSegment { target, mut search }, result) => {
                let segment = search.probe().expect("search is running");
                search.observe(segment, self.optional_header(result, segment)?);
                self.continue_trim(target, search);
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
        if self
            .collection
            .as_ref()
            .is_some_and(|c| c.up_to <= self.manifest.collected_before)
        {
            self.collection = None;
        }
        self.schedule_collection(now);
    }

    /// Deletion waits for the grace period so that readers can finish trimmed segments.
    fn schedule_collection(&mut self, now: Duration) {
        if self.collection.is_none() && self.manifest.collected_before < self.manifest.trim_segment
        {
            self.collection = Some(ScheduledCollection {
                up_to: self.manifest.trim_segment,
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
