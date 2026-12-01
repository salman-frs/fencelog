use std::collections::VecDeque;
use std::time::Duration;

use crate::format::{ChunkId, Manifest, SEGMENT_HEADER_LEN, SegmentId};
use crate::io::{Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, unexpected};
use crate::{Error, RetryPolicy};

/// Orphans a sweep deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Swept {
    pub segments: u64,
    pub chunks: u64,
}

/// Deletes orphans: data segments below the manifest's `segments_collected_before` and chunks
/// below its `chunks_collected_before`. A write that lands after its object was deleted creates
/// the object again, and only a list finds it.
///
/// 1. Read the manifest.
/// 2. List the segments and keep those below the collected bound that are longer than a fence.
/// 3. List the chunks and keep those below the collected bound.
/// 4. Delete them one at a time.
///
/// Fences stay, since they keep fenced writers from committing. A sweep changes nothing that a
/// writer or reader relies on, so it needs no claim and may run alongside them.
pub struct Sweep {
    retry: RetryPolicy,
    outbox: Outbox,
    lane: Lane,
    step: Step,
    swept: Swept,
    outcome: Option<Result<Swept, Error>>,
}

enum Step {
    ReadManifest,
    ListSegments(Manifest),
    ListChunks {
        manifest: Manifest,
        orphans: VecDeque<Orphan>,
    },
    /// Deletes the first orphan.
    Delete(VecDeque<Orphan>),
    Finished,
}

#[derive(Clone, Copy)]
enum Orphan {
    Segment(SegmentId),
    Chunk(ChunkId),
}

impl Orphan {
    fn delete(self) -> Op {
        match self {
            Orphan::Segment(segment) => Op::DeleteSegment { segment },
            Orphan::Chunk(chunk) => Op::DeleteChunk { chunk },
        }
    }
}

impl Sweep {
    pub fn new(retry: RetryPolicy) -> Sweep {
        let mut sweep = Sweep {
            retry,
            outbox: Outbox::default(),
            lane: Lane::default(),
            step: Step::ReadManifest,
            swept: Swept::default(),
            outcome: None,
        };
        sweep.lane.start(Op::GetManifest, &mut sweep.outbox);
        sweep
    }

    pub fn poll_request(&mut self) -> Option<Request> {
        self.outbox.pop()
    }

    /// Returns what the sweep deleted once it has finished, or the error that ended it.
    pub fn poll_outcome(&mut self) -> Option<Result<Swept, Error>> {
        self.outcome.take()
    }

    pub fn poll_timeout(&self) -> Option<Duration> {
        self.lane.deadline()
    }

    pub fn handle_timeout(&mut self, now: Duration) {
        self.lane.handle_timeout(now, &mut self.outbox);
    }

    pub fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        if !self.lane.owns(id) {
            return;
        }
        let Completion::Done(result) = self.lane.complete(result, now, &self.retry) else {
            return;
        };
        let step = std::mem::replace(&mut self.step, Step::Finished);
        match self.advance(step, result) {
            Ok(Step::Finished) => self.outcome = Some(Ok(self.swept)),
            Ok(next) => self.step = next,
            Err(error) => self.outcome = Some(Err(error)),
        }
    }

    fn advance(&mut self, step: Step, result: IoResult) -> Result<Step, Error> {
        match (step, result) {
            (Step::ReadManifest, Ok(response)) => {
                let manifest = Manifest::decode(&response.body)?;
                self.lane.start(Op::ListSegments, &mut self.outbox);
                Ok(Step::ListSegments(manifest))
            }
            (Step::ReadManifest, Err(IoError::NotFound)) => Ok(Step::Finished),
            (Step::ListSegments(manifest), Ok(response)) => {
                let orphans = response
                    .listed
                    .iter()
                    .filter(|object| object.len > SEGMENT_HEADER_LEN as u64)
                    .filter_map(|object| SegmentId::from_key(&object.key))
                    .filter(|&segment| segment < manifest.segments_collected_before)
                    .map(Orphan::Segment)
                    .collect();
                self.lane.start(Op::ListChunks, &mut self.outbox);
                Ok(Step::ListChunks { manifest, orphans })
            }
            (Step::ListChunks { manifest, orphans }, Ok(response)) => {
                let chunks = response
                    .listed
                    .iter()
                    .filter_map(|object| ChunkId::from_key(&object.key))
                    .filter(|&chunk| chunk < manifest.chunks_collected_before)
                    .map(Orphan::Chunk);
                Ok(self.delete_first(orphans.into_iter().chain(chunks).collect()))
            }
            (Step::Delete(mut orphans), Ok(_) | Err(IoError::NotFound)) => {
                match orphans.pop_front().expect("a deletion is running") {
                    Orphan::Segment(_) => self.swept.segments += 1,
                    Orphan::Chunk(_) => self.swept.chunks += 1,
                }
                Ok(self.delete_first(orphans))
            }
            (_, Err(error)) => Err(unexpected(error)),
            (Step::Finished, Ok(_)) => unreachable!("a finished sweep has no request"),
        }
    }

    fn delete_first(&mut self, orphans: VecDeque<Orphan>) -> Step {
        let Some(&first) = orphans.front() else {
            return Step::Finished;
        };
        self.lane.start(first.delete(), &mut self.outbox);
        Step::Delete(orphans)
    }
}
