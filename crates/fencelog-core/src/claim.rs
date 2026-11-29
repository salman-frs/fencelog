use std::time::Duration;

use bytes::Bytes;

use crate::format::{LogId, Manifest, Segment, SegmentHeader, SegmentId, WriterId};
use crate::io::{
    Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, Response, Version, unexpected,
};
use crate::search::Search;
use crate::{Error, Writer, WriterConfig};

/// Takes ownership of a log and fences every earlier writer.
///
/// 1. Increment the epoch in the manifest with compare-and-swap, creating the log if needed.
/// 2. Find the tail segment, and the end offset of the last data segment.
/// 3. Write a fence segment after the tail, so an earlier writer can no longer commit. If the
///    slot is taken, find the tail again, up to [`WriterConfig::max_fence_attempts`] times.
/// 4. Read the manifest again. A newer claim that started meanwhile wins, and a newer writer
///    may have trimmed and deleted segments during steps 2 and 3, so the fence only counts if
///    the epoch is still ours.
pub struct Claim {
    config: WriterConfig,
    writer_id: WriterId,
    new_log_id: LogId,
    outbox: Outbox,
    lane: Lane,
    step: Step,
    lost_fence_slots: u32,
    outcome: Option<Result<Writer, Error>>,
}

enum Step {
    ReadManifest,
    WriteManifest(Proposal),
    CheckManifestWrite(Proposal),
    FindTail {
        manifest: Manifest,
        search: Search<SegmentHeader>,
    },
    /// The tail is a fence, whose offset cannot be trusted, so the next offset comes from the
    /// last data segment before it.
    FindNextOffset {
        manifest: Manifest,
        fence_at: SegmentId,
        search: Search<SegmentHeader>,
    },
    WriteFence {
        manifest: Manifest,
        fence: SegmentHeader,
    },
    CheckFenceWrite {
        manifest: Manifest,
        fence: SegmentHeader,
    },
    Confirm {
        manifest: Manifest,
        fence: SegmentHeader,
    },
    Finished,
}

struct Proposal {
    manifest: Manifest,
    body: Bytes,
}

impl Claim {
    /// `new_log_id` is used only if the log does not exist yet. Both ids must be random.
    pub fn new(writer_id: WriterId, new_log_id: LogId, config: WriterConfig) -> Claim {
        let mut claim = Claim {
            config,
            writer_id,
            new_log_id,
            outbox: Outbox::default(),
            lane: Lane::default(),
            step: Step::ReadManifest,
            lost_fence_slots: 0,
            outcome: None,
        };
        claim.send(Op::GetManifest);
        claim
    }

    pub fn poll_request(&mut self) -> Option<Request> {
        self.outbox.pop()
    }

    /// Returns the writer once the claim has succeeded, or the error that ended it.
    pub fn poll_outcome(&mut self) -> Option<Result<Writer, Error>> {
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
        let Completion::Done(result) = self.lane.complete(result, now, &self.config.retry) else {
            return;
        };
        let step = std::mem::replace(&mut self.step, Step::Finished);
        match self.advance(step, result, now) {
            Ok(next) => self.step = next,
            Err(error) => self.outcome = Some(Err(error)),
        }
    }

    fn advance(&mut self, step: Step, result: IoResult, now: Duration) -> Result<Step, Error> {
        match step {
            Step::ReadManifest => match result {
                Ok(response) => self.propose(response),
                Err(IoError::NotFound) => {
                    let manifest = Manifest::new(self.new_log_id, self.writer_id);
                    Ok(self.write_manifest(manifest, None))
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::WriteManifest(proposal) => match result {
                Ok(_) => Ok(self.find_tail(proposal.manifest)),
                Err(IoError::Conflict | IoError::NotFound) => {
                    self.send(Op::GetManifest);
                    Ok(Step::CheckManifestWrite(proposal))
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::CheckManifestWrite(proposal) => match result {
                Ok(response) if response.body == proposal.body => {
                    Ok(self.find_tail(proposal.manifest))
                }
                Ok(response) => {
                    // The current writer may have trimmed meanwhile. Only a newer claim wins.
                    let current = Manifest::decode(&response.body)?;
                    if current.epoch >= proposal.manifest.epoch {
                        return Err(Error::Fenced);
                    }
                    self.propose(response)
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::FindTail {
                manifest,
                mut search,
            } => {
                let segment = search.probe().expect("search is running");
                search.observe(segment, optional_header(result, &manifest, segment)?);
                Ok(self.continue_tail_search(manifest, search))
            }
            Step::FindNextOffset {
                manifest,
                fence_at,
                mut search,
            } => {
                let segment = search.probe().expect("search is running");
                search.observe(segment, optional_header(result, &manifest, segment)?);
                Ok(self.continue_offset_search(manifest, fence_at, search))
            }
            Step::WriteFence { manifest, fence } => match result {
                Ok(_) => {
                    self.send(Op::GetManifest);
                    Ok(Step::Confirm { manifest, fence })
                }
                Err(IoError::Conflict) => {
                    self.send(Op::GetSegmentHeader {
                        segment: fence.segment,
                    });
                    Ok(Step::CheckFenceWrite { manifest, fence })
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::CheckFenceWrite { manifest, fence } => match result {
                Ok(response) => {
                    let found = SegmentHeader::decode_checked(
                        &response.body,
                        manifest.log_id,
                        fence.segment,
                    )?;
                    if found == fence {
                        self.send(Op::GetManifest);
                        return Ok(Step::Confirm { manifest, fence });
                    }
                    if found.epoch > manifest.epoch {
                        return Err(Error::Fenced);
                    }
                    self.lost_fence_slots += 1;
                    if self.lost_fence_slots >= self.config.max_fence_attempts {
                        return Err(Error::Contended);
                    }
                    let mut search = Search::tail(fence.segment);
                    search.observe(fence.segment, Some(found));
                    Ok(self.continue_tail_search(manifest, search))
                }
                Err(IoError::NotFound) => Err(Error::Fenced),
                Err(error) => Err(unexpected(error)),
            },
            Step::Confirm { manifest, fence } => match result {
                Ok(response) => {
                    let current = Manifest::decode(&response.body)?;
                    if current.epoch != manifest.epoch || current.writer_id != self.writer_id {
                        return Err(Error::Fenced);
                    }
                    let writer = Writer::new(
                        self.config.clone(),
                        self.writer_id,
                        current,
                        response.version,
                        &fence,
                        now,
                    );
                    self.outcome = Some(Ok(writer));
                    Ok(Step::Finished)
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::Finished => unreachable!("a finished claim sends no requests"),
        }
    }

    /// Proposes the next epoch on top of the manifest in `response`.
    fn propose(&mut self, response: Response) -> Result<Step, Error> {
        let current = Manifest::decode(&response.body)?;
        let epoch = current
            .epoch
            .checked_add(1)
            .ok_or_else(|| Error::Corrupt("manifest epoch is at its maximum".into()))?;
        let claimed = Manifest {
            epoch,
            writer_id: self.writer_id,
            ..current
        };
        Ok(self.write_manifest(claimed, Some(response.version)))
    }

    fn write_manifest(&mut self, manifest: Manifest, expected: Option<Version>) -> Step {
        let body = manifest.encode();
        self.send(Op::PutManifest {
            body: body.clone(),
            expected,
        });
        Step::WriteManifest(Proposal { manifest, body })
    }

    fn find_tail(&mut self, manifest: Manifest) -> Step {
        let search = Search::tail(manifest.segment_floor);
        self.continue_tail_search(manifest, search)
    }

    fn continue_tail_search(&mut self, manifest: Manifest, search: Search<SegmentHeader>) -> Step {
        if let Some(segment) = search.probe() {
            self.send(Op::GetSegmentHeader { segment });
            return Step::FindTail { manifest, search };
        }
        let found = search.found().expect("search has finished");
        match found.previous {
            Some(tail) if tail.is_fence() => {
                let search = Search::offset(manifest.segment_floor, u64::MAX);
                self.continue_offset_search(manifest, found.at, search)
            }
            tail => {
                let next_offset = tail.map_or(manifest.segments_from(), |t| t.end_offset());
                self.write_fence(manifest, found.at, next_offset)
            }
        }
    }

    fn continue_offset_search(
        &mut self,
        manifest: Manifest,
        fence_at: SegmentId,
        search: Search<SegmentHeader>,
    ) -> Step {
        if let Some(segment) = search.probe() {
            self.send(Op::GetSegmentHeader { segment });
            return Step::FindNextOffset {
                manifest,
                fence_at,
                search,
            };
        }
        let last_data = search.found().expect("search has finished").previous;
        let next_offset = last_data.map_or(manifest.segments_from(), |data| data.end_offset());
        self.write_fence(manifest, fence_at, next_offset)
    }

    fn write_fence(&mut self, manifest: Manifest, segment: SegmentId, next_offset: u64) -> Step {
        let fence = SegmentHeader {
            log_id: manifest.log_id,
            segment,
            epoch: manifest.epoch,
            writer_id: self.writer_id,
            first_offset: next_offset,
            record_count: 0,
        };
        let body = Segment {
            header: fence.clone(),
            records: Vec::new(),
        }
        .encode();
        self.send(Op::PutSegment { segment, body });
        Step::WriteFence { manifest, fence }
    }

    fn send(&mut self, op: Op) {
        self.lane.start(op, &mut self.outbox);
    }
}

fn optional_header(
    result: IoResult,
    manifest: &Manifest,
    segment: SegmentId,
) -> Result<Option<SegmentHeader>, Error> {
    match result {
        Ok(response) => {
            SegmentHeader::decode_checked(&response.body, manifest.log_id, segment).map(Some)
        }
        Err(IoError::NotFound) => Ok(None),
        Err(error) => Err(unexpected(error)),
    }
}
