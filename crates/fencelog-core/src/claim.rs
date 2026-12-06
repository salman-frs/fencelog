use std::time::Duration;

use bytes::Bytes;

use crate::counting::{Gap, Headers};
use crate::format::{LogId, Manifest, Segment, SegmentHeader, SegmentId, WriterId};
use crate::io::{
    Completion, ConflictRetries, IoError, IoId, IoResult, Lane, Op, Outbox, Request, Response,
    Version, unexpected,
};
use crate::search::Search;
use crate::{Error, Writer, WriterConfig};

/// Takes ownership of a log and fences every earlier writer.
///
/// 1. Increment the epoch in the manifest with compare-and-swap, creating the log if needed.
/// 2. Find the first empty slot, and the end offset of the last data segment that counts.
/// 3. Write a fence segment into the empty slot, so an earlier writer can no longer commit. If
///    the slot is taken, find it again, up to [`WriterConfig::max_fence_attempts`] times.
/// 4. Fence the slots after it that an earlier writer may still write, as many as the pipeline
///    depth in the manifest.
/// 5. Read the manifest again. A newer claim that started meanwhile wins, and a newer writer
///    may have trimmed and deleted segments during steps 2 to 4, so the fences only count if
///    the epoch is still ours.
pub struct Claim {
    config: WriterConfig,
    writer_id: WriterId,
    new_log_id: LogId,
    outbox: Outbox,
    lane: Lane,
    step: Step,
    /// Pipeline depth in the manifest the claim replaced.
    window: u32,
    headers: Headers,
    lost_fence_slots: u32,
    conflict_retries: ConflictRetries,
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
    /// Reads the headers before the first empty slot that decide where the log ends.
    Locate {
        manifest: Manifest,
        empty: SegmentId,
        reading: SegmentId,
    },
    WriteFence {
        manifest: Manifest,
        tail: Tail,
    },
    CheckFenceWrite {
        manifest: Manifest,
        tail: Tail,
    },
    FenceWindow {
        manifest: Manifest,
        tail: Tail,
        slot: SegmentId,
    },
    CheckWindowFence {
        manifest: Manifest,
        tail: Tail,
        slot: SegmentId,
    },
    Confirm {
        manifest: Manifest,
        tail: Tail,
    },
    Finished,
}

struct Proposal {
    manifest: Manifest,
    body: Bytes,
    /// `None` creates the log.
    expected: Option<Version>,
}

impl Proposal {
    fn put(&self) -> Op {
        Op::PutManifest {
            body: self.body.clone(),
            expected: self.expected.clone(),
        }
    }
}

/// Where the claim fences and where the log it takes over ends.
#[derive(Clone, Copy)]
struct Tail {
    /// First empty slot. Every slot before it holds a segment.
    fence_at: SegmentId,
    /// Slots from `fence_at` that earlier writers may still write.
    window: u32,
    next_offset: u64,
}

impl Tail {
    /// Where the new writer's segments start.
    fn writer_start(&self) -> SegmentId {
        SegmentId(self.fence_at.0 + u64::from(self.window))
    }
}

enum Located {
    Read(SegmentId),
    Tail(Tail),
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
            window: 1,
            headers: Headers::default(),
            lost_fence_slots: 0,
            conflict_retries: ConflictRetries::default(),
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
                    let manifest = Manifest {
                        pipeline_depth: self.config.pipeline_depth(),
                        ..Manifest::new(self.new_log_id, self.writer_id)
                    };
                    Ok(self.write_manifest(manifest, None))
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::WriteManifest(proposal) => match result {
                Ok(_) => self.find_tail(proposal.manifest),
                Err(IoError::Conflict | IoError::NotFound) => {
                    self.send(Op::GetManifest);
                    Ok(Step::CheckManifestWrite(proposal))
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::CheckManifestWrite(proposal) => match result {
                Ok(response) if response.body == proposal.body => self.find_tail(proposal.manifest),
                Err(IoError::NotFound) if proposal.expected.is_none() => {
                    self.resend_create(proposal.put(), now)?;
                    Ok(Step::WriteManifest(proposal))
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
                let header = optional_header(result, &manifest, segment)?;
                self.headers.insert(segment, header.clone());
                search.observe(segment, header);
                self.continue_tail_search(manifest, search)
            }
            Step::Locate {
                manifest,
                empty,
                reading,
            } => {
                let header = optional_header(result, &manifest, reading)?;
                self.headers.insert(reading, header);
                self.locate(manifest, empty)
            }
            Step::WriteFence { manifest, tail } => match result {
                Ok(_) => Ok(self.fence_window(manifest, tail, tail.fence_at.next())),
                Err(IoError::Conflict) => {
                    self.send(Op::GetSegmentHeader {
                        segment: tail.fence_at,
                    });
                    Ok(Step::CheckFenceWrite { manifest, tail })
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::CheckFenceWrite { manifest, tail } => match result {
                Ok(response) => {
                    let slot = tail.fence_at;
                    let found =
                        SegmentHeader::decode_checked(&response.body, manifest.log_id, slot)?;
                    if found == self.fence(&manifest, slot, &tail) {
                        return Ok(self.fence_window(manifest, tail, slot.next()));
                    }
                    if found.epoch > manifest.epoch {
                        return Err(Error::Fenced);
                    }
                    self.lost_fence_slots += 1;
                    if self.lost_fence_slots >= self.config.max_fence_attempts {
                        return Err(Error::Contended);
                    }
                    self.headers = Headers::default();
                    self.headers.insert(slot, Some(found.clone()));
                    let mut search = Search::tail(slot);
                    search.observe(slot, Some(found));
                    self.continue_tail_search(manifest, search)
                }
                Err(IoError::NotFound) => {
                    let fence = self.fence(&manifest, tail.fence_at, &tail);
                    self.resend_create(put_fence(fence), now)?;
                    Ok(Step::WriteFence { manifest, tail })
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::FenceWindow {
                manifest,
                tail,
                slot,
            } => match result {
                Ok(_) => Ok(self.fence_window(manifest, tail, slot.next())),
                Err(IoError::Conflict) => {
                    self.send(Op::GetSegmentHeader { segment: slot });
                    Ok(Step::CheckWindowFence {
                        manifest,
                        tail,
                        slot,
                    })
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::CheckWindowFence {
                manifest,
                tail,
                slot,
            } => match result {
                // An earlier writer's late segment write is fenced by the claim's first fence.
                Ok(response) => {
                    let found =
                        SegmentHeader::decode_checked(&response.body, manifest.log_id, slot)?;
                    if found.epoch > manifest.epoch {
                        return Err(Error::Fenced);
                    }
                    Ok(self.fence_window(manifest, tail, slot.next()))
                }
                Err(IoError::NotFound) => {
                    self.resend_create(put_fence(self.fence(&manifest, slot, &tail)), now)?;
                    Ok(Step::FenceWindow {
                        manifest,
                        tail,
                        slot,
                    })
                }
                Err(error) => Err(unexpected(error)),
            },
            Step::Confirm { manifest, tail } => match result {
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
                        tail.writer_start(),
                        tail.next_offset,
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
        self.window = current.pipeline_depth;
        let claimed = Manifest {
            epoch,
            writer_id: self.writer_id,
            pipeline_depth: current.pipeline_depth.max(self.config.pipeline_depth()),
            ..current
        };
        Ok(self.write_manifest(claimed, Some(response.version)))
    }

    fn write_manifest(&mut self, manifest: Manifest, expected: Option<Version>) -> Step {
        let proposal = Proposal {
            body: manifest.encode(),
            manifest,
            expected,
        };
        self.send(proposal.put());
        Step::WriteManifest(proposal)
    }

    fn find_tail(&mut self, manifest: Manifest) -> Result<Step, Error> {
        let search = Search::tail(manifest.segment_floor);
        self.continue_tail_search(manifest, search)
    }

    fn continue_tail_search(
        &mut self,
        manifest: Manifest,
        search: Search<SegmentHeader>,
    ) -> Result<Step, Error> {
        if let Some(segment) = search.probe() {
            self.send(Op::GetSegmentHeader { segment });
            return Ok(Step::FindTail { manifest, search });
        }
        let empty = search.found().expect("search has finished").at;
        self.locate(manifest, empty)
    }

    fn locate(&mut self, manifest: Manifest, empty: SegmentId) -> Result<Step, Error> {
        match locate_tail(&self.headers, &manifest, empty, self.window)? {
            Located::Read(reading) => {
                self.send(Op::GetSegmentHeader { segment: reading });
                Ok(Step::Locate {
                    manifest,
                    empty,
                    reading,
                })
            }
            Located::Tail(tail) => {
                self.send(put_fence(self.fence(&manifest, tail.fence_at, &tail)));
                Ok(Step::WriteFence { manifest, tail })
            }
        }
    }

    /// Fences `slot` if it is in the window, and confirms the claim after the window.
    fn fence_window(&mut self, manifest: Manifest, tail: Tail, slot: SegmentId) -> Step {
        if slot >= tail.writer_start() {
            self.send(Op::GetManifest);
            return Step::Confirm { manifest, tail };
        }
        self.send(put_fence(self.fence(&manifest, slot, &tail)));
        Step::FenceWindow {
            manifest,
            tail,
            slot,
        }
    }

    fn fence(&self, manifest: &Manifest, segment: SegmentId, tail: &Tail) -> SegmentHeader {
        SegmentHeader {
            log_id: manifest.log_id,
            segment,
            epoch: manifest.epoch,
            writer_id: self.writer_id,
            first_offset: tail.next_offset,
            record_count: 0,
            depends_on: 0,
        }
    }

    fn send(&mut self, op: Op) {
        self.lane.start(op, &mut self.outbox);
    }

    /// Sends a create again whose conflict found the object missing.
    fn resend_create(&mut self, op: Op, now: Duration) -> Result<(), Error> {
        let resend_at = self.conflict_retries.resend_at(now, &self.config.retry)?;
        self.lane.start_at(op, resend_at);
        Ok(())
    }
}

/// Finds where to fence, given `empty`, an empty slot right after a segment or at the floor.
///
/// Empty slots before `empty` can only be among the slots the segment before it depends on: its
/// writer had seen every earlier slot filled. The first of them is where an earlier writer's
/// segment writes stop counting, so the claim fences it. The log ends with the last segment
/// before it that counts.
fn locate_tail(
    headers: &Headers,
    manifest: &Manifest,
    empty: SegmentId,
    window: u32,
) -> Result<Located, Error> {
    let floor = manifest.segment_floor;
    let mut fence_at = empty;
    if empty > floor {
        let last = present(headers, SegmentId(empty.0 - 1))?;
        let depends_from = SegmentId(last.segment.0 - u64::from(last.depends_on)).max(floor);
        for number in depends_from.0..last.segment.0 {
            match headers.get(SegmentId(number)) {
                None => return Ok(Located::Read(SegmentId(number))),
                Some(None) => {
                    fence_at = SegmentId(number);
                    break;
                }
                Some(Some(_)) => {}
            }
        }
    }

    let mut slot = fence_at;
    let next_offset = loop {
        if slot <= floor {
            break manifest.segments_from();
        }
        slot = SegmentId(slot.0 - 1);
        let Some(found) = headers.get(slot) else {
            return Ok(Located::Read(slot));
        };
        let header = found.ok_or(Error::Fenced)?;
        if header.is_fence() {
            continue;
        }
        let run = match headers.run_before(header, floor) {
            Ok(run) => run,
            Err(Gap::Unread(segment)) => return Ok(Located::Read(segment)),
            // Every slot before the first empty one holds a segment unless a newer writer
            // collected it.
            Err(Gap::Missing(_)) => return Err(Error::Fenced),
        };
        if run.counts(header) {
            break header.end_offset();
        }
    };
    Ok(Located::Tail(Tail {
        fence_at,
        window,
        next_offset,
    }))
}

fn present(headers: &Headers, segment: SegmentId) -> Result<&SegmentHeader, Error> {
    match headers.get(segment) {
        Some(Some(header)) => Ok(header),
        _ => Err(Error::Corrupt(format!(
            "tail search did not read segment {segment}"
        ))),
    }
}

fn put_fence(header: SegmentHeader) -> Op {
    let fence = Segment {
        header,
        records: Vec::new(),
    };
    Op::PutSegment {
        segment: fence.header.segment,
        body: fence.encode(),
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
