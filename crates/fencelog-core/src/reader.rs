use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::format::{LogId, Manifest, Segment, SegmentHeader, SegmentId};
use crate::io::{
    Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, earliest, unexpected,
};
use crate::search::SegmentSearch;
use crate::{Error, ReaderConfig};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub data: Bytes,
}

/// Reads records in offset order from a starting offset and then follows the tail.
///
/// The next request is only issued once every delivered record has been taken with
/// [`Reader::poll_record`], so a slow consumer slows down reading.
pub struct Reader {
    config: ReaderConfig,
    outbox: Outbox,
    lane: Lane,
    /// Next offset to deliver.
    position: u64,
    manifest: Option<Manifest>,
    manifest_read_at: Duration,
    poll_delay: Duration,
    state: State,
    records: VecDeque<Record>,
    error: Option<Error>,
}

enum State {
    ReadManifest(Purpose),
    WaitForManifest {
        until: Duration,
    },
    Seek(SegmentSearch),
    Read {
        segment: SegmentId,
        expected_first: Option<u64>,
    },
    WaitForSegment {
        segment: SegmentId,
        expected_first: Option<u64>,
        until: Duration,
    },
    Stopped,
}

enum Purpose {
    Open,
    /// The reader is waiting at `segment`, or found that `segment` does not continue the
    /// previous one. Either can mean that a trim deleted segments under it.
    Recheck {
        segment: SegmentId,
        expected_first: Option<u64>,
        discontinuous: bool,
    },
}

impl Reader {
    pub fn new(start: u64, config: ReaderConfig) -> Reader {
        Reader {
            poll_delay: config.min_poll_delay,
            config,
            outbox: Outbox::default(),
            lane: Lane::default(),
            position: start,
            manifest: None,
            manifest_read_at: Duration::ZERO,
            state: State::ReadManifest(Purpose::Open),
            records: VecDeque::new(),
            error: None,
        }
    }

    /// Returns the next record, or the error that stopped the reader after its last record.
    pub fn poll_record(&mut self) -> Option<Result<Record, Error>> {
        match self.records.pop_front() {
            Some(record) => Some(Ok(record)),
            None => self.error.take().map(Err),
        }
    }

    pub fn poll_request(&mut self) -> Option<Request> {
        if self.records.is_empty()
            && self.lane.is_idle()
            && let Some(op) = self.next_op()
        {
            self.lane.start(op, &mut self.outbox);
        }
        self.outbox.pop()
    }

    pub fn poll_timeout(&self) -> Option<Duration> {
        let waiting_until = match self.state {
            State::WaitForManifest { until } | State::WaitForSegment { until, .. } => Some(until),
            _ => None,
        };
        earliest([self.lane.deadline(), waiting_until])
    }

    pub fn handle_timeout(&mut self, now: Duration) {
        self.lane.handle_timeout(now, &mut self.outbox);
        match self.state {
            State::WaitForManifest { until } if until <= now => {
                self.state = State::ReadManifest(Purpose::Open);
            }
            State::WaitForSegment {
                segment,
                expected_first,
                until,
            } if until <= now => {
                self.state = if now
                    >= self
                        .manifest_read_at
                        .saturating_add(self.config.manifest_refresh)
                {
                    State::ReadManifest(Purpose::Recheck {
                        segment,
                        expected_first,
                        discontinuous: false,
                    })
                } else {
                    State::Read {
                        segment,
                        expected_first,
                    }
                };
            }
            _ => {}
        }
    }

    pub fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        if !self.lane.owns(id) {
            return;
        }
        let Completion::Done(result) = self.lane.complete(result, now, &self.config.retry) else {
            return;
        };
        if let Err(error) = self.advance(result, now) {
            self.state = State::Stopped;
            self.error = Some(error);
        }
    }

    fn next_op(&self) -> Option<Op> {
        match &self.state {
            State::ReadManifest(_) => Some(Op::GetManifest),
            State::Seek(search) => Some(Op::GetSegmentHeader {
                segment: search.probe().expect("search is running"),
            }),
            State::Read { segment, .. } => Some(Op::GetSegment { segment: *segment }),
            State::WaitForManifest { .. } | State::WaitForSegment { .. } | State::Stopped => None,
        }
    }

    fn advance(&mut self, result: IoResult, now: Duration) -> Result<(), Error> {
        match (std::mem::replace(&mut self.state, State::Stopped), result) {
            (State::ReadManifest(purpose), Ok(response)) => {
                let manifest = Manifest::decode(&response.body)?;
                self.manifest_read_at = now;
                self.state = self.resume(&manifest, purpose)?;
                self.manifest = Some(manifest);
            }
            (State::ReadManifest(Purpose::Open), Err(IoError::NotFound)) => {
                self.state = State::WaitForManifest {
                    until: now.saturating_add(self.next_poll_delay()),
                };
            }
            (State::Seek(mut search), result) => {
                let segment = search.probe().expect("search is running");
                let header = match result {
                    Ok(response) => Some(SegmentHeader::decode_checked(
                        &response.body,
                        self.log_id(),
                        segment,
                    )?),
                    Err(IoError::NotFound) => None,
                    Err(error) => return Err(unexpected(error)),
                };
                search.observe(segment, header);
                self.state = match search.found() {
                    Some(found) => State::Read {
                        segment: found.segment,
                        expected_first: found.previous.map(|h| h.end_offset()),
                    },
                    None => State::Seek(search),
                };
            }
            (
                State::Read {
                    segment,
                    expected_first,
                },
                Ok(response),
            ) => self.deliver(segment, expected_first, response.body)?,
            (
                State::Read {
                    segment,
                    expected_first,
                },
                Err(IoError::NotFound),
            ) => {
                self.state = State::WaitForSegment {
                    segment,
                    expected_first,
                    until: now.saturating_add(self.next_poll_delay()),
                };
            }
            (_, Err(error)) => return Err(unexpected(error)),
            (_, Ok(_)) => unreachable!("only reading states send requests"),
        }
        Ok(())
    }

    fn resume(&self, manifest: &Manifest, purpose: Purpose) -> Result<State, Error> {
        if self.position < manifest.trim_before {
            return Err(Error::Trimmed {
                trim_before: manifest.trim_before,
            });
        }
        let seek = State::Seek(SegmentSearch::offset(manifest.trim_segment, self.position));
        match purpose {
            Purpose::Open => Ok(seek),
            Purpose::Recheck { segment, .. } if segment <= manifest.trim_segment => Ok(seek),
            Purpose::Recheck {
                discontinuous: true,
                segment,
                ..
            } => Err(Error::Corrupt(format!(
                "segment {segment} does not continue the segment before it"
            ))),
            Purpose::Recheck {
                segment,
                expected_first,
                ..
            } => Ok(State::Read {
                segment,
                expected_first,
            }),
        }
    }

    fn deliver(
        &mut self,
        segment: SegmentId,
        expected_first: Option<u64>,
        body: Bytes,
    ) -> Result<(), Error> {
        let Segment { header, records } = Segment::decode(body)?;
        header.check_identity(self.log_id(), segment)?;
        self.poll_delay = self.config.min_poll_delay;
        if header.is_fence() {
            // A fence's offset may come from an outdated view of the log, so it is not checked.
            self.state = State::Read {
                segment: segment.next(),
                expected_first,
            };
            return Ok(());
        }
        let leaves_gap = header.first_offset > self.position;
        if leaves_gap || expected_first.is_some_and(|expected| expected != header.first_offset) {
            self.state = State::ReadManifest(Purpose::Recheck {
                segment,
                expected_first,
                discontinuous: true,
            });
            return Ok(());
        }
        for (offset, data) in (header.first_offset..header.end_offset()).zip(records) {
            if offset >= self.position {
                self.records.push_back(Record { offset, data });
            }
        }
        self.position = self.position.max(header.end_offset());
        self.state = State::Read {
            segment: segment.next(),
            expected_first: Some(header.end_offset()),
        };
        Ok(())
    }

    fn next_poll_delay(&mut self) -> Duration {
        let delay = self.poll_delay;
        self.poll_delay = delay.saturating_mul(2).min(self.config.max_poll_delay);
        delay
    }

    fn log_id(&self) -> LogId {
        self.manifest
            .as_ref()
            .expect("the manifest is read before any segment")
            .log_id
    }
}
