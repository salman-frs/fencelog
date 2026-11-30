use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::format::{
    Chunk, ChunkHeader, ChunkId, LogId, Manifest, Segment, SegmentHeader, SegmentId,
};
use crate::io::{
    Completion, IoError, IoId, IoResult, Lane, Op, Outbox, Request, earliest, unexpected,
};
use crate::search::Search;
use crate::{Error, ReaderConfig};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub data: Bytes,
}

/// Reads records in offset order from a starting offset and then follows the tail.
///
/// Records below the manifest's `compacted_before` are read from chunks, and the rest from
/// segments. After the last chunk the manifest listed, the reader reads it again, since
/// compaction may have replaced the segments that follow with more chunks.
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
    SeekChunk(Search<ChunkHeader>),
    ReadChunk {
        chunk: ChunkId,
        expected_first: Option<u64>,
    },
    Seek(Search<SegmentHeader>),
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
    /// The reader read every chunk the manifest listed, and `chunk` comes next.
    MoreChunks {
        chunk: ChunkId,
        expected_first: Option<u64>,
    },
    /// `chunk` is missing or does not continue the previous chunk, which only a trim explains.
    /// A seek that started from an older manifest may also probe a chunk below the floor.
    RecheckChunk {
        chunk: ChunkId,
    },
    /// The reader is waiting at `segment`, or found that `segment` does not continue the
    /// previous one. Either can mean that a trim or compaction deleted segments under it, and a
    /// stale fence may since have taken the place of a deleted segment.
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
            State::SeekChunk(search) => Some(Op::GetChunkHeader {
                chunk: search.probe().expect("search is running"),
            }),
            State::ReadChunk { chunk, .. } => Some(Op::GetChunk { chunk: *chunk }),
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
            (State::SeekChunk(mut search), result) => {
                let chunk = search.probe().expect("search is running");
                let header = match result {
                    Ok(response) => {
                        ChunkHeader::decode_checked(&response.body, self.log_id(), chunk)?
                    }
                    Err(IoError::NotFound) => {
                        self.state = State::ReadManifest(Purpose::RecheckChunk { chunk });
                        return Ok(());
                    }
                    Err(error) => return Err(unexpected(error)),
                };
                search.observe(chunk, Some(header));
                self.state = match search.found() {
                    Some(found) if found.at == self.next_chunk() => {
                        return Err(Error::Corrupt(format!(
                            "no chunk holds offset {}",
                            self.position
                        )));
                    }
                    Some(found) => State::ReadChunk {
                        chunk: found.at,
                        expected_first: found.first_offset,
                    },
                    None => State::SeekChunk(search),
                };
            }
            (
                State::ReadChunk {
                    chunk,
                    expected_first,
                },
                Ok(response),
            ) => self.deliver_chunk(chunk, expected_first, response.body)?,
            (State::ReadChunk { chunk, .. }, Err(IoError::NotFound)) => {
                self.state = State::ReadManifest(Purpose::RecheckChunk { chunk });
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
                        segment: found.at,
                        expected_first: found.first_offset,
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
        match purpose {
            Purpose::Open => Ok(self.seek(manifest)),
            Purpose::MoreChunks {
                chunk,
                expected_first,
            } if chunk < manifest.next_chunk => Ok(State::ReadChunk {
                chunk,
                expected_first,
            }),
            Purpose::MoreChunks { .. } => Ok(self.seek(manifest)),
            Purpose::RecheckChunk { chunk } if chunk < manifest.chunk_floor => {
                Ok(self.seek(manifest))
            }
            Purpose::RecheckChunk { chunk } => Err(Error::Corrupt(format!(
                "chunk {chunk} is missing or does not continue the chunk before it"
            ))),
            Purpose::Recheck { segment, .. }
                if segment <= manifest.segment_floor
                    || self.position < manifest.compacted_before =>
            {
                Ok(self.seek(manifest))
            }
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

    fn seek(&self, manifest: &Manifest) -> State {
        if self.position < manifest.compacted_before {
            State::SeekChunk(Search::chunks(manifest, self.position))
        } else {
            State::Seek(Search::segments(manifest, self.position))
        }
    }

    fn deliver_chunk(
        &mut self,
        chunk: ChunkId,
        expected_first: Option<u64>,
        body: Bytes,
    ) -> Result<(), Error> {
        let Chunk { header, records } = Chunk::decode(body)?;
        header.check_identity(self.log_id(), chunk)?;
        self.poll_delay = self.config.min_poll_delay;
        let mut expected_next = expected_first;
        if header.record_count > 0 {
            let leaves_gap = header.first_offset > self.position;
            if leaves_gap || expected_first.is_some_and(|e| e != header.first_offset) {
                self.state = State::ReadManifest(Purpose::RecheckChunk { chunk });
                return Ok(());
            }
            self.take(header.first_offset, records);
            expected_next = Some(header.end_offset());
        }
        let next = chunk.next();
        self.state = if next < self.next_chunk() {
            State::ReadChunk {
                chunk: next,
                expected_first: expected_next,
            }
        } else {
            State::ReadManifest(Purpose::MoreChunks {
                chunk: next,
                expected_first: expected_next,
            })
        };
        Ok(())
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
        self.take(header.first_offset, records);
        self.state = State::Read {
            segment: segment.next(),
            expected_first: Some(header.end_offset()),
        };
        Ok(())
    }

    /// Queues the records from the reader's position on, where `records` start at `first_offset`.
    fn take(&mut self, first_offset: u64, records: Vec<Bytes>) {
        let mut offset = first_offset;
        for data in records {
            if offset >= self.position {
                self.records.push_back(Record { offset, data });
            }
            offset += 1;
        }
        self.position = self.position.max(offset);
    }

    fn next_poll_delay(&mut self) -> Duration {
        let delay = self.poll_delay;
        self.poll_delay = delay.saturating_mul(2).min(self.config.max_poll_delay);
        delay
    }

    fn log_id(&self) -> LogId {
        self.read_manifest().log_id
    }

    fn next_chunk(&self) -> ChunkId {
        self.read_manifest().next_chunk
    }

    fn read_manifest(&self) -> &Manifest {
        self.manifest
            .as_ref()
            .expect("the manifest is read before any segment or chunk")
    }
}
