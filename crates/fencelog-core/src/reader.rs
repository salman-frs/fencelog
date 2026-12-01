use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::counting::{Gap, Headers, Run};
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
/// Segments are read in slot order, and only those that count deliver records. Whether the
/// first segment after a seek counts may depend on the slots before it, whose headers the
/// reader reads first.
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
    Read(Position),
    /// Reads the headers of the slots that `segment` depends on.
    Verify {
        segment: Segment,
        expected_first: Option<u64>,
        headers: Headers,
        reading: SegmentId,
    },
    WaitForSegment {
        position: Position,
        until: Duration,
    },
    Stopped,
}

/// The next segment to read.
#[derive(Clone, Copy)]
struct Position {
    segment: SegmentId,
    /// First offset of the next segment that counts, if known.
    expected_first: Option<u64>,
    /// The run before `segment`, if known.
    run: Option<Run>,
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
    /// The reader is waiting at a segment, or found that it does not continue the previous
    /// one. Either can mean that a trim or compaction deleted segments under it, and a stale
    /// fence may since have taken the place of a deleted segment.
    Recheck {
        position: Position,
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
            State::WaitForSegment { position, until } if until <= now => {
                self.state = if now
                    >= self
                        .manifest_read_at
                        .saturating_add(self.config.manifest_refresh)
                {
                    State::ReadManifest(Purpose::Recheck {
                        position,
                        discontinuous: false,
                    })
                } else {
                    State::Read(position)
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
            State::Read(position) => Some(Op::GetSegment {
                segment: position.segment,
            }),
            State::Verify { reading, .. } => Some(Op::GetSegmentHeader { segment: *reading }),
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
                    // Headers of segments that do not count may mislead a search about the
                    // offsets after them, but never past the segment that holds its offset.
                    Some(found) => State::Read(Position {
                        segment: found.at,
                        expected_first: None,
                        run: (found.at == self.segment_floor()).then_some(Run::Floor),
                    }),
                    None => State::Seek(search),
                };
            }
            (State::Read(position), Ok(response)) => self.deliver(position, response.body)?,
            (State::Read(position), Err(IoError::NotFound)) => {
                self.state = State::WaitForSegment {
                    position,
                    until: now.saturating_add(self.next_poll_delay()),
                };
            }
            (
                State::Verify {
                    segment,
                    expected_first,
                    mut headers,
                    reading,
                },
                result,
            ) => {
                let header = match result {
                    Ok(response) => Some(SegmentHeader::decode_checked(
                        &response.body,
                        self.log_id(),
                        reading,
                    )?),
                    Err(IoError::NotFound) => None,
                    Err(error) => return Err(unexpected(error)),
                };
                headers.insert(reading, header);
                self.verify(segment, expected_first, headers)?;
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
            Purpose::Recheck { position, .. }
                if position.segment <= manifest.segment_floor
                    || self.position < manifest.compacted_before =>
            {
                Ok(self.seek(manifest))
            }
            Purpose::Recheck {
                discontinuous: true,
                position,
            } => Err(Error::Corrupt(format!(
                "segment {} does not continue the segment before it",
                position.segment
            ))),
            Purpose::Recheck { position, .. } => Ok(State::Read(position)),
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

    fn deliver(&mut self, position: Position, body: Bytes) -> Result<(), Error> {
        let segment = Segment::decode(body)?;
        segment
            .header
            .check_identity(self.log_id(), position.segment)?;
        self.poll_delay = self.config.min_poll_delay;
        match position.run {
            Some(run) => self.classify(segment, position.expected_first, run),
            // Whether a fence or a segment that depends on no slot counts does not depend on
            // the run before it, and no later segment that counts depends on that run either.
            None if segment.header.depends_on == 0 => {
                self.classify(segment, position.expected_first, Run::Cut)
            }
            None => self.verify(segment, position.expected_first, Headers::default()),
        }
    }

    /// Reads the slots that `segment` depends on until it is known whether it counts. If one is
    /// empty, the reader waits there instead.
    fn verify(
        &mut self,
        segment: Segment,
        expected_first: Option<u64>,
        headers: Headers,
    ) -> Result<(), Error> {
        match headers.run_before(&segment.header, self.segment_floor()) {
            Ok(run) => self.classify(segment, expected_first, run),
            Err(Gap::Unread(reading)) => {
                self.state = State::Verify {
                    segment,
                    expected_first,
                    headers,
                    reading,
                };
                Ok(())
            }
            Err(Gap::Missing(empty)) => {
                self.state = State::Read(Position {
                    segment: empty,
                    expected_first,
                    run: None,
                });
                Ok(())
            }
        }
    }

    fn classify(
        &mut self,
        segment: Segment,
        expected_first: Option<u64>,
        run: Run,
    ) -> Result<(), Error> {
        let Segment { header, records } = segment;
        let next = Position {
            segment: header.segment.next(),
            expected_first,
            run: Some(run.after(Some(&header))),
        };
        // A fence's offset may come from an outdated view of the log, and a segment that does
        // not count holds records that a later segment holds again, if any.
        if !run.counts(&header) {
            self.state = State::Read(next);
            return Ok(());
        }
        let leaves_gap = header.first_offset > self.position;
        if leaves_gap || expected_first.is_some_and(|expected| expected != header.first_offset) {
            self.state = State::ReadManifest(Purpose::Recheck {
                position: Position {
                    segment: header.segment,
                    expected_first,
                    run: Some(run),
                },
                discontinuous: true,
            });
            return Ok(());
        }
        self.take(header.first_offset, records);
        self.state = State::Read(Position {
            expected_first: Some(header.end_offset()),
            ..next
        });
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

    fn segment_floor(&self) -> SegmentId {
        self.read_manifest().segment_floor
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
