use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::time::Duration;

use bytes::Bytes;
use fencelog_core::format::{Chunk, MAX_SEGMENT_LEN, Segment};
use fencelog_core::{
    ChunkId, Claim, CompactionConfig, Error, IoError, IoId, IoResult, LogId, Manifest, Op, Reader,
    ReaderConfig, Record, Request, RetryPolicy, SegmentHeader, SegmentId, Sweep, WriterConfig,
    WriterId,
};

use crate::Report;
use crate::actor::{Actor, Observation};
use crate::check::{FinalLog, check_final_log, counting_segments};
use crate::rng::Rng;
use crate::store::SimStore;

const MAX_LIVE_WRITERS: usize = 3;
const MAX_LIVE_READERS: usize = 3;
const MAX_LIVE_SWEEPS: usize = 2;
const SETTLE: Duration = Duration::from_secs(30);
const FINISH_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

/// Knobs drawn from the seed, so that different seeds stress different regions.
struct Params {
    writer: WriterConfig,
    /// Each writer session takes one of these, so that sessions can build different chunks.
    compactions: Vec<Option<CompactionConfig>>,
    /// Each writer session takes one of these, so that a claim fences the window of a writer
    /// with a different depth.
    pipeline_depths: Vec<u32>,
    reader: ReaderConfig,
    fault_rate: f64,
    slow_rate: f64,
    chaos_for: Duration,
    tick: Duration,
    append_chance: f64,
    max_appends_per_tick: u64,
    max_padding: u64,
    trim_chance: f64,
    spawn_writer_chance: f64,
    spawn_reader_chance: f64,
    sweep_chance: f64,
    crash_chance: f64,
    pause_chance: f64,
    max_pause: Duration,
    hang_rate: f64,
    request_timeout: Duration,
    /// A request applied after its actor gave up lands within this long, which ends before the
    /// final writer starts.
    max_late_apply: Duration,
    outage_chance: f64,
    max_outage: Duration,
}

impl Params {
    fn random(rng: &mut Rng) -> Params {
        let retry = RetryPolicy {
            initial_backoff: rng.millis(1, 50),
            max_backoff: rng.millis(50, 500),
            max_attempts: rng.between(2, 8) as u32,
        };
        Params {
            writer: WriterConfig {
                max_batch_bytes: rng.between(16, 4096) as usize,
                linger: rng.millis(0, 20),
                pipeline_depth: 1,
                deletion_grace: rng.millis(0, 2000),
                max_fence_attempts: rng.between(1, 10) as u32,
                compaction: None,
                retry: retry.clone(),
            },
            compactions: (0..rng.between(1, 3))
                .map(|_| {
                    rng.chance(0.8).then(|| CompactionConfig {
                        chunk_segments: rng.between(1, 8),
                        max_chunk_bytes: rng.between(16, 4096) as usize,
                    })
                })
                .collect(),
            pipeline_depths: (0..rng.between(1, 3))
                .map(|_| rng.pick(&[1, 1, 2, 3, 4, 8]))
                .collect(),
            reader: ReaderConfig {
                min_poll_delay: rng.millis(1, 10),
                max_poll_delay: rng.millis(10, 300),
                manifest_refresh: rng.millis(20, 3000),
                retry,
            },
            fault_rate: rng.pick(&[0.0, 0.01, 0.05, 0.15, 0.3]),
            slow_rate: rng.pick(&[0.0, 0.01, 0.05]),
            chaos_for: rng.millis(5_000, 30_000),
            tick: rng.millis(1, 20),
            append_chance: rng.pick(&[0.1, 0.5, 0.9]),
            max_appends_per_tick: rng.between(1, 20),
            max_padding: rng.pick(&[0, 16, 512]),
            trim_chance: rng.pick(&[0.0, 0.005, 0.05]),
            spawn_writer_chance: rng.pick(&[0.001, 0.005, 0.02]),
            spawn_reader_chance: rng.pick(&[0.002, 0.01]),
            sweep_chance: rng.pick(&[0.0, 0.002, 0.01]),
            crash_chance: rng.pick(&[0.0, 0.001, 0.005]),
            pause_chance: rng.pick(&[0.0, 0.002, 0.01]),
            max_pause: rng.millis(10, 5000),
            hang_rate: rng.pick(&[0.0, 0.01, 0.05]),
            request_timeout: rng.millis(50, 3000),
            max_late_apply: rng.millis(100, SETTLE.as_millis() as u64 - 1000),
            outage_chance: rng.pick(&[0.0, 0.0005, 0.002]),
            max_outage: rng.millis(100, 10_000),
        }
    }
}

enum Event {
    /// The store applies a request.
    Apply {
        actor: usize,
        id: IoId,
        op: Op,
    },
    /// The store applies a request that its actor already gave up on.
    ApplyAbandoned {
        op: Op,
    },
    /// The result of a request reaches its actor.
    Deliver {
        actor: usize,
        id: IoId,
        result: IoResult,
    },
    Timer {
        actor: usize,
        at: Duration,
    },
    Workload,
    EndChaos,
    StartFinalWriter,
    StartFinalReader,
    StartFinalSweep,
    Finish,
}

struct Scheduled {
    at: Duration,
    seq: u64,
    event: Event,
}

impl Ord for Scheduled {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.at, self.seq).cmp(&(other.at, other.seq))
    }
}

impl PartialOrd for Scheduled {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Scheduled {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Scheduled {}

/// What clients were told and what the store accepted, checked against the final log.
#[derive(Default)]
pub(crate) struct History {
    pub(crate) acked: BTreeMap<u64, Bytes>,
    pub(crate) observed: BTreeMap<u64, Bytes>,
    /// Every record that any chunk ever held, by offset.
    pub(crate) compacted: BTreeMap<u64, Bytes>,
    /// First body created in each slot.
    pub(crate) created: BTreeMap<SegmentId, Bytes>,
}

pub(crate) struct World {
    rng: Rng,
    params: Params,
    now: Duration,
    seq: u64,
    queue: BinaryHeap<Reverse<Scheduled>>,
    store: SimStore,
    actors: Vec<Actor>,
    chaos: bool,
    /// Every request fails until then.
    outage_until: Duration,
    history: History,
    final_writer: Option<usize>,
    final_reader: Option<usize>,
    final_sweep: Option<usize>,
    final_swept: bool,
    final_acked: bool,
    final_records: Vec<Record>,
    report: Report,
    finished: bool,
}

impl World {
    pub(crate) fn new(seed: u64) -> World {
        let mut rng = Rng::new(seed);
        let params = Params::random(&mut rng);
        World {
            rng,
            params,
            now: Duration::ZERO,
            seq: 0,
            queue: BinaryHeap::new(),
            store: SimStore::default(),
            actors: Vec::new(),
            chaos: true,
            outage_until: Duration::ZERO,
            history: History::default(),
            final_writer: None,
            final_reader: None,
            final_sweep: None,
            final_swept: false,
            final_acked: false,
            final_records: Vec::new(),
            report: Report {
                seed,
                ..Report::default()
            },
            finished: false,
        }
    }

    pub(crate) fn run(mut self) -> Result<Report, String> {
        let chaos_end = self.params.chaos_for;
        self.schedule(Duration::ZERO, Event::Workload);
        self.schedule(chaos_end, Event::EndChaos);
        self.schedule(chaos_end + SETTLE, Event::StartFinalWriter);
        self.schedule(chaos_end + SETTLE * 2, Event::StartFinalReader);
        self.schedule(chaos_end + SETTLE * 3, Event::StartFinalSweep);
        self.schedule(chaos_end + SETTLE * 4, Event::Finish);
        while !self.finished {
            let Some(Reverse(next)) = self.queue.pop() else {
                break;
            };
            self.now = next.at;
            self.handle(next.event)?;
        }
        self.verify_end()
    }

    fn handle(&mut self, event: Event) -> Result<(), String> {
        match event {
            Event::Apply { actor, id, op } => return self.apply(actor, id, op),
            Event::ApplyAbandoned { op } => {
                let result = self.store.apply(&op);
                return self.record_applied(&op, &result);
            }
            Event::Deliver { actor, id, result } => {
                if let Some(until) = self.paused_until(actor) {
                    self.schedule(until, Event::Deliver { actor, id, result });
                    return Ok(());
                }
                self.actors[actor].handle_io(id, result, self.now);
                return self.pump(actor);
            }
            Event::Timer { actor, at } => {
                if self.actors[actor].timer_at != Some(at) {
                    return Ok(());
                }
                if let Some(until) = self.paused_until(actor) {
                    self.schedule(until, Event::Timer { actor, at });
                    return Ok(());
                }
                self.actors[actor].timer_at = None;
                self.actors[actor].handle_timeout(self.now);
                return self.pump(actor);
            }
            Event::Workload => return self.workload(),
            Event::EndChaos => {
                self.chaos = false;
                for actor in &mut self.actors {
                    actor.crash();
                }
            }
            Event::StartFinalWriter => {
                let index = self.spawn_writer();
                self.final_writer = Some(index);
                return self.pump(index);
            }
            Event::StartFinalReader => {
                let start = self.store_manifest().map_or(0, |m| m.trim_before);
                let index = self.spawn_reader(start);
                self.final_reader = Some(index);
                return self.pump(index);
            }
            Event::StartFinalSweep => {
                let index = self.spawn_sweep();
                self.final_sweep = Some(index);
                return self.pump(index);
            }
            Event::Finish => {
                let waiting = self.final_reader_is_behind() || !self.final_swept;
                if waiting && self.now < self.params.chaos_for + FINISH_LIMIT {
                    self.schedule(self.now + SETTLE, Event::Finish);
                } else {
                    self.finished = true;
                }
            }
        }
        Ok(())
    }

    fn apply(&mut self, actor: usize, id: IoId, op: Op) -> Result<(), String> {
        let is_put = matches!(
            op,
            Op::PutManifest { .. } | Op::PutSegment { .. } | Op::PutChunk { .. }
        );
        let is_create = matches!(
            op,
            Op::PutManifest { expected: None, .. } | Op::PutSegment { .. } | Op::PutChunk { .. }
        );
        let fault =
            self.chaos && (self.now < self.outage_until || self.rng.chance(self.params.fault_rate));
        let result = match (fault, self.rng.below(4)) {
            (true, 0) => Err(unavailable("request lost")),
            (true, 1) => {
                let result = self.store.apply(&op);
                self.record_applied(&op, &result)?;
                Err(unavailable("response lost"))
            }
            // S3 answers 409 ConditionalRequestConflict while a conflicting request is in flight,
            // and object_store reports it like a taken key.
            (true, 2) if is_create => Err(IoError::Conflict),
            (true, _) if is_put => {
                let result = self.store.apply(&op);
                self.record_applied(&op, &result)?;
                // A client library that retries a conditional put after a lost response sees
                // its own write as a conflict.
                result.and(Err(IoError::Conflict))
            }
            _ => {
                let result = self.store.apply(&op);
                self.record_applied(&op, &result)?;
                result
            }
        };
        let at = self.now + self.latency();
        self.schedule(at, Event::Deliver { actor, id, result });
        Ok(())
    }

    /// A deleted slot may be created again, but only by a fence or with its original bytes. Only a
    /// segment with a single record may exceed `max_batch_bytes`.
    fn record_applied(&mut self, op: &Op, result: &IoResult) -> Result<(), String> {
        match (op, result) {
            (Op::PutSegment { segment, body }, Ok(_)) => {
                self.report.segments_written += 1;
                let original = self
                    .history
                    .created
                    .entry(*segment)
                    .or_insert_with(|| body.clone());
                let header = SegmentHeader::decode(body).map_err(|e| e.to_string())?;
                if original != body && !header.is_fence() {
                    return Err(format!(
                        "deleted segment {segment} was recreated with other data"
                    ));
                }
                if header.record_count > 1 && body.len() > self.params.writer.max_batch_bytes {
                    return Err(format!(
                        "segment {segment} has {} bytes, over max_batch_bytes",
                        body.len()
                    ));
                }
            }
            (Op::DeleteSegment { .. }, Ok(_)) => self.report.segments_deleted += 1,
            (Op::PutChunk { chunk, body }, Ok(_)) => {
                self.report.chunks_written += 1;
                self.check_created_chunk(*chunk, body)?;
            }
            (Op::DeleteChunk { .. }, Ok(_)) => self.report.chunks_deleted += 1,
            (Op::PutManifest { .. } | Op::PutSegment { .. }, Err(IoError::Conflict)) => {
                self.report.conflicts += 1;
            }
            (Op::PutChunk { .. }, Err(IoError::Conflict)) => self.report.chunk_conflicts += 1,
            _ => {}
        }
        Ok(())
    }

    /// A chunk is never created among the live chunks, holds only records that agree with what
    /// clients saw, and stays within the configured bounds unless it holds a single segment.
    fn check_created_chunk(&mut self, slot: ChunkId, body: &Bytes) -> Result<(), String> {
        let manifest = self
            .store_manifest()
            .ok_or("a chunk was written before the log")?;
        if manifest.chunk_floor <= slot && slot < manifest.next_chunk {
            return Err(format!("chunk {slot} was created among the live chunks"));
        }
        let chunk = Chunk::decode(body.clone()).map_err(|e| e.to_string())?;
        let header = &chunk.header;
        for (offset, payload) in (header.first_offset..).zip(&chunk.records) {
            agree(&self.history.acked, offset, payload, "compacted")?;
            agree(&self.history.observed, offset, payload, "compacted")?;
            agree(&self.history.compacted, offset, payload, "compacted")?;
            self.history.compacted.insert(offset, payload.clone());
        }
        let compactions = self.params.compactions.iter().flatten();
        let chunk_segments = compactions.clone().map(|c| c.chunk_segments).max();
        let max_chunk_bytes = compactions.map(|c| c.max_chunk_bytes).max();
        let (Some(chunk_segments), Some(max_chunk_bytes)) = (chunk_segments, max_chunk_bytes)
        else {
            return Err("a chunk was written without compaction".into());
        };
        let replaced = counting_segments(&self.history.created, header)?;
        if replaced > chunk_segments {
            return Err(format!(
                "chunk {slot} replaces {replaced} counting segments"
            ));
        }
        if body.len() > max_chunk_bytes.min(MAX_SEGMENT_LEN) && !self.holds_one_segment(&chunk) {
            return Err(format!("chunk {slot} has {} bytes", body.len()));
        }
        Ok(())
    }

    fn holds_one_segment(&self, chunk: &Chunk) -> bool {
        let header = &chunk.header;
        self.history
            .created
            .range(header.first_segment..header.end_segment)
            .filter_map(|(_, body)| Segment::decode(body.clone()).ok())
            .any(|segment| segment.records == chunk.records)
    }

    fn paused_until(&self, actor: usize) -> Option<Duration> {
        let actor = &self.actors[actor];
        actor.is_paused(self.now).then_some(actor.paused_until)
    }

    fn workload(&mut self) -> Result<(), String> {
        if !self.chaos {
            return Ok(());
        }
        for index in 0..self.actors.len() {
            if self.actors[index].is_paused(self.now) || self.actors[index].writer().is_none() {
                continue;
            }
            if self.rng.chance(self.params.append_chance) {
                for _ in 0..self.rng.between(1, self.params.max_appends_per_tick) {
                    let padding = self.rng.below(self.params.max_padding + 1) as usize;
                    self.actors[index].append(padding, self.now);
                }
            }
            if self.rng.chance(self.params.trim_chance) {
                let now = self.now;
                let back = self.rng.below(50);
                let writer = self.actors[index].writer().expect("checked above");
                let target = writer.durable_offset().saturating_sub(back);
                let _ = writer.trim_before(target, now);
            }
            self.pump(index)?;
        }
        if self.live_count(Actor::is_writer) < MAX_LIVE_WRITERS
            && self.rng.chance(self.params.spawn_writer_chance)
            || self.actors.is_empty()
        {
            let index = self.spawn_writer();
            self.pump(index)?;
        }
        if self.live_count(Actor::is_reader) < MAX_LIVE_READERS
            && self.rng.chance(self.params.spawn_reader_chance)
        {
            let start = self.random_read_start();
            let index = self.spawn_reader(start);
            self.pump(index)?;
        }
        if self.live_count(Actor::is_sweeping) < MAX_LIVE_SWEEPS
            && self.rng.chance(self.params.sweep_chance)
        {
            let index = self.spawn_sweep();
            self.pump(index)?;
        }
        if self.rng.chance(self.params.crash_chance)
            && let Some(index) = self.random_live_actor()
        {
            self.actors[index].crash();
        }
        if self.rng.chance(self.params.pause_chance)
            && let Some(index) = self.random_live_actor()
        {
            let pause = self.rng.millis(1, self.params.max_pause.as_millis() as u64);
            self.actors[index].paused_until = self.now + pause;
            self.report.pauses += 1;
        }
        if self.rng.chance(self.params.outage_chance) {
            let outage = self
                .rng
                .millis(1, self.params.max_outage.as_millis() as u64);
            self.outage_until = self.outage_until.max(self.now + outage);
            self.report.outages += 1;
        }
        let next = self.now + self.params.tick;
        self.schedule(next, Event::Workload);
        Ok(())
    }

    fn spawn_writer(&mut self) -> usize {
        let compactions = &self.params.compactions;
        let compaction = compactions[self.rng.below(compactions.len() as u64) as usize].clone();
        let pipeline_depth = self.rng.pick(&self.params.pipeline_depths);
        let config = WriterConfig {
            compaction,
            pipeline_depth,
            ..self.params.writer.clone()
        };
        let writer_id = WriterId(self.rng.next_u128());
        let claim = Claim::new(writer_id, LogId(self.rng.next_u128()), config);
        let name = format!("w{}", self.actors.len());
        self.actors.push(Actor::claiming(name, writer_id, claim));
        self.actors.len() - 1
    }

    fn spawn_reader(&mut self, start: u64) -> usize {
        let reader = Reader::new(start, self.params.reader.clone());
        let name = format!("r{}", self.actors.len());
        self.actors.push(Actor::reading(name, reader, start));
        self.actors.len() - 1
    }

    fn spawn_sweep(&mut self) -> usize {
        let sweep = Sweep::new(self.params.writer.retry.clone());
        let name = format!("s{}", self.actors.len());
        self.actors.push(Actor::sweeping(name, sweep));
        self.actors.len() - 1
    }

    fn random_read_start(&mut self) -> u64 {
        let trim_before = self.store_manifest().map_or(0, |m| m.trim_before);
        let end = self.history.acked.keys().next_back().map_or(0, |o| o + 1);
        match self.rng.below(4) {
            0 => 0,
            1 => end,
            _ => self.rng.between(trim_before.min(end), end),
        }
    }

    fn random_live_actor(&mut self) -> Option<usize> {
        let live: Vec<usize> = (0..self.actors.len())
            .filter(|&i| self.actors[i].is_live())
            .collect();
        (!live.is_empty()).then(|| live[self.rng.below(live.len() as u64) as usize])
    }

    fn live_count(&self, predicate: impl Fn(&Actor) -> bool) -> usize {
        self.actors.iter().filter(|a| predicate(a)).count()
    }

    /// Sends the actor's requests to the store, records what it reported, and re-arms its timer.
    fn pump(&mut self, index: usize) -> Result<(), String> {
        let mut requests = Vec::new();
        let mut observations = Vec::new();
        self.actors[index].drain(&mut requests, &mut observations);
        for request in requests {
            if self.chaos && self.rng.chance(self.params.hang_rate) {
                self.hang(index, request);
                continue;
            }
            let at = self.now + self.latency();
            let event = Event::Apply {
                actor: index,
                id: request.id,
                op: request.op,
            };
            self.schedule(at, event);
        }
        for observation in observations {
            self.observe(index, observation)?;
        }
        let actor = &mut self.actors[index];
        if let Some(deadline) = actor.poll_timeout()
            && actor.timer_at != Some(deadline)
        {
            actor.timer_at = Some(deadline);
            let at = deadline.max(self.now);
            self.schedule(
                at,
                Event::Timer {
                    actor: index,
                    at: deadline,
                },
            );
        }
        Ok(())
    }

    /// The driver times the request out, and the store applies it at some point or never.
    fn hang(&mut self, actor: usize, request: Request) {
        self.report.timeouts += 1;
        let timed_out = self.now + self.params.request_timeout;
        let result = Err(unavailable("request timed out"));
        self.schedule(
            timed_out,
            Event::Deliver {
                actor,
                id: request.id,
                result,
            },
        );
        if self.rng.chance(0.5) {
            let limit = self.params.max_late_apply.as_millis() as u64;
            let at = self.now + self.rng.millis(0, limit);
            self.schedule(at, Event::ApplyAbandoned { op: request.op });
        }
    }

    fn observe(&mut self, index: usize, observation: Observation) -> Result<(), String> {
        let name = self.actors[index].name.clone();
        match observation {
            Observation::Claimed => {
                self.report.claims += 1;
                if self.final_writer == Some(index) {
                    self.actors[index].append(0, self.now);
                    self.pump(index)?;
                }
            }
            Observation::Acked { offset, payload } => {
                self.report.acked += 1;
                if self.final_writer == Some(index) {
                    self.final_acked = true;
                }
                if let Some(earlier) = self.history.acked.insert(offset, payload.clone())
                    && earlier != payload
                {
                    return Err(format!(
                        "offset {offset} acknowledged as {earlier:?} and as {payload:?}"
                    ));
                }
                agree(&self.history.observed, offset, &payload, "acknowledged")?;
                agree(&self.history.compacted, offset, &payload, "acknowledged")?;
            }
            Observation::Delivered(record) => {
                let actor = &mut self.actors[index];
                if record.offset != actor.expected_offset {
                    return Err(format!(
                        "{} delivered offset {} but expected {}",
                        actor.name, record.offset, actor.expected_offset
                    ));
                }
                actor.expected_offset += 1;
                self.report.delivered += 1;
                agree(
                    &self.history.acked,
                    record.offset,
                    &record.data,
                    "delivered",
                )?;
                agree(
                    &self.history.compacted,
                    record.offset,
                    &record.data,
                    "delivered",
                )?;
                self.history
                    .observed
                    .insert(record.offset, record.data.clone());
                if self.final_reader == Some(index) {
                    self.final_records.push(record);
                }
            }
            Observation::TrimFailed => self.report.trims_failed += 1,
            Observation::WriterStopped { error, epoch } => {
                let newest = self.store_manifest().map_or(0, |m| m.epoch);
                if error == Error::Fenced && newest <= epoch {
                    return Err(format!(
                        "{name} was fenced but holds the newest epoch {epoch}"
                    ));
                }
                self.writer_failed(&name, error)?;
            }
            Observation::ClaimFailed(error) => {
                let claimant = self.actors[index].writer_id;
                let newest = self.store_manifest().map(|m| m.writer_id);
                if error == Error::Fenced && newest == claimant {
                    return Err(format!(
                        "{name} failed its claim as fenced but holds the newest claim"
                    ));
                }
                self.writer_failed(&name, error)?;
            }
            Observation::ReaderStopped(error) => {
                if !matches!(error, Error::Trimmed { .. } | Error::Unavailable(_)) {
                    return Err(format!("{name} stopped with {error}"));
                }
            }
            Observation::SweepEnded(Ok(swept)) => {
                self.report.sweeps += 1;
                self.report.orphans_swept += swept.segments + swept.chunks;
                if self.final_sweep == Some(index) {
                    self.final_swept = true;
                }
            }
            Observation::SweepEnded(Err(error)) => {
                if !matches!(error, Error::Unavailable(_)) || self.final_sweep == Some(index) {
                    return Err(format!("{name} stopped with {error}"));
                }
            }
        }
        Ok(())
    }

    fn writer_failed(&mut self, name: &str, error: Error) -> Result<(), String> {
        match error {
            Error::Fenced => self.report.fenced += 1,
            Error::Contended => self.report.contended += 1,
            Error::Corrupt(_) | Error::InvalidArgument(_) => {
                return Err(format!("{name} stopped with {error}"));
            }
            Error::Trimmed { .. } | Error::Unavailable(_) => {}
        }
        Ok(())
    }

    fn verify_end(self) -> Result<Report, String> {
        if !self.final_acked {
            return Err("the final writer could not append after faults stopped".into());
        }
        if !self.final_swept {
            return Err("the final sweep did not finish".into());
        }
        let FinalLog {
            trim_before,
            records,
            stale_segments,
        } = check_final_log(&self.store, &self.history)?;
        let read: Vec<(u64, &Bytes)> = self
            .final_records
            .iter()
            .map(|r| (r.offset, &r.data))
            .collect();
        let expected: Vec<(u64, &Bytes)> = records.iter().map(|(o, d)| (*o, d)).collect();
        if read != expected {
            return Err(format!(
                "the final reader delivered {} records but the log holds {}",
                read.len(),
                expected.len()
            ));
        }
        Ok(Report {
            trim_before,
            stale_segments,
            log_end: trim_before + records.len() as u64,
            ..self.report
        })
    }

    fn final_reader_is_behind(&self) -> bool {
        let Some(reader) = self.final_reader.map(|index| &self.actors[index]) else {
            return true;
        };
        let end = self
            .history
            .acked
            .keys()
            .next_back()
            .map_or(0, |offset| offset + 1);
        reader.is_live() && reader.expected_offset < end
    }

    fn store_manifest(&self) -> Option<Manifest> {
        self.store
            .manifest()
            .map(|body| Manifest::decode(body).expect("the store holds a valid manifest"))
    }

    fn latency(&mut self) -> Duration {
        if self.rng.chance(self.params.slow_rate) {
            self.rng.millis(100, 2000)
        } else {
            self.rng.millis(1, 20)
        }
    }

    fn schedule(&mut self, at: Duration, event: Event) {
        self.seq += 1;
        self.queue.push(Reverse(Scheduled {
            at,
            seq: self.seq,
            event,
        }));
    }
}

fn agree(
    history: &BTreeMap<u64, Bytes>,
    offset: u64,
    payload: &Bytes,
    what: &str,
) -> Result<(), String> {
    match history.get(&offset) {
        Some(other) if other != payload => Err(format!(
            "offset {offset} {what} as {payload:?} but seen elsewhere as {other:?}"
        )),
        _ => Ok(()),
    }
}

fn unavailable(reason: &str) -> IoError {
    IoError::Unavailable(format!("injected fault: {reason}"))
}
