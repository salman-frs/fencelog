//! Interleavings that random runs rarely produce, replayed step by step.

use std::time::Duration;

use bytes::Bytes;
use fencelog_core::format::{RECORD_PREFIX_LEN, SEGMENT_HEADER_LEN, Segment};
use fencelog_core::{
    ChunkId, Claim, CompactionConfig, Error, IoError, IoId, IoResult, LogId, Manifest, Op, Reader,
    ReaderConfig, Record, Request, RetryPolicy, SegmentHeader, SegmentId, Sweep, Swept, Writer,
    WriterConfig, WriterEvent, WriterId,
};
use fencelog_sim::SimStore;

const NOW: Duration = Duration::from_secs(1);

trait Machine {
    fn poll_request(&mut self) -> Option<Request>;
    fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration);
}

impl Machine for Claim {
    fn poll_request(&mut self) -> Option<Request> {
        Claim::poll_request(self)
    }
    fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        Claim::handle_io(self, id, result, now);
    }
}

impl Machine for Writer {
    fn poll_request(&mut self) -> Option<Request> {
        Writer::poll_request(self)
    }
    fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        Writer::handle_io(self, id, result, now);
    }
}

impl Machine for Reader {
    fn poll_request(&mut self) -> Option<Request> {
        Reader::poll_request(self)
    }
    fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        Reader::handle_io(self, id, result, now);
    }
}

impl Machine for Sweep {
    fn poll_request(&mut self) -> Option<Request> {
        Sweep::poll_request(self)
    }
    fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        Sweep::handle_io(self, id, result, now);
    }
}

fn execute(machine: &mut impl Machine, store: &mut SimStore, request: Request) {
    let result = store.apply(&request.op);
    machine.handle_io(request.id, result, NOW);
}

/// Executes requests one at a time until the machine sends no more.
fn settle(machine: &mut impl Machine, store: &mut SimStore) {
    while let Some(request) = machine.poll_request() {
        execute(machine, store, request);
    }
}

fn config() -> WriterConfig {
    WriterConfig {
        linger: Duration::ZERO,
        deletion_grace: Duration::ZERO,
        ..WriterConfig::default()
    }
}

/// Compacts every `chunk_segments` segments.
fn compacting(chunk_segments: u64) -> WriterConfig {
    WriterConfig {
        compaction: Some(CompactionConfig {
            chunk_segments,
            ..CompactionConfig::default()
        }),
        ..config()
    }
}

/// Claims the log, creating it with `LogId(id)` if needed.
fn claim(store: &mut SimStore, id: u128) -> Writer {
    claim_with(store, id, config())
}

fn claim_with(store: &mut SimStore, id: u128, config: WriterConfig) -> Writer {
    let mut claim = Claim::new(WriterId(id), LogId(id), config);
    settle(&mut claim, store);
    claim
        .poll_outcome()
        .expect("claim finished")
        .expect("claim succeeded")
}

fn append(writer: &mut Writer, store: &mut SimStore, data: &'static str) {
    writer
        .append(Bytes::from_static(data.as_bytes()), NOW)
        .unwrap();
    settle(writer, store);
}

fn trim(writer: &mut Writer, store: &mut SimStore, offset: u64) {
    writer.trim_before(offset, NOW).unwrap();
    settle(writer, store);
}

fn trim_everything(writer: &mut Writer, store: &mut SimStore) {
    let end = writer.durable_offset();
    writer.trim_before(end, NOW).unwrap();
    settle(writer, store);
}

fn events(writer: &mut Writer) -> Vec<WriterEvent> {
    std::iter::from_fn(|| writer.poll_event()).collect()
}

/// Starts a claim and stops it right after its manifest write, before it probes the tail.
fn claim_paused_after_manifest_write(store: &mut SimStore, id: u128) -> (Claim, Request) {
    claim_paused_at(store, id, config(), |op| {
        matches!(op, Op::GetSegmentHeader { .. })
    })
}

/// Starts a claim and runs it until it sends a request that `pause` picks.
fn claim_paused_at(
    store: &mut SimStore,
    id: u128,
    config: WriterConfig,
    pause: impl Fn(&Op) -> bool,
) -> (Claim, Request) {
    let mut claim = Claim::new(WriterId(id), LogId(id), config);
    loop {
        let request = claim.poll_request().unwrap();
        if pause(&request.op) {
            return (claim, request);
        }
        execute(&mut claim, store, request);
    }
}

/// Runs the writer from `now`, answering each request with `respond` and following its timers
/// up to `until`. Returns the time it stopped at.
fn run(
    writer: &mut Writer,
    store: &mut SimStore,
    mut now: Duration,
    until: Duration,
    mut respond: impl FnMut(&mut SimStore, &Op) -> IoResult,
) -> Duration {
    loop {
        while let Some(request) = writer.poll_request() {
            let result = respond(store, &request.op);
            writer.handle_io(request.id, result, now);
        }
        match writer.poll_timeout() {
            Some(at) if at <= until => {
                now = now.max(at);
                writer.handle_timeout(now);
            }
            _ => return now,
        }
    }
}

fn store_answers(store: &mut SimStore, op: &Op) -> IoResult {
    store.apply(op)
}

fn refusing(refused: impl Fn(&Op) -> bool) -> impl Fn(&mut SimStore, &Op) -> IoResult {
    move |store, op| {
        if refused(op) {
            Err(IoError::Unavailable("refused".into()))
        } else {
            store.apply(op)
        }
    }
}

const OUTAGE: Duration = Duration::from_secs(60);

fn resume(mut claim: Claim, probe: Request, store: &mut SimStore) -> Result<Writer, Error> {
    execute(&mut claim, store, probe);
    settle(&mut claim, store);
    claim.poll_outcome().expect("claim finished")
}

fn exists(store: &mut SimStore, segment: u64) -> bool {
    let op = Op::GetSegmentHeader {
        segment: SegmentId(segment),
    };
    match store.apply(&op) {
        Ok(_) => true,
        Err(IoError::NotFound) => false,
        Err(error) => panic!("{error:?}"),
    }
}

#[test]
fn paused_writer_cannot_commit_into_a_collected_slot() {
    let mut store = SimStore::default();
    let mut old = claim(&mut store, 1);
    append(&mut old, &mut store, "a0");
    events(&mut old);

    let mut new = claim(&mut store, 2);
    append(&mut new, &mut store, "b1");
    trim_everything(&mut new, &mut store);

    assert!(
        !exists(&mut store, 2) && !exists(&mut store, 4),
        "data was collected"
    );
    assert!(exists(&mut store, 3), "the new writer's fence was kept");

    append(&mut old, &mut store, "a1");
    assert_eq!(events(&mut old), [WriterEvent::Stopped(Error::Fenced)]);
}

#[test]
fn stale_claim_is_fenced_after_segments_were_collected() {
    let mut store = SimStore::default();
    let mut first = claim(&mut store, 1);
    append(&mut first, &mut store, "a0");
    append(&mut first, &mut store, "a1");

    let (mut stale, paused_probe) = claim_paused_after_manifest_write(&mut store, 9);

    let mut newer = claim(&mut store, 2);
    append(&mut newer, &mut store, "b2");
    trim_everything(&mut newer, &mut store);
    assert!(!exists(&mut store, 2), "data was collected");

    execute(&mut stale, &mut store, paused_probe);
    settle(&mut stale, &mut store);
    assert!(matches!(stale.poll_outcome(), Some(Err(Error::Fenced))));
}

/// Two claims pause after their manifest writes while the writer trims the log to its end and
/// deletes segment 2. Each then fences the first slot it finds free: the first takes deleted
/// slot 2, and the second takes the trim segment 3 with an offset copied from the first.
fn log_with_a_stale_fence_at_the_trim_segment() -> (SimStore, Writer) {
    let mut store = SimStore::default();
    let (first_stale, first_probe) = claim_paused_after_manifest_write(&mut store, 8);
    let (second_stale, second_probe) = claim_paused_after_manifest_write(&mut store, 9);

    let mut writer = claim(&mut store, 1);
    append(&mut writer, &mut store, "r0");
    trim_everything(&mut writer, &mut store);
    assert!(!exists(&mut store, 2), "segment 2 was collected");

    let first = resume(first_stale, first_probe, &mut store);
    let second = resume(second_stale, second_probe, &mut store);
    assert_eq!(
        (first.err(), second.err()),
        (Some(Error::Fenced), Some(Error::Fenced))
    );
    assert!(
        exists(&mut store, 3),
        "a stale fence holds the trim segment"
    );
    events(&mut writer);
    (store, writer)
}

fn read_one(store: &mut SimStore, offset: u64) -> (u64, Bytes) {
    let mut reader = Reader::new(offset, ReaderConfig::default());
    settle(&mut reader, store);
    let record = reader.poll_record().expect("a record").expect("readable");
    (record.offset, record.data)
}

#[test]
fn writer_and_readers_step_over_a_stale_fence() {
    let (mut store, mut writer) = log_with_a_stale_fence_at_the_trim_segment();
    append(&mut writer, &mut store, "r1");
    assert_eq!(
        events(&mut writer),
        [WriterEvent::Durable { next_offset: 2 }]
    );
    assert_eq!(read_one(&mut store, 1), (1, Bytes::from("r1")));
}

#[test]
fn next_claim_ignores_the_offset_of_a_stale_fence() {
    let (mut store, mut writer) = log_with_a_stale_fence_at_the_trim_segment();
    let mut next = claim(&mut store, 2);
    assert_eq!(next.durable_offset(), 1);
    append(&mut next, &mut store, "r1");
    assert_eq!(read_one(&mut store, 1), (1, Bytes::from("r1")));

    append(&mut writer, &mut store, "late");
    assert_eq!(events(&mut writer), [WriterEvent::Stopped(Error::Fenced)]);
}

#[test]
fn reader_waiting_on_an_empty_log_reports_trim_instead_of_a_gap() {
    let mut store = SimStore::default();
    let (stale, probe) = claim_paused_after_manifest_write(&mut store, 9);
    let mut reader = Reader::new(0, ReaderConfig::default());
    settle(&mut reader, &mut store);
    assert!(reader.poll_record().is_none(), "the log is empty");

    let mut writer = claim(&mut store, 1);
    append(&mut writer, &mut store, "r0");
    trim_everything(&mut writer, &mut store);
    assert_eq!(resume(stale, probe, &mut store).err(), Some(Error::Fenced));
    assert!(exists(&mut store, 2), "a stale fence replaced segment 2");
    append(&mut writer, &mut store, "r1");

    reader.handle_timeout(NOW + Duration::from_secs(1));
    settle(&mut reader, &mut store);
    assert_eq!(
        reader.poll_record(),
        Some(Err(Error::Trimmed { trim_before: 1 }))
    );
}

#[test]
fn unbounded_durations_do_not_overflow() {
    let forever = Duration::MAX;
    let mut store = SimStore::default();
    let config = WriterConfig {
        max_batch_bytes: 1,
        linger: forever,
        deletion_grace: forever,
        ..config()
    };
    let mut claim = Claim::new(WriterId(1), LogId(1), config);
    settle(&mut claim, &mut store);
    let mut writer = claim.poll_outcome().unwrap().unwrap();
    append(&mut writer, &mut store, "r0");
    trim_everything(&mut writer, &mut store);
    assert_eq!(writer.poll_timeout(), Some(forever));

    let reader_config = ReaderConfig {
        min_poll_delay: forever,
        max_poll_delay: forever,
        manifest_refresh: forever,
        ..ReaderConfig::default()
    };
    let mut reader = Reader::new(1, reader_config);
    settle(&mut reader, &mut store);
    assert_eq!(reader.poll_timeout(), Some(forever));
    reader.handle_timeout(forever);
    settle(&mut reader, &mut store);
    assert_eq!(reader.poll_timeout(), Some(forever));
}

/// Reads until the reader delivers a record, so it stops at the segment after that record.
fn first_record(store: &mut SimStore, reader: &mut Reader) -> Record {
    loop {
        if let Some(record) = reader.poll_record() {
            return record.unwrap();
        }
        let request = reader.poll_request().unwrap();
        execute(reader, store, request);
    }
}

/// Writes a fence into `segment` the way a claim that paused before its fence write would.
fn put_stray_fence(store: &mut SimStore, segment: u64, first_offset: u64) {
    let stray_fence = Segment {
        header: SegmentHeader {
            log_id: LogId(1),
            segment: SegmentId(segment),
            epoch: 1,
            writer_id: WriterId(77),
            first_offset,
            record_count: 0,
            depends_on: 0,
        },
        records: Vec::new(),
    };
    let op = Op::PutSegment {
        segment: SegmentId(segment),
        body: stray_fence.encode(),
    };
    store.apply(&op).unwrap();
}

#[test]
fn reader_reports_trim_instead_of_skipping_past_a_stray_fence() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    for record in ["r0", "r1", "r2", "r3"] {
        append(&mut writer, &mut store, record);
    }

    let mut reader = Reader::new(0, ReaderConfig::default());
    assert_eq!(first_record(&mut store, &mut reader).offset, 0);

    trim(&mut writer, &mut store, 2);
    assert!(!exists(&mut store, 3), "segment 3 was collected");
    put_stray_fence(&mut store, 3, 2);

    settle(&mut reader, &mut store);
    assert_eq!(
        reader.poll_record(),
        Some(Err(Error::Trimmed { trim_before: 2 }))
    );
}

#[test]
fn reader_reads_chunks_past_a_stray_fence_in_a_compacted_segment() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(3));
    append(&mut writer, &mut store, "r0");

    let mut reader = Reader::new(0, ReaderConfig::default());
    assert_eq!(first_record(&mut store, &mut reader).offset, 0);

    append(&mut writer, &mut store, "r1");
    assert!(
        chunk_exists(&mut store, 1) && !exists(&mut store, 3),
        "segments 1 to 3 were compacted and collected"
    );
    put_stray_fence(&mut store, 3, 1);
    let mut next = claim(&mut store, 2);
    append(&mut next, &mut store, "r2");

    let (read, _) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&["r0", "r1", "r2"])[1..]);
}

#[test]
fn failed_trim_is_reported_and_commits_continue() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    append(&mut writer, &mut store, "r0");
    events(&mut writer);

    writer.trim_before(1, NOW).unwrap();
    writer.append(Bytes::from_static(b"r1"), NOW).unwrap();
    let is_commit = |op: &Op| matches!(op, Op::PutSegment { .. });
    let maintenance = refusing(|op| !is_commit(op));
    let now = run(&mut writer, &mut store, NOW, NOW + OUTAGE, maintenance);
    assert_eq!(
        events(&mut writer),
        [
            WriterEvent::Durable { next_offset: 2 },
            WriterEvent::TrimFailed(Error::Unavailable("refused".into())),
        ]
    );

    writer.trim_before(1, now).unwrap();
    run(&mut writer, &mut store, now, now, store_answers);
    assert_eq!(
        events(&mut writer),
        [WriterEvent::Trimmed { trim_before: 1 }]
    );
}

#[test]
fn deletion_is_retried_until_the_store_accepts_it() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    append(&mut writer, &mut store, "r0");
    append(&mut writer, &mut store, "r1");
    events(&mut writer);

    writer.trim_before(2, NOW).unwrap();
    let is_delete = |op: &Op| matches!(op, Op::DeleteSegment { .. });
    let now = run(
        &mut writer,
        &mut store,
        NOW,
        NOW + OUTAGE,
        refusing(is_delete),
    );
    assert_eq!(
        events(&mut writer),
        [WriterEvent::Trimmed { trim_before: 2 }]
    );
    assert!(exists(&mut store, 2), "deletes were refused");

    run(&mut writer, &mut store, now, Duration::MAX, store_answers);
    assert!(
        !exists(&mut store, 2) && !exists(&mut store, 3),
        "data was collected"
    );
    assert_eq!(writer.poll_timeout(), None, "nothing is left to collect");
}

#[test]
fn trim_after_a_lost_manifest_response_builds_on_the_landed_write() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    append(&mut writer, &mut store, "r0");
    append(&mut writer, &mut store, "r1");
    events(&mut writer);

    writer.trim_before(1, NOW).unwrap();
    let responses_lost = |store: &mut SimStore, op: &Op| match op {
        Op::PutManifest { .. } => {
            let _ = store.apply(op);
            Err(IoError::Unavailable("response lost".into()))
        }
        _ => store.apply(op),
    };
    let now = run(&mut writer, &mut store, NOW, NOW + OUTAGE, responses_lost);
    assert_eq!(
        events(&mut writer),
        [WriterEvent::TrimFailed(Error::Unavailable(
            "response lost".into()
        ))]
    );

    writer.trim_before(2, now).unwrap();
    run(&mut writer, &mut store, now, Duration::MAX, store_answers);
    assert_eq!(
        events(&mut writer),
        [
            WriterEvent::Trimmed { trim_before: 1 },
            WriterEvent::Trimmed { trim_before: 2 },
        ]
    );
}

#[test]
fn claim_gives_up_while_an_earlier_writer_keeps_committing() {
    let mut store = SimStore::default();
    let mut old = claim(&mut store, 1);
    let mut claim = Claim::new(WriterId(2), LogId(2), config());
    let outcome = (0..1_000).find_map(|_| {
        let request = claim.poll_request().expect("the claim is running");
        if matches!(request.op, Op::PutSegment { .. }) {
            append(&mut old, &mut store, "first into the slot");
        }
        execute(&mut claim, &mut store, request);
        claim.poll_outcome()
    });
    assert_eq!(
        outcome.expect("the claim gave up").err(),
        Some(Error::Contended)
    );
    assert!(
        events(&mut old)
            .iter()
            .all(|event| matches!(event, WriterEvent::Durable { .. })),
        "the earlier writer was not fenced"
    );
}

#[test]
fn claim_that_loses_its_fence_slot_to_a_newer_claim_is_fenced() {
    let mut store = SimStore::default();
    claim(&mut store, 1);
    let one_attempt = WriterConfig {
        max_fence_attempts: 1,
        ..config()
    };
    let is_fence_write = |op: &Op| matches!(op, Op::PutSegment { .. });
    let (mut stale, fence_write) = claim_paused_at(&mut store, 8, one_attempt, is_fence_write);

    claim(&mut store, 2);
    execute(&mut stale, &mut store, fence_write);
    settle(&mut stale, &mut store);
    assert_eq!(stale.poll_outcome().unwrap().err(), Some(Error::Fenced));
}

fn segment_write(writer: &mut Writer) -> (Request, Segment) {
    let request = writer.poll_request().expect("a request");
    let Op::PutSegment { body, .. } = &request.op else {
        panic!("expected a segment write, got {:?}", request.op);
    };
    let segment = Segment::decode(body.clone()).expect("valid segment");
    (request, segment)
}

#[test]
fn appends_right_after_a_commit_join_the_batch_that_waited_for_it() {
    let linger = Duration::from_millis(10);
    let mut store = SimStore::default();
    let mut claim = Claim::new(WriterId(1), LogId(1), WriterConfig { linger, ..config() });
    settle(&mut claim, &mut store);
    let mut writer = claim.poll_outcome().unwrap().unwrap();

    writer.append(Bytes::from("r0"), NOW).unwrap();
    writer.handle_timeout(NOW + linger);
    let (first, _) = segment_write(&mut writer);
    writer
        .append(Bytes::from("r1"), NOW + linger + Duration::from_millis(1))
        .unwrap();

    let committed_at = NOW + Duration::from_millis(40);
    writer.handle_io(first.id, store.apply(&first.op), committed_at);
    assert!(
        writer.poll_request().is_none(),
        "r1 lingers after the commit"
    );
    assert_eq!(writer.poll_timeout(), Some(committed_at + linger));

    writer
        .append(Bytes::from("r2"), committed_at + Duration::from_millis(1))
        .unwrap();
    writer.handle_timeout(committed_at + linger);
    let (_, second) = segment_write(&mut writer);
    assert_eq!(second.records, [Bytes::from("r1"), Bytes::from("r2")]);
}

#[test]
fn appends_behind_a_commit_are_split_at_max_batch_bytes() {
    let small = |name: &'static str| Bytes::from_static(name.as_bytes());
    let large = Bytes::from(vec![b'x'; 100]);
    let max_batch_bytes = SEGMENT_HEADER_LEN + 2 * (RECORD_PREFIX_LEN + "r1".len());
    let mut store = SimStore::default();
    let mut claim = Claim::new(
        WriterId(1),
        LogId(1),
        WriterConfig {
            max_batch_bytes,
            ..config()
        },
    );
    settle(&mut claim, &mut store);
    let mut writer = claim.poll_outcome().unwrap().unwrap();

    writer.append(small("r0"), NOW).unwrap();
    let (in_flight, _) = segment_write(&mut writer);
    for record in [
        small("r1"),
        small("r2"),
        small("r3"),
        large.clone(),
        small("r4"),
    ] {
        writer.append(record, NOW).unwrap();
    }
    writer.handle_io(in_flight.id, store.apply(&in_flight.op), NOW);

    let mut segments = Vec::new();
    while writer.durable_offset() < 6 {
        let (request, segment) = segment_write(&mut writer);
        writer.handle_io(request.id, store.apply(&request.op), NOW);
        segments.push(segment.records);
    }
    assert_eq!(
        segments,
        [
            vec![small("r1"), small("r2")],
            vec![small("r3")],
            vec![large],
            vec![small("r4")],
        ]
    );
}

fn manifest(store: &mut SimStore) -> Manifest {
    Manifest::decode(&store.apply(&Op::GetManifest).unwrap().body).unwrap()
}

fn chunk_exists(store: &mut SimStore, chunk: u64) -> bool {
    let op = Op::GetChunkHeader {
        chunk: ChunkId(chunk),
    };
    store.apply(&op).is_ok()
}

/// Reads from `offset` until the reader waits, and returns the records and the store requests.
fn read_all(store: &mut SimStore, reader: &mut Reader) -> (Vec<(u64, Bytes)>, Vec<Op>) {
    let mut records = Vec::new();
    let mut ops = Vec::new();
    loop {
        while let Some(record) = reader.poll_record() {
            let record = record.expect("readable");
            records.push((record.offset, record.data));
        }
        let Some(request) = reader.poll_request() else {
            return (records, ops);
        };
        ops.push(request.op.clone());
        execute(reader, store, request);
    }
}

fn records(names: &[&'static str]) -> Vec<(u64, Bytes)> {
    (0..)
        .zip(names.iter().map(|name| Bytes::from_static(name.as_bytes())))
        .collect()
}

#[test]
fn writer_adopts_the_chunk_that_a_crashed_writer_created() {
    let mut store = SimStore::default();
    let mut crashed = claim_with(&mut store, 1, compacting(2));
    crashed.append(Bytes::from_static(b"r0"), NOW).unwrap();
    loop {
        let request = crashed.poll_request().expect("the writer compacts");
        let is_chunk_write = matches!(request.op, Op::PutChunk { .. });
        execute(&mut crashed, &mut store, request);
        if is_chunk_write {
            break;
        }
    }
    assert!(
        chunk_exists(&mut store, 1),
        "chunk 1 replaces segments 1 and 2"
    );
    assert_eq!(
        manifest(&mut store).next_chunk,
        ChunkId(1),
        "it crashed first"
    );

    let mut writer = claim_with(&mut store, 2, compacting(4));
    append(&mut writer, &mut store, "r1");
    let manifest = manifest(&mut store);
    assert_eq!(
        (manifest.next_chunk, manifest.segment_floor),
        (ChunkId(2), SegmentId(3)),
        "the writer adopted the crashed writer's chunk instead of its own"
    );

    let mut reader = Reader::new(0, ReaderConfig::default());
    let (read, _) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&["r0", "r1"]));
}

#[test]
fn trim_past_the_chunks_leaves_a_late_chunk_write_unread() {
    let mut store = SimStore::default();
    let one_attempt = WriterConfig {
        retry: RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        },
        ..compacting(2)
    };
    let mut writer = claim_with(&mut store, 1, one_attempt);
    writer.append(Bytes::from_static(b"r0"), NOW).unwrap();
    let mut late_chunk_write = None;
    let chunk_writes_time_out = |store: &mut SimStore, op: &Op| match op {
        Op::PutChunk { .. } => {
            late_chunk_write.get_or_insert_with(|| op.clone());
            Err(IoError::Unavailable("timed out".into()))
        }
        _ => store.apply(op),
    };
    let now = run(&mut writer, &mut store, NOW, NOW, chunk_writes_time_out);

    writer.trim_before(1, now).unwrap();
    let now = run(&mut writer, &mut store, now, now + OUTAGE, store_answers);
    let manifest = manifest(&mut store);
    assert_eq!(
        (manifest.chunk_floor, manifest.next_chunk),
        (ChunkId(2), ChunkId(2)),
        "the new segment floor took a new chunk number"
    );
    assert!(!chunk_exists(&mut store, 1));
    store.apply(&late_chunk_write.unwrap()).unwrap();

    writer.append(Bytes::from_static(b"r1"), now).unwrap();
    writer.append(Bytes::from_static(b"r2"), now).unwrap();
    run(&mut writer, &mut store, now, now + OUTAGE, store_answers);
    assert!(
        events(&mut writer)
            .iter()
            .all(|event| !matches!(event, WriterEvent::Stopped(_))),
        "the late chunk did not stop the writer"
    );
    assert!(chunk_exists(&mut store, 2), "compaction continued");

    let mut reader = Reader::new(1, ReaderConfig::default());
    let (read, _) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&["r0", "r1", "r2"])[1..]);
}

#[test]
fn cold_reader_reads_each_chunk_once_and_then_the_newest_segments() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(4));
    let names = [
        "r0", "r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8", "r9", "r10", "r11",
    ];
    for name in names {
        append(&mut writer, &mut store, name);
    }
    let manifest = manifest(&mut store);
    assert_eq!(
        manifest.next_chunk,
        ChunkId(4),
        "three chunks of four segments"
    );
    assert!(!exists(&mut store, 2), "compacted segments were deleted");

    let mut reader = Reader::new(0, ReaderConfig::default());
    let (read, ops) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&names));
    let count = |kind: fn(&Op) -> bool| ops.iter().filter(|op| kind(op)).count();
    assert_eq!(count(|op| matches!(op, Op::GetChunk { .. })), 3);
    assert_eq!(
        count(|op| matches!(op, Op::GetSegment { .. })),
        2,
        "{ops:?}"
    );
}

#[test]
fn cold_reader_finds_an_offset_in_an_evenly_filled_log_with_few_header_reads() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(16));
    for _ in 0..1000 {
        append(&mut writer, &mut store, "r");
    }
    trim(&mut writer, &mut store, 100);
    let manifest = manifest(&mut store);
    assert_eq!(manifest.next_chunk, ChunkId(63), "chunks of 16 segments");
    assert!(
        manifest.compacted_before < 1000,
        "the newest records are in segments"
    );

    for offset in [100, 101, 555, manifest.compacted_before - 1, 999, 1000] {
        let mut reader = Reader::new(offset, ReaderConfig::default());
        let (read, ops) = read_all(&mut store, &mut reader);
        assert_eq!(
            read.first().map(|(first, _)| *first),
            (offset < 1000).then_some(offset)
        );
        let seek = ops
            .iter()
            .take_while(|op| !matches!(op, Op::GetChunk { .. } | Op::GetSegment { .. }));
        let header_reads = seek
            .filter(|op| matches!(op, Op::GetChunkHeader { .. } | Op::GetSegmentHeader { .. }))
            .count();
        assert!(
            header_reads <= 3,
            "{header_reads} header reads to seek {offset}"
        );
    }
}

#[test]
fn reader_that_falls_behind_compaction_continues_from_chunks() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(3));
    append(&mut writer, &mut store, "r0");
    let mut reader = Reader::new(0, ReaderConfig::default());
    let (read, _) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&["r0"]));

    append(&mut writer, &mut store, "r1");
    assert!(
        !exists(&mut store, 3),
        "r1 was compacted and its segment deleted"
    );
    append(&mut writer, &mut store, "r2");

    let mut read = Vec::new();
    let mut now = NOW;
    while read.len() < 2 {
        now += Duration::from_secs(1);
        reader.handle_timeout(now);
        read.extend(read_all(&mut store, &mut reader).0);
    }
    assert_eq!(read, records(&["r0", "r1", "r2"])[1..]);
}

#[test]
fn reader_seeks_again_when_a_trim_collects_the_chunk_it_probes() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(2));
    for name in ["r0", "r1", "r2"] {
        append(&mut writer, &mut store, name);
    }
    assert_eq!(manifest(&mut store).next_chunk, ChunkId(3));

    let mut reader = Reader::new(1, ReaderConfig::default());
    let manifest_read = reader.poll_request().unwrap();
    execute(&mut reader, &mut store, manifest_read);
    trim(&mut writer, &mut store, 1);
    assert!(!chunk_exists(&mut store, 1), "the trim collected chunk 1");

    let (read, _) = read_all(&mut store, &mut reader);
    assert_eq!(read, records(&["r0", "r1", "r2"])[1..]);
}

fn pipelined(pipeline_depth: u32) -> WriterConfig {
    WriterConfig {
        pipeline_depth,
        compaction: None,
        ..config()
    }
}

/// Appends each record as its own segment write and returns the writes, which stay in flight.
fn append_in_flight(writer: &mut Writer, names: &[&'static str]) -> Vec<Request> {
    names
        .iter()
        .map(|name| {
            writer
                .append(Bytes::from_static(name.as_bytes()), NOW)
                .unwrap();
            writer.poll_request().expect("a segment write")
        })
        .collect()
}

fn segment_at(store: &mut SimStore, segment: u64) -> Segment {
    let op = Op::GetSegment {
        segment: SegmentId(segment),
    };
    Segment::decode(store.apply(&op).unwrap().body).unwrap()
}

fn read_from(store: &mut SimStore, offset: u64) -> Vec<(u64, Bytes)> {
    let mut reader = Reader::new(offset, ReaderConfig::default());
    read_all(store, &mut reader).0
}

#[test]
fn writes_behind_a_lost_slot_are_written_again_and_only_the_rewrites_count() {
    let mut store = SimStore::default();
    claim(&mut store, 1);
    let mut writer = claim_with(&mut store, 2, pipelined(3));
    let writes = append_in_flight(&mut writer, &["r0", "r1", "r2"]);
    let slots: Vec<u64> = writes
        .iter()
        .map(|w| match w.op {
            Op::PutSegment { segment, .. } => segment.0,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(slots, [3, 4, 5]);
    put_stray_fence(&mut store, 4, 0);

    for write in writes {
        execute(&mut writer, &mut store, write);
    }
    settle(&mut writer, &mut store);

    assert_eq!(writer.durable_offset(), 3);
    let stale = segment_at(&mut store, 5);
    assert_eq!((stale.header.first_offset, stale.header.depends_on), (2, 2));
    let rewrites = [6, 7].map(|slot| {
        let header = segment_at(&mut store, slot).header;
        (header.first_offset, header.depends_on)
    });
    assert_eq!(rewrites, [(1, 0), (2, 1)]);
    assert_eq!(read_from(&mut store, 0), records(&["r0", "r1", "r2"]));
    assert_eq!(read_from(&mut store, 2), records(&["r0", "r1", "r2"])[2..]);
}

#[test]
fn claim_fences_every_slot_an_earlier_pipelined_writer_may_still_write() {
    let mut store = SimStore::default();
    let mut old = claim_with(&mut store, 1, pipelined(3));
    append(&mut old, &mut store, "r0");
    let mut writes = append_in_flight(&mut old, &["r1", "r2", "r3"]);
    let late = writes.remove(0);
    for write in writes {
        store.apply(&write.op).unwrap();
    }

    let mut new = claim_with(&mut store, 2, pipelined(1));
    assert!(segment_at(&mut store, 3).header.is_fence());
    execute(&mut old, &mut store, late);
    settle(&mut old, &mut store);
    assert_eq!(
        events(&mut old).last(),
        Some(&WriterEvent::Stopped(Error::Fenced))
    );

    append(&mut new, &mut store, "n1");
    assert_eq!(segment_at(&mut store, 6).header.first_offset, 1);
    assert_eq!(read_from(&mut store, 0), records(&["r0", "n1"]));
    assert_eq!(read_from(&mut store, 1), records(&["r0", "n1"])[1..]);
}

#[test]
fn reader_waits_for_the_slot_a_pipelined_segment_depends_on() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, pipelined(2));
    append(&mut writer, &mut store, "r0");
    let mut writes = append_in_flight(&mut writer, &["r1", "r2"]);
    let late = writes.remove(0);
    store.apply(&writes[0].op).unwrap();

    let mut reader = Reader::new(2, ReaderConfig::default());
    assert_eq!(read_all(&mut store, &mut reader).0, []);
    store.apply(&late.op).unwrap();
    reader.handle_timeout(Duration::MAX);
    assert_eq!(
        read_all(&mut store, &mut reader).0,
        records(&["r0", "r1", "r2"])[2..]
    );
}

#[test]
fn trimmed_floor_inside_a_pipelined_run_keeps_the_rest_readable() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, pipelined(3));
    let writes = append_in_flight(&mut writer, &["r0", "r1", "r2"]);
    for write in writes {
        execute(&mut writer, &mut store, write);
    }
    settle(&mut writer, &mut store);

    trim(&mut writer, &mut store, 2);
    assert_eq!(manifest(&mut store).segment_floor, SegmentId(4));
    assert_eq!(segment_at(&mut store, 4).header.depends_on, 2);
    assert_eq!(read_from(&mut store, 2), records(&["r0", "r1", "r2"])[2..]);
}

fn sweep(store: &mut SimStore) -> Swept {
    let mut sweep = Sweep::new(RetryPolicy::default());
    settle(&mut sweep, store);
    sweep
        .poll_outcome()
        .expect("sweep finished")
        .expect("sweep succeeded")
}

#[test]
fn sweep_deletes_late_copies_of_collected_objects_and_keeps_fences() {
    let mut store = SimStore::default();
    assert_eq!(sweep(&mut store), Swept::default(), "there is no log yet");

    let mut writer = claim_with(&mut store, 1, compacting(2));
    writer.append(Bytes::from_static(b"r0"), NOW).unwrap();
    let (write, _) = segment_write(&mut writer);
    let late_segment_write = write.op.clone();
    execute(&mut writer, &mut store, write);
    settle(&mut writer, &mut store);
    let chunk = ChunkId(1);
    let late_chunk_write = Op::PutChunk {
        chunk,
        body: store.apply(&Op::GetChunk { chunk }).unwrap().body,
    };
    append(&mut writer, &mut store, "r1");
    trim(&mut writer, &mut store, 1);
    let collected = manifest(&mut store);
    assert_eq!(
        (
            collected.segments_collected_before,
            collected.chunks_collected_before
        ),
        (SegmentId(3), ChunkId(2)),
        "compaction collected segment 2 and the trim collected chunk 1"
    );

    store.apply(&late_segment_write).unwrap();
    store.apply(&late_chunk_write).unwrap();
    assert_eq!(
        sweep(&mut store),
        Swept {
            segments: 1,
            chunks: 1
        }
    );
    assert!(exists(&mut store, 1), "the claim's fence was kept");
    assert!(!exists(&mut store, 2) && !chunk_exists(&mut store, 1));
    assert_eq!(read_from(&mut store, 1), records(&["r0", "r1"])[1..]);

    append(&mut writer, &mut store, "r2");
    assert_eq!(read_from(&mut store, 1), records(&["r0", "r1", "r2"])[1..]);
}

/// Answers the first request that `conflicts` picks with a conflict and leaves the store as it
/// is, as S3 answers a conditional create while a conflicting request is in flight.
fn conflicting_once(
    mut conflicts: impl FnMut(&Op) -> bool,
) -> impl FnMut(&mut SimStore, &Op) -> IoResult {
    let mut conflicted = false;
    move |store, op| {
        if !conflicted && conflicts(op) {
            conflicted = true;
            Err(IoError::Conflict)
        } else {
            store.apply(op)
        }
    }
}

/// Runs a claim to its outcome, answering each request with `respond` and following its timers.
fn claim_answering(
    store: &mut SimStore,
    id: u128,
    mut respond: impl FnMut(&mut SimStore, &Op) -> IoResult,
) -> Result<Writer, Error> {
    let mut claim = Claim::new(WriterId(id), LogId(id), config());
    let mut now = NOW;
    loop {
        if let Some(outcome) = claim.poll_outcome() {
            return outcome;
        }
        match claim.poll_request() {
            Some(request) => {
                let result = respond(store, &request.op);
                claim.handle_io(request.id, result, now);
            }
            None => {
                now = claim.poll_timeout().expect("a waiting claim has a timer");
                claim.handle_timeout(now);
            }
        }
    }
}

/// Appends and runs the writer until the record is durable, for a writer whose clock is past
/// `NOW`.
fn commit_later(writer: &mut Writer, store: &mut SimStore, data: &'static str) {
    writer
        .append(Bytes::from_static(data.as_bytes()), NOW)
        .unwrap();
    run(writer, store, NOW, NOW + OUTAGE, store_answers);
}

fn is_segment_write(op: &Op) -> bool {
    matches!(op, Op::PutSegment { .. })
}

#[test]
fn commit_that_conflicts_with_an_empty_slot_is_sent_again() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    writer.append(Bytes::from_static(b"r0"), NOW).unwrap();
    let respond = conflicting_once(is_segment_write);
    run(&mut writer, &mut store, NOW, NOW + OUTAGE, respond);

    assert_eq!(
        events(&mut writer),
        [WriterEvent::Durable { next_offset: 1 }]
    );
    assert_eq!(read_from(&mut store, 0), records(&["r0"]));
}

#[test]
fn commit_that_keeps_conflicting_with_an_empty_slot_fails_as_unavailable() {
    let mut store = SimStore::default();
    let mut writer = claim(&mut store, 1);
    writer.append(Bytes::from_static(b"r0"), NOW).unwrap();
    let always_conflicting = |store: &mut SimStore, op: &Op| {
        if is_segment_write(op) {
            Err(IoError::Conflict)
        } else {
            store.apply(op)
        }
    };
    run(
        &mut writer,
        &mut store,
        NOW,
        NOW + OUTAGE,
        always_conflicting,
    );

    let stopped = events(&mut writer).pop();
    assert!(
        matches!(stopped, Some(WriterEvent::Stopped(Error::Unavailable(_)))),
        "{stopped:?}"
    );
}

#[test]
fn claim_whose_fence_conflicts_with_an_empty_slot_sends_it_again() {
    let mut store = SimStore::default();
    let mut first = claim(&mut store, 1);
    append(&mut first, &mut store, "r0");

    let respond = conflicting_once(is_segment_write);
    let mut second = claim_answering(&mut store, 2, respond).expect("claim succeeded");
    commit_later(&mut second, &mut store, "r1");
    assert_eq!(read_from(&mut store, 0), records(&["r0", "r1"]));
}

#[test]
fn claim_whose_window_fence_conflicts_with_an_empty_slot_sends_it_again() {
    let mut store = SimStore::default();
    let mut first = claim_with(&mut store, 1, pipelined(2));
    append(&mut first, &mut store, "r0");

    let mut fences = 0;
    let second_fence = move |op: &Op| {
        fences += usize::from(is_segment_write(op));
        fences == 2
    };
    let respond = conflicting_once(second_fence);
    let mut second = claim_answering(&mut store, 2, respond).expect("claim succeeded");
    commit_later(&mut second, &mut store, "r1");
    assert_eq!(read_from(&mut store, 0), records(&["r0", "r1"]));
}

#[test]
fn claim_whose_log_creation_conflicts_with_a_missing_manifest_creates_it_again() {
    let mut store = SimStore::default();
    let creates_log = |op: &Op| matches!(op, Op::PutManifest { expected: None, .. });
    let mut writer =
        claim_answering(&mut store, 1, conflicting_once(creates_log)).expect("claim succeeded");
    commit_later(&mut writer, &mut store, "r0");
    assert_eq!(read_from(&mut store, 0), records(&["r0"]));
}

#[test]
fn compaction_whose_chunk_conflicts_with_a_missing_chunk_starts_over() {
    let mut store = SimStore::default();
    let mut writer = claim_with(&mut store, 1, compacting(2));
    writer.append(Bytes::from_static(b"r0"), NOW).unwrap();
    writer.append(Bytes::from_static(b"r1"), NOW).unwrap();
    let is_chunk_write = |op: &Op| matches!(op, Op::PutChunk { .. });
    run(
        &mut writer,
        &mut store,
        NOW,
        NOW + OUTAGE,
        conflicting_once(is_chunk_write),
    );

    let stopped = events(&mut writer)
        .into_iter()
        .find(|event| matches!(event, WriterEvent::Stopped(_)));
    assert_eq!(stopped, None);
    assert!(chunk_exists(&mut store, 1));
    assert_eq!(read_from(&mut store, 0), records(&["r0", "r1"]));
}
