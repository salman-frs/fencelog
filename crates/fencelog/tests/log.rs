mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use fencelog::{
    CompactionConfig, Error, Log, MAX_RECORD_LEN, Options, Reader, Swept, WriterConfig,
};
use fencelog_core::{Manifest, SegmentId};
use futures::StreamExt;
use futures::future::join_all;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use tokio::time::timeout;

use common::{stores, unique_path};

const PATIENCE: Duration = Duration::from_secs(10);

fn fast_options() -> Options {
    Options {
        writer: WriterConfig {
            linger: Duration::from_millis(2),
            deletion_grace: Duration::ZERO,
            ..WriterConfig::default()
        },
        ..Options::default()
    }
}

async fn next_data(reader: &mut Reader) -> (u64, String) {
    let record = timeout(PATIENCE, reader.next())
        .await
        .expect("record arrives in time")
        .expect("reader keeps going")
        .expect("record is readable");
    (
        record.offset,
        String::from_utf8(record.data.to_vec()).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_appends_get_consecutive_offsets() {
    for store in stores() {
        let log = Log::new(store, unique_path("concurrent"), fast_options());
        let writer = log.writer().await.unwrap();

        let appends = (0..50).map(|i| writer.append(format!("record {i}")));
        let mut offsets: Vec<u64> = join_all(appends)
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        offsets.sort_unstable();
        assert_eq!(offsets, (0..50).collect::<Vec<_>>());

        let mut reader = log.read_from(0);
        let mut records = Vec::new();
        for _ in 0..50 {
            records.push(next_data(&mut reader).await);
        }
        let offsets: Vec<u64> = records.iter().map(|(offset, _)| *offset).collect();
        assert_eq!(offsets, (0..50).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipelined_writer_hands_over_to_the_next_writer() {
    for store in stores() {
        let options = Options {
            writer: WriterConfig {
                pipeline_depth: 4,
                ..fast_options().writer
            },
            ..fast_options()
        };
        let log = Log::new(store, unique_path("pipelined"), options);
        let old = Arc::new(log.writer().await.unwrap());

        let mut appends = Vec::new();
        for i in 0..60 {
            let writer = Arc::clone(&old);
            appends.push(tokio::spawn(async move {
                let data = format!("old {i}");
                (writer.append(data.clone()).await, data)
            }));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let new = log.writer().await.unwrap();
        let mut expected = BTreeMap::new();
        for append in appends {
            if let (Ok(offset), data) = append.await.unwrap() {
                expected.insert(offset, data);
            }
        }
        let end = new.append("new").await.unwrap();
        expected.insert(end, "new".to_owned());

        let mut reader = log.read_from(0);
        for offset in 0..=end {
            let (read, data) = next_data(&mut reader).await;
            assert_eq!(read, offset);
            if let Some(acknowledged) = expected.get(&offset) {
                assert_eq!(&data, acknowledged);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn new_writer_fences_the_old_one_and_continues_the_log() {
    for store in stores() {
        let log = Log::new(store, unique_path("fencing"), fast_options());
        let old = log.writer().await.unwrap();
        assert_eq!(old.start_offset(), 0);
        assert_eq!(old.append("from old").await.unwrap(), 0);

        let new = log.writer().await.unwrap();
        assert!(new.epoch() > old.epoch());
        assert_eq!(new.start_offset(), 1);
        assert_eq!(old.append("too late").await, Err(Error::Fenced));
        assert_eq!(new.append("from new").await.unwrap(), 1);

        let mut reader = log.read_from(0);
        assert_eq!(next_data(&mut reader).await, (0, "from old".into()));
        assert_eq!(next_data(&mut reader).await, (1, "from new".into()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn racing_writers_never_lose_acknowledged_appends() {
    for store in stores() {
        let log = Log::new(store, unique_path("race"), fast_options());
        let racers = (0..4).map(|racer| {
            let log = log.clone();
            tokio::spawn(async move {
                let mut acked = Vec::new();
                for round in 0..5 {
                    let writer = match log.writer().await {
                        Ok(writer) => writer,
                        Err(Error::Fenced) => continue,
                        Err(error) => panic!("claim failed: {error}"),
                    };
                    let appends = (0..10).map(|i| {
                        let data = format!("racer {racer} round {round} record {i}");
                        let writer = &writer;
                        async move { (writer.append(data.clone()).await, data) }
                    });
                    for (result, data) in join_all(appends).await {
                        match result {
                            Ok(offset) => acked.push((offset, data)),
                            Err(Error::Fenced) => {}
                            Err(error) => panic!("append failed: {error}"),
                        }
                    }
                }
                acked
            })
        });

        let mut acked = BTreeMap::new();
        for racer in join_all(racers).await {
            for (offset, data) in racer.unwrap() {
                assert!(
                    acked.insert(offset, data).is_none(),
                    "offset {offset} acked twice"
                );
            }
        }
        let last = *acked.keys().next_back().expect("some appends succeeded");

        let mut reader = log.read_from(0);
        for expected in 0..=last {
            let (offset, data) = next_data(&mut reader).await;
            assert_eq!(offset, expected);
            if let Some(acked) = acked.get(&offset) {
                assert_eq!(&data, acked);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reader_waits_at_the_tail_and_for_a_new_log() {
    for store in stores() {
        let log = Log::new(store, unique_path("tail"), fast_options());
        let mut reader = log.read_from(0);
        let waiting = tokio::spawn(async move { next_data(&mut reader).await });

        tokio::time::sleep(Duration::from_millis(200)).await;
        let writer = log.writer().await.unwrap();
        writer.append("late record").await.unwrap();

        assert_eq!(waiting.await.unwrap(), (0, "late record".into()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn trimmed_records_are_rejected_and_their_segments_deleted() {
    for store in stores() {
        let path = unique_path("trim");
        let log = Log::new(store.clone(), path.clone(), fast_options());
        let writer = log.writer().await.unwrap();
        for i in 0..6 {
            writer.append(format!("record {i}")).await.unwrap();
        }

        writer.trim_before(4).await.unwrap();
        let mut trimmed = log.read_from(1);
        let error = timeout(PATIENCE, trimmed.next()).await.unwrap().unwrap();
        assert_eq!(error, Err(Error::Trimmed { trim_before: 4 }));
        assert!(
            trimmed.next().await.is_none(),
            "the stream ends after an error"
        );

        let mut live = log.read_from(4);
        assert_eq!(next_data(&mut live).await, (4, "record 4".into()));

        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let segments = list_segments(&*store, &path).await;
            if segments.len() == 3 {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "left {segments:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_deletes_a_segment_that_a_late_write_created_again() {
    for store in stores() {
        let path = unique_path("sweep");
        let log = Log::new(store.clone(), path.clone(), fast_options());
        let writer = log.writer().await.unwrap();
        writer.append("record 0").await.unwrap();
        writer.append("record 1").await.unwrap();
        let first_data = Path::from(format!("{path}/{}", SegmentId(2).key()));
        let late_write = store.get(&first_data).await.unwrap().bytes().await.unwrap();

        writer.trim_before(1).await.unwrap();
        wait_for_collection(&*store, &path, SegmentId(3)).await;
        store
            .put_opts(&first_data, late_write.into(), PutMode::Create.into())
            .await
            .unwrap();

        let swept = log.sweep().await.unwrap();
        assert_eq!(
            swept,
            Swept {
                segments: 1,
                chunks: 0
            }
        );
        assert_eq!(
            list_segments(&*store, &path).await,
            ["00000000000000000001", "00000000000000000003"],
            "the fence and the live segment stay"
        );
        assert_eq!(
            next_data(&mut log.read_from(1)).await,
            (1, "record 1".into())
        );
    }
}

async fn wait_for_collection(store: &dyn ObjectStore, path: &Path, segments: SegmentId) {
    let manifest = path.clone().join("manifest");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let body = store.get(&manifest).await.unwrap().bytes().await.unwrap();
        if Manifest::decode(&body).unwrap().segments_collected_before == segments {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "segments were not collected"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn compacted_segments_are_read_from_chunks_and_trimmed_within_them() {
    for store in stores() {
        let path = unique_path("compaction");
        let mut options = fast_options();
        options.writer.compaction = Some(CompactionConfig {
            chunk_segments: 8,
            ..CompactionConfig::default()
        });
        let log = Log::new(store.clone(), path.clone(), options);
        let writer = log.writer().await.unwrap();
        for i in 0..40 {
            writer.append(format!("record {i}")).await.unwrap();
        }

        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let chunks = list(&*store, &path, "chunks").await;
            let segments = list(&*store, &path, "segments").await;
            if chunks.len() == 5 && segments.len() <= 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "left {segments:?} and {chunks:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let mut reader = log.read_from(0);
        for expected in 0..40 {
            let record = (expected, format!("record {expected}"));
            assert_eq!(next_data(&mut reader).await, record);
        }

        writer.trim_before(20).await.unwrap();
        let mut trimmed = log.read_from(10);
        let error = timeout(PATIENCE, trimmed.next()).await.unwrap().unwrap();
        assert_eq!(error, Err(Error::Trimmed { trim_before: 20 }));
        let mut live = log.read_from(20);
        assert_eq!(next_data(&mut live).await, (20, "record 20".into()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_largest_record_round_trips_and_larger_ones_are_rejected() {
    for store in stores() {
        let log = Log::new(store, unique_path("largest-record"), fast_options());
        let writer = log.writer().await.unwrap();

        let too_large = Bytes::from(vec![b'x'; MAX_RECORD_LEN + 1]);
        assert!(matches!(
            writer.append(too_large).await,
            Err(Error::InvalidArgument(_))
        ));

        let largest = Bytes::from(vec![b'x'; MAX_RECORD_LEN]);
        let offset = writer.append(largest.clone()).await.unwrap();
        let record = timeout(PATIENCE, log.read_from(offset).next())
            .await
            .expect("record arrives in time")
            .expect("reader keeps going")
            .expect("record is readable");
        assert_eq!(record.data, largest);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn writer_rejects_trimming_past_the_durable_end() {
    for store in stores() {
        let log = Log::new(store, unique_path("trim-past-end"), fast_options());
        let writer = log.writer().await.unwrap();
        writer.append("only").await.unwrap();
        assert!(matches!(
            writer.trim_before(2).await,
            Err(Error::InvalidArgument(_))
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn claims_and_readers_find_their_place_in_a_long_log() {
    for store in stores() {
        let log = Log::new(store, unique_path("long"), fast_options());
        let first = log.writer().await.unwrap();
        for i in 0..40 {
            first.append(format!("record {i}")).await.unwrap();
        }
        first.trim_before(10).await.unwrap();

        let second = log.writer().await.unwrap();
        assert_eq!(second.append("record 40").await.unwrap(), 40);

        let mut reader = log.read_from(25);
        for expected in 25..=40 {
            let record = (expected, format!("record {expected}"));
            assert_eq!(next_data(&mut reader).await, record);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hung_requests_time_out_and_are_retried() {
    for store in stores() {
        let store = Arc::new(ThrottledStore::new(store, ThrottleConfig::default()));
        let options = Options {
            request_timeout: Duration::from_millis(100),
            ..fast_options()
        };
        let log = Log::new(store.clone(), unique_path("hung"), options);

        let writer = through_a_hang(&store, log.writer()).await.unwrap();
        let offset = through_a_hang(&store, writer.append("after a hang"))
            .await
            .unwrap();
        let mut reader = log.read_from(offset);
        let record = through_a_hang(&store, reader.next()).await.unwrap();
        assert_eq!(record.unwrap().data, "after a hang");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn appends_wait_while_pending_records_fill_the_buffer() {
    for store in stores() {
        let store = Arc::new(ThrottledStore::new(store, ThrottleConfig::default()));
        let options = Options {
            request_timeout: Duration::from_millis(100),
            max_pending_bytes: 1000,
            ..fast_options()
        };
        let log = Log::new(store.clone(), unique_path("backpressure"), options);
        let writer = log.writer().await.unwrap();

        let set_put_wait = |wait| store.config_mut(|config| config.wait_put_per_call = wait);
        set_put_wait(Duration::from_secs(60 * 60));
        let first = writer.append(vec![b'a'; 600]);
        tokio::pin!(first);
        assert!(
            timeout(Duration::from_millis(50), &mut first)
                .await
                .is_err()
        );
        let second = timeout(Duration::from_millis(200), writer.append(vec![b'b'; 600])).await;
        assert!(second.is_err(), "the second append waits for room");
        set_put_wait(Duration::ZERO);

        assert_eq!(timeout(PATIENCE, first).await.unwrap().unwrap(), 0);
        assert_eq!(writer.append("c").await.unwrap(), 1);
        let mut reader = log.read_from(0);
        assert_eq!(next_data(&mut reader).await, (0, "a".repeat(600)));
        assert_eq!(next_data(&mut reader).await, (1, "c".to_owned()));
    }
}

/// Runs `work` while every request to `store` hangs for an hour, until the hang ends after a
/// moment.
async fn through_a_hang<T>(
    store: &ThrottledStore<Arc<dyn ObjectStore>>,
    work: impl Future<Output = T>,
) -> T {
    let set_wait = |wait: Duration| {
        store.config_mut(|config| {
            config.wait_get_per_call = wait;
            config.wait_put_per_call = wait;
        });
    };
    set_wait(Duration::from_secs(60 * 60));
    let end_hang = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        set_wait(Duration::ZERO);
    };
    let (result, ()) = timeout(PATIENCE, async { tokio::join!(work, end_hang) })
        .await
        .expect("work finishes after the hang");
    result
}

async fn list_segments(store: &dyn ObjectStore, path: &Path) -> Vec<String> {
    list(store, path, "segments").await
}

async fn list(store: &dyn ObjectStore, path: &Path, directory: &str) -> Vec<String> {
    let prefix = path.clone().join(directory);
    let mut names: Vec<String> = store
        .list(Some(&prefix))
        .map(|meta| meta.unwrap().location.filename().unwrap().to_owned())
        .collect()
        .await;
    names.sort();
    names
}
