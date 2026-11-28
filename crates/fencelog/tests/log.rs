//! Every test runs against an in-memory store, and also against an S3-compatible store when
//! `FENCELOG_S3_BUCKET` is set. The S3 client reads `FENCELOG_S3_ENDPOINT` and the standard
//! `AWS_*` variables.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fencelog::{Error, Log, Options, Reader, WriterConfig};
use futures::StreamExt;
use futures::future::join_all;
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, PutMode, PutOptions, UpdateVersion};
use tokio::time::timeout;

const PATIENCE: Duration = Duration::from_secs(10);

fn stores() -> Vec<Arc<dyn ObjectStore>> {
    let mut stores: Vec<Arc<dyn ObjectStore>> = vec![Arc::new(InMemory::new())];
    if let Ok(bucket) = std::env::var("FENCELOG_S3_BUCKET") {
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Ok(endpoint) = std::env::var("FENCELOG_S3_ENDPOINT") {
            builder = builder.with_endpoint(endpoint).with_allow_http(true);
        }
        stores.push(Arc::new(builder.build().expect("valid S3 configuration")));
    }
    stores
}

fn unique_path(test: &str) -> Path {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    Path::from(format!("fencelog-tests/{test}-{nanos}"))
}

fn fast_options() -> Options {
    Options {
        writer: WriterConfig {
            max_batch_delay: Duration::from_millis(2),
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
async fn new_writer_fences_the_old_one_and_continues_the_log() {
    for store in stores() {
        let log = Log::new(store, unique_path("fencing"), fast_options());
        let old = log.writer().await.unwrap();
        assert_eq!(old.append("from old").await.unwrap(), 0);

        let new = log.writer().await.unwrap();
        assert!(new.epoch() > old.epoch());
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

/// The protocol is only safe on stores that enforce both preconditions.
#[tokio::test(flavor = "multi_thread")]
async fn store_enforces_conditional_writes() {
    for store in stores() {
        let path = unique_path("preconditions").join("object");
        let create = || PutOptions::from(PutMode::Create);

        let first = store.put_opts(&path, "a".into(), create()).await.unwrap();
        let again = store.put_opts(&path, "b".into(), create()).await;
        assert!(
            matches!(again, Err(object_store::Error::AlreadyExists { .. })),
            "{again:?}"
        );

        let matching = PutOptions::from(PutMode::Update(UpdateVersion::from(first)));
        let second = store
            .put_opts(&path, "c".into(), matching.clone())
            .await
            .unwrap();
        let stale = store.put_opts(&path, "d".into(), matching).await;
        assert!(
            matches!(stale, Err(object_store::Error::Precondition { .. })),
            "{stale:?}"
        );

        let current = PutOptions::from(PutMode::Update(UpdateVersion::from(second)));
        store.put_opts(&path, "e".into(), current).await.unwrap();
    }
}

async fn list_segments(store: &dyn ObjectStore, path: &Path) -> Vec<String> {
    let prefix = path.clone().join("segments");
    let mut names: Vec<String> = store
        .list(Some(&prefix))
        .map(|meta| meta.unwrap().location.filename().unwrap().to_owned())
        .collect()
        .await;
    names.sort();
    names
}
