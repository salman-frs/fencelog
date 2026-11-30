//! Measures append latency, throughput and store requests of one writer at each concurrency
//! level, then reads each log back from the start and from offsets spread over it, and prints a
//! Markdown table.

mod counting;
mod latency;

use std::error::Error;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use clap::Parser;
use fencelog::{CompactionConfig, Log, Options, WriterConfig};
use futures::StreamExt;
use futures::future::join_all;
use object_store::path::Path;
use object_store::{ObjectStore, parse_url_opts};
use url::Url;

use crate::counting::{CountingStore, Requests};
use crate::latency::LatencyStore;

#[derive(Parser)]
struct Args {
    /// Store URL, such as `s3://bucket/prefix`, configured from the `AWS_*`, `GOOGLE_*` or
    /// `AZURE_*` variables.
    #[arg(long, env = "FENCELOG_STORE_URL", default_value = "memory:///")]
    store: Url,
    /// Comma-separated numbers of appends in flight. Each level writes a new log.
    #[arg(long, value_delimiter = ',', default_value = "1,16,256")]
    concurrency: Vec<NonZeroUsize>,
    #[arg(long, default_value_t = 1024)]
    record_bytes: usize,
    /// Duration of each level.
    #[arg(long, default_value = "10")]
    seconds: NonZeroU64,
    #[arg(long, default_value_t = 5)]
    linger_ms: u64,
    #[arg(long, default_value_t = WriterConfig::default().max_batch_bytes)]
    max_batch_bytes: usize,
    /// Segment writes in flight at once.
    #[arg(long, default_value_t = WriterConfig::default().pipeline_depth)]
    pipeline_depth: u32,
    /// Segments per chunk. 0 turns compaction off.
    #[arg(long, default_value_t = CompactionConfig::default().chunk_segments)]
    chunk_segments: u64,
    /// Delay added to every store request, to model a store far away.
    #[arg(long, default_value_t = 0)]
    added_latency_ms: u64,
}

struct Measurement {
    concurrency: usize,
    elapsed: Duration,
    sorted_latencies: Vec<Duration>,
    requests: Requests,
    read_back: ReadBack,
    seeks: Seeks,
}

struct ReadBack {
    elapsed: Duration,
    requests: Requests,
}

struct Seeks {
    count: u64,
    sorted_latencies: Vec<Duration>,
    requests: Requests,
}

const SEEKS: u64 = 100;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let (mut store, root) = connect(&args.store)?;
    if args.added_latency_ms > 0 {
        let latency = Duration::from_millis(args.added_latency_ms);
        store = Arc::new(LatencyStore::new(store, latency));
    }
    let store = Arc::new(CountingStore::new(store));
    let compaction = (args.chunk_segments > 0).then(|| CompactionConfig {
        chunk_segments: args.chunk_segments,
        ..CompactionConfig::default()
    });
    let options = Options {
        writer: WriterConfig {
            linger: Duration::from_millis(args.linger_ms),
            max_batch_bytes: args.max_batch_bytes,
            pipeline_depth: args.pipeline_depth,
            compaction,
            ..WriterConfig::default()
        },
        ..Options::default()
    };
    let run = root.join("fencelog-bench").join(run_id());
    let record = Bytes::from(vec![b'x'; args.record_bytes]);
    let duration = Duration::from_secs(args.seconds.get());

    println!(
        "Store `{}` with {} ms added latency, {} byte records, batches of up to {} bytes, {} ms linger, pipeline depth {}, {} segments per chunk, {} s per level.\n",
        args.store,
        args.added_latency_ms,
        args.record_bytes,
        args.max_batch_bytes,
        args.linger_ms,
        args.pipeline_depth,
        args.chunk_segments,
        args.seconds
    );
    println!(
        "| Concurrency | Appends/s | MiB/s | p50 ms | p99 ms | Max ms | PUTs per 1M appends | GETs per 1M appends | Reads/s from the start | GETs per 1M reads | GETs per seek | Seek p50 ms |"
    );
    println!("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for (level, concurrency) in args.concurrency.into_iter().enumerate() {
        let concurrency = concurrency.get();
        let log = Log::new(
            store.clone(),
            run.clone()
                .join(format!("level-{level}-concurrency-{concurrency}")),
            options.clone(),
        );
        let measurement = measure(&log, &store, concurrency, &record, duration).await?;
        println!("{}", row(&measurement, args.record_bytes));
    }
    println!();
    Ok(())
}

fn connect(url: &Url) -> object_store::Result<(Arc<dyn ObjectStore>, Path)> {
    let config = std::env::vars().filter(|(key, _)| {
        ["AWS_", "GOOGLE_", "AZURE_"]
            .iter()
            .any(|prefix| key.starts_with(prefix))
    });
    let (store, root) = parse_url_opts(url, config)?;
    Ok((Arc::from(store), root))
}

fn run_id() -> String {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since_epoch.as_millis().to_string()
}

/// Each appender sends its next record once the previous one is durable.
async fn measure(
    log: &Log,
    store: &CountingStore,
    concurrency: usize,
    record: &Bytes,
    duration: Duration,
) -> fencelog::Result<Measurement> {
    let writer = Arc::new(log.writer().await?);
    let before = store.requests();
    let started = Instant::now();
    let deadline = started + duration;
    let appenders = (0..concurrency).map(|_| {
        let writer = Arc::clone(&writer);
        let record = record.clone();
        tokio::spawn(async move {
            let mut latencies = Vec::new();
            while Instant::now() < deadline {
                let sent = Instant::now();
                writer.append(record.clone()).await?;
                latencies.push(sent.elapsed());
            }
            fencelog::Result::Ok(latencies)
        })
    });

    let mut latencies = Vec::new();
    for appender in join_all(appenders).await {
        latencies.extend(appender.expect("appender does not panic")?);
    }
    let elapsed = started.elapsed();
    let requests = store.requests() - before;
    drop(writer);
    latencies.sort_unstable();
    let read_back = read_back(log, store, latencies.len()).await?;
    let seeks = seek(log, store, latencies.len()).await?;
    Ok(Measurement {
        concurrency,
        elapsed,
        sorted_latencies: latencies,
        requests,
        read_back,
        seeks,
    })
}

/// Reads the first `records` records of the log, as a reader that recovers from it would.
async fn read_back(log: &Log, store: &CountingStore, records: usize) -> fencelog::Result<ReadBack> {
    let before = store.requests();
    let started = Instant::now();
    let mut reader = log.read_from(0).take(records);
    while let Some(record) = reader.next().await {
        record?;
    }
    Ok(ReadBack {
        elapsed: started.elapsed(),
        requests: store.requests() - before,
    })
}

/// Opens a reader at each of [`SEEKS`] offsets spread over the first `records` records and takes
/// one record, as a consumer that resumes from a stored offset would.
async fn seek(log: &Log, store: &CountingStore, records: usize) -> fencelog::Result<Seeks> {
    let before = store.requests();
    let mut latencies = Vec::new();
    for seek in 0..SEEKS {
        let offset = records as u64 * seek / SEEKS;
        let started = Instant::now();
        let record = log.read_from(offset).next().await;
        record.expect("the log holds the offset")?;
        latencies.push(started.elapsed());
    }
    latencies.sort_unstable();
    Ok(Seeks {
        count: SEEKS,
        sorted_latencies: latencies,
        requests: store.requests() - before,
    })
}

fn row(measurement: &Measurement, record_bytes: usize) -> String {
    let latencies = &measurement.sorted_latencies;
    let appends = latencies.len() as f64;
    let seconds = measurement.elapsed.as_secs_f64();
    let per_million_appends = |requests: u64| requests as f64 * 1e6 / appends;
    let read_back = &measurement.read_back;
    let seeks = &measurement.seeks;
    format!(
        "| {} | {:.0} | {:.2} | {:.1} | {:.1} | {:.1} | {:.0} | {:.0} | {:.0} | {:.0} | {:.1} | {:.1} |",
        measurement.concurrency,
        appends / seconds,
        appends * record_bytes as f64 / seconds / (1 << 20) as f64,
        millis(percentile(latencies, 0.50)),
        millis(percentile(latencies, 0.99)),
        millis(percentile(latencies, 1.0)),
        per_million_appends(measurement.requests.puts),
        per_million_appends(measurement.requests.gets),
        appends / read_back.elapsed.as_secs_f64(),
        per_million_appends(read_back.requests.gets),
        seeks.requests.gets as f64 / seeks.count as f64,
        millis(percentile(&seeks.sorted_latencies, 0.50)),
    )
}

/// Nearest-rank percentile of a non-empty, sorted slice.
fn percentile(sorted: &[Duration], fraction: f64) -> Duration {
    let rank = (fraction * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e3
}
