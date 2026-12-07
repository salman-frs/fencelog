//! The native addon behind the `fencelog` npm package. `index.js` makes [`Reader`] async iterable.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use napi::bindgen_prelude::{Buffer, Object, PromiseRaw, Uint8Array};
use napi::{Env, JsValue, Status};
use napi_derive::napi;
use object_store::ObjectStore;
use object_store::prefix::PrefixStore;
use tokio::sync::Mutex;
use url::Url;

/// The largest record a writer accepts, just under 64 MiB.
#[napi]
pub const MAX_RECORD_LEN: u32 = fencelog::MAX_RECORD_LEN as u32;

/// An object store that supports conditional writes, such as S3, GCS or Azure Blob Storage.
#[napi]
pub struct Store(Arc<dyn ObjectStore>);

#[napi]
impl Store {
    /// Opens the store at `url`, such as `s3://bucket/prefix`, `gs://bucket`, `az://container` or
    /// `memory://`.
    ///
    /// The store reads its configuration from the `AWS_*`, `GOOGLE_*` and `AZURE_*` environment
    /// variables, and `options` override them, for example `{ aws_region: 'eu-west-1' }`. Each
    /// `memory://` store is a separate, empty store. Logs that share a store share its
    /// connections.
    #[napi(constructor)]
    pub fn new(url: String, options: Option<HashMap<String, String>>) -> napi::Result<Store> {
        let url = Url::parse(&url).map_err(invalid_arg)?;
        let from_env = std::env::vars().filter(|(key, _)| {
            ["AWS_", "GOOGLE_", "AZURE_"]
                .iter()
                .any(|prefix| key.starts_with(prefix))
        });
        let config = from_env.chain(options.unwrap_or_default());
        let (store, prefix) = object_store::parse_url_opts(&url, config).map_err(invalid_arg)?;
        Ok(Store(Arc::new(PrefixStore::new(store, prefix))))
    }
}

/// Options that are not given keep the defaults of the Rust crate.
#[napi(object)]
pub struct LogOptions {
    /// A store request that takes longer fails and is retried. 30000 by default.
    pub request_timeout_ms: Option<f64>,
    /// Appends wait while the records that are not durable yet take up this many bytes. 64 MiB
    /// by default.
    pub max_pending_bytes: Option<u32>,
    /// Upper bound on the length of a segment. 8 MiB by default.
    pub max_batch_bytes: Option<u32>,
    /// How long a batch waits for more records before it is written. 5 by default.
    pub linger_ms: Option<f64>,
    /// Segment writes that may be in flight at once. 1 by default.
    pub pipeline_depth: Option<u32>,
    /// How long trimmed segments stay readable. 300000 by default.
    pub deletion_grace_ms: Option<f64>,
    /// Whether the writer merges segments into chunks, so that reading the log from the start
    /// takes fewer requests. True by default.
    pub compaction: Option<bool>,
    /// Longest wait between polls of a reader that has caught up. 1000 by default.
    pub max_poll_delay_ms: Option<f64>,
}

impl TryFrom<LogOptions> for fencelog::Options {
    type Error = napi::Error;

    fn try_from(given: LogOptions) -> napi::Result<fencelog::Options> {
        let mut options = fencelog::Options::default();
        if let Some(timeout) = given.request_timeout_ms {
            options.request_timeout = millis(timeout)?;
        }
        if let Some(bytes) = given.max_pending_bytes {
            options.max_pending_bytes = bytes as usize;
        }
        if let Some(bytes) = given.max_batch_bytes {
            options.writer.max_batch_bytes = bytes as usize;
        }
        if let Some(linger) = given.linger_ms {
            options.writer.linger = millis(linger)?;
        }
        if let Some(depth) = given.pipeline_depth {
            options.writer.pipeline_depth = depth;
        }
        if let Some(grace) = given.deletion_grace_ms {
            options.writer.deletion_grace = millis(grace)?;
        }
        if given.compaction == Some(false) {
            options.writer.compaction = None;
        }
        if let Some(delay) = given.max_poll_delay_ms {
            options.reader.max_poll_delay = millis(delay)?;
        }
        Ok(options)
    }
}

/// A log stored under `path` in a store. Creating a log does no IO. The log's objects are
/// created by its first writer.
#[napi]
pub struct Log(fencelog::Log);

#[napi]
impl Log {
    #[napi(constructor)]
    pub fn new(store: &Store, path: String, options: Option<LogOptions>) -> napi::Result<Log> {
        let options = match options {
            Some(options) => options.try_into()?,
            None => fencelog::Options::default(),
        };
        Ok(Log(fencelog::Log::new(Arc::clone(&store.0), path, options)))
    }

    /// Claims the log, creating it if needed, and fences the previous writer. Rejects with code
    /// `Contended` if the previous writer kept committing throughout the claim.
    #[napi]
    pub fn writer<'env>(&self, env: &'env Env) -> napi::Result<PromiseRaw<'env, Writer>> {
        let log = self.0.clone();
        env.spawn_future_with_callback(async move { Ok(log.writer().await) }, |env, claimed| {
            settle(env, claimed).map(|writer| Writer(Arc::new(writer)))
        })
    }

    /// Reads records from `offset` onwards and keeps following the tail. Reading a log that does
    /// not exist yet waits for its first writer.
    #[napi]
    pub fn read_from(&self, offset: i64) -> napi::Result<Reader> {
        let reader = self.0.read_from(to_offset(offset)?);
        Ok(Reader(Arc::new(Mutex::new(reader))))
    }

    /// Deletes orphans: objects that a late write created after the writer had deleted them. A
    /// sweep needs permission to list the log's objects. It needs no claim and may run in any
    /// process, alongside the writer and readers.
    #[napi]
    pub fn sweep<'env>(&self, env: &'env Env) -> napi::Result<PromiseRaw<'env, Swept>> {
        let log = self.0.clone();
        env.spawn_future_with_callback(async move { Ok(log.sweep().await) }, |env, swept| {
            settle(env, swept).map(|swept| Swept {
                segments: swept.segments as i64,
                chunks: swept.chunks as i64,
            })
        })
    }
}

/// The only writer of a log until another writer claims it. Once a commit fails, the writer
/// stops, and every later call rejects with the same error.
#[napi]
pub struct Writer(Arc<fencelog::Writer>);

#[napi]
impl Writer {
    /// Epoch of this writer's claim. Newer claims have higher epochs.
    #[napi(getter)]
    pub fn epoch(&self) -> i64 {
        self.0.epoch() as i64
    }

    /// Offset of this writer's first append. Every record below it was committed before the
    /// claim, so a process that rebuilds its state from the log has seen everything once it has
    /// read up to here.
    #[napi(getter)]
    pub fn start_offset(&self) -> i64 {
        self.0.start_offset() as i64
    }

    /// Appends a record and resolves to its offset once it is durable. Appends that run
    /// concurrently, for example with `Promise.all`, are committed together.
    #[napi]
    pub fn append<'env>(
        &self,
        env: &'env Env,
        record: Uint8Array,
    ) -> napi::Result<PromiseRaw<'env, i64>> {
        let writer = Arc::clone(&self.0);
        let record = record.to_vec();
        env.spawn_future_with_callback(
            async move { Ok(writer.append(record).await) },
            |env, appended| settle(env, appended).map(|offset| offset as i64),
        )
    }

    /// Trims every record below `offset`. If the store kept failing, the log may or may not be
    /// trimmed, and the writer keeps running, so the trim can simply be requested again.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn trim_before<'env>(
        &self,
        env: &'env Env,
        offset: i64,
    ) -> napi::Result<PromiseRaw<'env, ()>> {
        let writer = Arc::clone(&self.0);
        let offset = to_offset(offset)?;
        env.spawn_future_with_callback(async move { Ok(writer.trim_before(offset).await) }, settle)
    }
}

/// Records in offset order, waiting for new records at the tail. Iteration ends by throwing the
/// first error. Open a new reader to continue, for example from the offset after the last
/// record received.
#[napi]
pub struct Reader(Arc<Mutex<fencelog::Reader>>);

#[napi]
impl Reader {
    #[napi(ts_return_type = "Promise<IteratorResult<LogRecord, undefined>>")]
    pub fn next<'env>(&self, env: &'env Env) -> napi::Result<PromiseRaw<'env, Object<'env>>> {
        let reader = Arc::clone(&self.0);
        let next = async move { Ok(reader.lock().await.next().await.transpose()) };
        env.spawn_future_with_callback(next, |env, next| {
            let record = settle(env, next)?.map(|record| LogRecord {
                offset: record.offset as i64,
                data: record.data.to_vec().into(),
            });
            let mut step = Object::new(env)?;
            step.set("done", record.is_none())?;
            step.set("value", record)?;
            Ok(step)
        })
    }
}

#[napi(object)]
pub struct LogRecord {
    pub offset: i64,
    pub data: Buffer,
}

/// The orphans a sweep deleted.
#[napi(object)]
pub struct Swept {
    pub segments: i64,
    pub chunks: i64,
}

fn millis(value: f64) -> napi::Result<Duration> {
    Duration::try_from_secs_f64(value / 1000.0).map_err(invalid_arg)
}

fn to_offset(value: i64) -> napi::Result<u64> {
    u64::try_from(value).map_err(invalid_arg)
}

fn invalid_arg(error: impl ToString) -> napi::Error {
    napi::Error::new(Status::InvalidArg, error.to_string())
}

/// Turns a Fencelog error into a JavaScript error whose `code` says what went wrong.
fn settle<T>(env: &Env, result: fencelog::Result<T>) -> napi::Result<T> {
    result.map_err(|error| to_js_error(env, error).unwrap_or_else(|failed| failed))
}

fn to_js_error(env: &Env, error: fencelog::Error) -> napi::Result<napi::Error> {
    let code = match error {
        fencelog::Error::Fenced => "Fenced",
        fencelog::Error::Trimmed { .. } => "Trimmed",
        fencelog::Error::Corrupt(_) => "Corrupt",
        fencelog::Error::Unavailable(_) => "Unavailable",
        fencelog::Error::Contended => "Contended",
        fencelog::Error::InvalidArgument(_) => "InvalidArg",
    };
    let mut js_error = env.create_error(napi::Error::from_reason(error.to_string()))?;
    js_error.set("code", code)?;
    if let fencelog::Error::Trimmed { trim_before } = error {
        js_error.set("trimBefore", trim_before as i64)?;
    }
    Ok(napi::Error::from(js_error.to_unknown()))
}
