//! Append-only logs in an object storage bucket, with one fenced writer and any number of readers.
//!
//! A [`Log`] is a path in an [`ObjectStore`] that supports conditional writes. [`Log::writer`]
//! claims the log and returns the only [`Writer`] that can append to it. [`Log::read_from`]
//! returns a [`Reader`], a stream of records that waits for new ones at the end of the log. The
//! protocol behind this is specified in
//! [`spec/format.md`](https://github.com/salman-frs/fencelog/blob/main/spec/format.md).
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> fencelog::Result<()> {
//! use std::sync::Arc;
//!
//! use fencelog::{Log, Options};
//! use futures::StreamExt;
//! use object_store::memory::InMemory;
//!
//! let log = Log::new(Arc::new(InMemory::new()), "orders", Options::default());
//!
//! let writer = log.writer().await?;
//! let offset = writer.append("first order").await?;
//!
//! let mut records = log.read_from(offset);
//! let record = records.next().await.unwrap()?;
//! assert_eq!(record.data, "first order");
//! # Ok(())
//! # }
//! ```
//!
//! # Writing
//!
//! [`Writer::append`] returns a record's offset once the record is stored. Appends that arrive
//! while a commit is in flight are committed together in the next one, so a process that needs
//! throughput runs many appends at once instead of awaiting each in turn:
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> fencelog::Result<()> {
//! # use std::sync::Arc;
//! # use fencelog::{Log, Options};
//! # let log = Log::new(Arc::new(object_store::memory::InMemory::new()), "orders", Options::default());
//! let writer = log.writer().await?;
//! let appends = (0..100).map(|i| writer.append(format!("order {i}")));
//! let offsets = futures::future::try_join_all(appends).await?;
//! assert_eq!(offsets.len(), 100);
//! # Ok(())
//! # }
//! ```
//!
//! Appends wait while the records that are not durable yet take up
//! [`Options::max_pending_bytes`], so a slow store holds appenders back instead of filling memory.
//!
//! Once a commit fails, the writer stops, and every later call fails with the same error.
//! [`Error::Fenced`] means that a newer writer has claimed the log, so this process should stop
//! writing. [`Error::Unavailable`] means that the store kept failing, and the appends that failed
//! may or may not be in the log. Claim a new writer to find out: the log below its
//! [`Writer::start_offset`] is final.
//!
//! [`Log::writer`] fails with [`Error::Contended`] when the previous writer kept committing for
//! the whole claim. That writer can still commit, and a later claim may succeed.
//!
//! # Rebuilding state after a restart
//!
//! A process that keeps state built from the log, such as a database that replays its
//! write-ahead log, claims the writer first and then reads the log up to
//! [`Writer::start_offset`]. After the claim no other process can add records, so the replay sees
//! everything that was committed before it.
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> fencelog::Result<()> {
//! # use std::sync::Arc;
//! # use fencelog::{Log, Options};
//! # use futures::StreamExt;
//! # let log = Log::new(Arc::new(object_store::memory::InMemory::new()), "orders", Options::default());
//! # let previous = log.writer().await?;
//! # previous.append("first order").await?;
//! # previous.append("second order").await?;
//! # drop(previous);
//! let writer = log.writer().await?;
//! let end = writer.start_offset();
//!
//! let mut state = Vec::new();
//! let mut next = 0;
//! let mut records = log.read_from(next);
//! while next < end {
//!     let record = records.next().await.expect("a reader yields an error before it ends")?;
//!     next = record.offset + 1;
//!     state.push(record.data);
//! }
//! assert_eq!(state, ["first order", "second order"]);
//! # Ok(())
//! # }
//! ```
//!
//! # Reading
//!
//! A [`Reader`] keeps no state outside the process. To continue after a restart, store the offset
//! of the last record you processed and read from the one after it. Reading a log that doesn't
//! exist yet waits for its first writer.
//!
//! The stream ends after its first error. [`Error::Trimmed`] means that the requested records
//! are gone, and its `trim_before` is the first offset still in the log. After
//! [`Error::Unavailable`], open a new reader from the offset after the last record you received.
//!
//! # Trimming and sweeping
//!
//! The log grows until you trim it. Once the records below an offset are no longer needed, for
//! example because a snapshot covers them, call [`Writer::trim_before`]. Readers that start below
//! the offset fail with [`Error::Trimmed`]. The writer deletes the trimmed objects after
//! [`WriterConfig::deletion_grace`], which gives readers that are still reading them time to
//! finish.
//!
//! A write that times out can land after the writer has deleted its object, and the orphan it
//! leaves only costs storage. Call [`Log::sweep`] from time to time to delete orphans.
//!
//! # Store requirements
//!
//! The store must support conditional writes (`If-None-Match: *` and `If-Match`) and strong
//! read-after-write consistency, as the S3, Google Cloud Storage and Azure Blob Storage backends
//! of `object_store` do. Readers send GET requests, writers send GET, PUT and DELETE requests,
//! and a sweep sends GET, LIST and DELETE requests.
//!
//! Writers and readers read objects that don't exist yet to find the end of the log, so the store
//! must answer them with `404 Not Found`. S3 answers `403 Access Denied` instead unless the caller
//! may also list the bucket, so on S3 every writer and reader needs `s3:ListBucket` as well.

#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;

mod clock;
mod reader;
mod store;
mod writer;

use std::sync::Arc;
use std::time::Duration;

pub use fencelog_core::format::MAX_RECORD_LEN;
use fencelog_core::{Claim, LogId, Sweep, WriterId};
pub use fencelog_core::{
    CompactionConfig, Error, ReaderConfig, Record, RetryPolicy, Swept, WriterConfig,
};
use object_store::ObjectStore;
use object_store::path::Path;

use crate::clock::{Clock, sleep_until};
pub use crate::reader::Reader;
use crate::store::Store;
pub use crate::writer::Writer;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone)]
pub struct Options {
    pub writer: WriterConfig,
    pub reader: ReaderConfig,
    /// A store request that takes longer fails as unavailable and is retried under the
    /// [`RetryPolicy`]. It bounds the whole call, including retries inside the store client.
    pub request_timeout: Duration,
    /// Appends wait while the records of appends that are not durable yet take up this many
    /// bytes, so that a slow store holds back appenders instead of filling memory.
    pub max_pending_bytes: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            writer: WriterConfig::default(),
            reader: ReaderConfig::default(),
            request_timeout: Duration::from_secs(30),
            max_pending_bytes: 64 << 20,
        }
    }
}

/// A log stored under `path` in an object store.
#[derive(Debug, Clone)]
pub struct Log {
    store: Store,
    options: Options,
}

impl Log {
    /// Creating a `Log` does no IO. The log's objects are created by its first writer.
    pub fn new(store: Arc<dyn ObjectStore>, path: impl Into<Path>, options: Options) -> Log {
        Log {
            store: Store::new(store, path.into(), options.request_timeout),
            options,
        }
    }

    /// Claims the log, creating it if needed, and fences the previous writer. Fails with
    /// [`Error::Contended`] if the previous writer kept committing throughout the claim.
    pub async fn writer(&self) -> Result<Writer> {
        let clock = Clock::start();
        let mut claim = Claim::new(
            WriterId(random_id()?),
            LogId(random_id()?),
            self.options.writer.clone(),
        );
        loop {
            if let Some(outcome) = claim.poll_outcome() {
                return Ok(Writer::spawn(
                    outcome?,
                    self.store.clone(),
                    clock,
                    self.options.max_pending_bytes,
                ));
            }
            if let Some(request) = claim.poll_request() {
                let result = self.store.execute(request.op).await;
                claim.handle_io(request.id, result, clock.now());
                continue;
            }
            let deadline = claim.poll_timeout().map(|d| clock.instant(d));
            sleep_until(deadline).await;
            claim.handle_timeout(clock.now());
        }
    }

    /// Reads records from `offset` onwards and keeps following the tail. Reading a log that
    /// does not exist yet waits for its first writer.
    pub fn read_from(&self, offset: u64) -> Reader {
        Reader::new(self.store.clone(), offset, self.options.reader.clone())
    }

    /// Deletes orphans: segments and chunks that a write created again after the writer had
    /// deleted them. Orphans are not part of the log, so they only take up storage, and late
    /// writes are rare enough that an occasional sweep keeps them in check.
    ///
    /// A sweep needs permission to list the log's objects. It needs no claim and may run in any
    /// process, alongside the writer and readers.
    pub async fn sweep(&self) -> Result<Swept> {
        let clock = Clock::start();
        let mut sweep = Sweep::new(self.options.writer.retry.clone());
        loop {
            if let Some(outcome) = sweep.poll_outcome() {
                return outcome;
            }
            if let Some(request) = sweep.poll_request() {
                let result = self.store.execute(request.op).await;
                sweep.handle_io(request.id, result, clock.now());
                continue;
            }
            let deadline = sweep.poll_timeout().map(|d| clock.instant(d));
            sleep_until(deadline).await;
            sweep.handle_timeout(clock.now());
        }
    }
}

fn random_id() -> Result<u128> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| Error::Unavailable(format!("no system randomness: {error}")))?;
    Ok(u128::from_le_bytes(bytes))
}
