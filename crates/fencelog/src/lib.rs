//! Embeddable log on object storage.
//!
//! A [`Log`] turns a prefix in any [`ObjectStore`] with conditional writes into an append-only
//! log with one writer at a time and any number of readers. Claiming a [`Writer`] fences the
//! previous one. The writer compacts runs of small segments into chunks in the background, so
//! that reading a long log from the start takes few requests.
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> fencelog::Result<()> {
//! use std::sync::Arc;
//!
//! use futures::StreamExt;
//! use object_store::memory::InMemory;
//! use fencelog::{Log, Options};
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
}

impl Default for Options {
    fn default() -> Self {
        Options {
            writer: WriterConfig::default(),
            reader: ReaderConfig::default(),
            request_timeout: Duration::from_secs(30),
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
                return Ok(Writer::spawn(outcome?, self.store.clone(), clock));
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
    /// A sweep lists objects, which writers and readers never do, so it needs permission to
    /// list. It needs no claim and may run in any process, alongside the writer and readers.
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
