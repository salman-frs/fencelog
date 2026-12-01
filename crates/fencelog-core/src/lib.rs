//! Sans-IO protocol core for Fencelog.
//!
//! The state machines in this crate never touch the network, a clock or an async runtime.
//! A driver executes the [`Request`]s they emit against object storage, feeds the results back
//! with `handle_io`, and passes the current time as a [`Duration`](std::time::Duration) measured
//! from an origin of its choosing. A state machine waits for the result of every request, so
//! the driver must fail a request with [`IoError::Unavailable`] once it takes too long.
//!
//! - [`Claim`] takes ownership of a log and turns into a [`Writer`].
//! - [`Writer`] appends records, trims the log, compacts segments into chunks and deletes what
//!   is trimmed or compacted.
//! - [`Reader`] reads records from an offset and follows the tail.
//! - [`Sweep`] deletes orphans, which late writes created again after their deletion.

mod claim;
mod config;
mod counting;
mod error;
pub mod format;
mod io;
mod reader;
mod search;
mod sweep;
mod writer;

pub use claim::Claim;
pub use config::{CompactionConfig, ReaderConfig, RetryPolicy, WriterConfig};
pub use error::Error;
pub use format::{ChunkHeader, ChunkId, LogId, Manifest, SegmentHeader, SegmentId, WriterId};
pub use io::{IoError, IoId, IoResult, Listed, Op, Request, Response, Version};
pub use reader::{Reader, Record};
pub use sweep::{Sweep, Swept};
pub use writer::{Writer, WriterEvent};
