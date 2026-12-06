use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::format::{ChunkId, SegmentId};
use crate::{Error, RetryPolicy};

/// Identifies a request so that its result can be routed back with `handle_io`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IoId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub id: IoId,
    pub op: Op,
}

/// A store operation. Object names are relative to the log's root, see [`crate::format`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    GetManifest,
    /// Creates the manifest if `expected` is `None`, otherwise replaces it only if its current
    /// version is `expected`.
    PutManifest {
        body: Bytes,
        expected: Option<Version>,
    },
    /// Reads the first [`crate::format::SEGMENT_HEADER_LEN`] bytes of a segment.
    GetSegmentHeader {
        segment: SegmentId,
    },
    GetSegment {
        segment: SegmentId,
    },
    /// Creates a segment only if it does not exist.
    PutSegment {
        segment: SegmentId,
        body: Bytes,
    },
    /// Deleting a missing segment succeeds.
    DeleteSegment {
        segment: SegmentId,
    },
    /// Reads the first [`crate::format::CHUNK_HEADER_LEN`] bytes of a chunk.
    GetChunkHeader {
        chunk: ChunkId,
    },
    GetChunk {
        chunk: ChunkId,
    },
    /// Creates a chunk only if it does not exist.
    PutChunk {
        chunk: ChunkId,
        body: Bytes,
    },
    /// Deleting a missing chunk succeeds.
    DeleteChunk {
        chunk: ChunkId,
    },
    /// Lists every object in [`crate::format::SEGMENTS_DIR`].
    ListSegments,
    /// Lists every object in [`crate::format::CHUNKS_DIR`].
    ListChunks,
}

/// Version of a stored object as reported by the store, used for compare-and-swap.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Version {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

/// A successful operation. `body` is empty for writes, deletes and lists, and `listed` is empty
/// for everything but lists.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Response {
    pub body: Bytes,
    pub version: Version,
    pub listed: Vec<Listed>,
}

/// An object found by a list operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// Object name relative to the log's root, as in [`crate::SegmentId::key`].
    pub key: String,
    pub len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IoError {
    NotFound,
    /// A conditional put found the object in a different state than required.
    Conflict,
    /// The operation failed or timed out. A write may or may not have taken effect.
    Unavailable(String),
}

pub type IoResult = Result<Response, IoError>;

/// Requests a state machine has issued but the driver has not picked up yet.
#[derive(Debug, Default)]
pub(crate) struct Outbox {
    next_id: u64,
    requests: VecDeque<Request>,
}

impl Outbox {
    fn send(&mut self, op: Op) -> IoId {
        let id = IoId(self.next_id);
        self.next_id += 1;
        self.requests.push_back(Request { id, op });
        id
    }

    pub(crate) fn pop(&mut self) -> Option<Request> {
        self.requests.pop_front()
    }

    pub(crate) fn clear(&mut self) {
        self.requests.clear();
    }
}

pub(crate) enum Completion {
    /// The operation failed transiently and will be sent again.
    Retrying,
    /// The final result. `Unavailable` means every attempt failed.
    Done(IoResult),
}

/// Runs one store operation at a time and resends it with backoff while it fails transiently.
///
/// Resending is safe for every [`Op`]: conditional puts that already took effect come back as
/// [`IoError::Conflict`], which callers resolve by reading the object.
#[derive(Debug, Default)]
pub(crate) struct Lane {
    current: Option<Attempt>,
}

#[derive(Debug)]
struct Attempt {
    op: Op,
    /// `None` while waiting to resend.
    sent_as: Option<IoId>,
    failures: u32,
    resend_at: Duration,
}

impl Lane {
    pub(crate) fn is_idle(&self) -> bool {
        self.current.is_none()
    }

    pub(crate) fn owns(&self, id: IoId) -> bool {
        self.current
            .as_ref()
            .is_some_and(|attempt| attempt.sent_as == Some(id))
    }

    pub(crate) fn start(&mut self, op: Op, outbox: &mut Outbox) {
        assert!(self.is_idle(), "a lane runs one operation at a time");
        let sent_as = Some(outbox.send(op.clone()));
        self.current = Some(Attempt {
            op,
            sent_as,
            failures: 0,
            resend_at: Duration::ZERO,
        });
    }

    /// Starts `op` once `at` has passed.
    pub(crate) fn start_at(&mut self, op: Op, at: Duration) {
        assert!(self.is_idle(), "a lane runs one operation at a time");
        self.current = Some(Attempt {
            op,
            sent_as: None,
            failures: 0,
            resend_at: at,
        });
    }

    /// Takes the result of the request this lane [`owns`](Lane::owns).
    pub(crate) fn complete(
        &mut self,
        result: IoResult,
        now: Duration,
        retry: &RetryPolicy,
    ) -> Completion {
        let attempt = self.current.as_mut().expect("lane has an operation");
        if let Err(IoError::Unavailable(_)) = &result {
            attempt.failures += 1;
            if attempt.failures < retry.max_attempts {
                attempt.sent_as = None;
                attempt.resend_at = now.saturating_add(retry.backoff(attempt.failures));
                return Completion::Retrying;
            }
        }
        self.current = None;
        Completion::Done(result)
    }

    pub(crate) fn deadline(&self) -> Option<Duration> {
        self.current
            .as_ref()
            .filter(|attempt| attempt.sent_as.is_none())
            .map(|attempt| attempt.resend_at)
    }

    pub(crate) fn handle_timeout(&mut self, now: Duration, outbox: &mut Outbox) {
        if let Some(attempt) = self.current.as_mut()
            && attempt.sent_as.is_none()
            && attempt.resend_at <= now
        {
            attempt.sent_as = Some(outbox.send(attempt.op.clone()));
        }
    }

    pub(crate) fn abandon(&mut self) {
        self.current = None;
    }
}

pub(crate) fn earliest(deadlines: impl IntoIterator<Item = Option<Duration>>) -> Option<Duration> {
    deadlines.into_iter().flatten().min()
}

/// Conditional creates that conflicted although the object was missing. S3 answers `409` while a
/// conflicting request on the key is in flight, and object_store reports that like a taken key,
/// so the create is sent again as after a timeout.
#[derive(Debug, Default)]
pub(crate) struct ConflictRetries {
    failures: u32,
}

impl ConflictRetries {
    /// When to send the create again, or the error once the retry policy is exhausted.
    pub(crate) fn resend_at(
        &mut self,
        now: Duration,
        retry: &RetryPolicy,
    ) -> Result<Duration, Error> {
        self.failures += 1;
        if self.failures >= retry.max_attempts {
            return Err(Error::Unavailable(
                "conditional creates kept conflicting while the object was missing".into(),
            ));
        }
        Ok(now.saturating_add(retry.backoff(self.failures)))
    }
}

/// Maps a result the protocol does not expect for an operation, or the last failure of an
/// exhausted retry, to an error.
pub(crate) fn unexpected(error: IoError) -> Error {
    match error {
        IoError::Unavailable(reason) => Error::Unavailable(reason),
        other => Error::Unavailable(format!("store returned {other:?} unexpectedly")),
    }
}
