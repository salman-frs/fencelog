use bytes::Bytes;
use fencelog_core::format::RECORD_PREFIX_LEN;
use fencelog_core::{IoId, IoResult, WriterEvent};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

use crate::clock::{Clock, sleep_until};
use crate::store::Store;
use crate::{Error, Result};

const COMMAND_CAPACITY: usize = 1024;

/// The only writer of a log until another writer claims it.
///
/// Dropping the writer stops it. Appends that were not acknowledged may or may not be in the
/// log.
#[derive(Debug)]
pub struct Writer {
    commands: mpsc::Sender<Command>,
    pending_bytes: Arc<Semaphore>,
    max_pending_bytes: u32,
    epoch: u64,
    start_offset: u64,
}

enum Command {
    Append {
        record: Bytes,
        reserved: OwnedSemaphorePermit,
        done: oneshot::Sender<Result<u64>>,
    },
    Trim {
        offset: u64,
        done: oneshot::Sender<Result<()>>,
    },
}

impl Writer {
    pub(crate) fn spawn(
        core: fencelog_core::Writer,
        store: Store,
        clock: Clock,
        max_pending_bytes: usize,
    ) -> Writer {
        let max_pending_bytes = u32::try_from(max_pending_bytes).unwrap_or(u32::MAX).max(1);
        let (commands, receiver) = mpsc::channel(COMMAND_CAPACITY);
        let epoch = core.epoch();
        let start_offset = core.durable_offset();
        let task = Task {
            core,
            store,
            clock,
            ios: JoinSet::new(),
            appends: VecDeque::new(),
            trims: Vec::new(),
        };
        tokio::spawn(task.run(receiver));
        Writer {
            commands,
            pending_bytes: Arc::new(Semaphore::new(max_pending_bytes as usize)),
            max_pending_bytes,
            epoch,
            start_offset,
        }
    }

    /// Epoch of this writer's claim. Newer claims have higher epochs.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Offset of this writer's first append. Every record below it was committed before the claim,
    /// and earlier writers can't add to the log anymore, so a process that rebuilds its state from
    /// the log has seen everything once it has read up to here.
    pub fn start_offset(&self) -> u64 {
        self.start_offset
    }

    /// Appends a record and returns its offset once it is durable.
    ///
    /// Concurrent appends are committed together in one segment. An append first waits while
    /// the appends that are not durable yet hold [`Options::max_pending_bytes`]. A record whose
    /// future is dropped after that wait may still be written. Fails with
    /// [`Error::InvalidArgument`] if the record is larger than [`MAX_RECORD_LEN`].
    ///
    /// [`Options::max_pending_bytes`]: crate::Options::max_pending_bytes
    /// [`MAX_RECORD_LEN`]: crate::MAX_RECORD_LEN
    pub async fn append(&self, record: impl Into<Bytes>) -> Result<u64> {
        let (done, result) = oneshot::channel();
        let record = record.into();
        let reserved = self.reserve(&record).await;
        self.send(Command::Append {
            record,
            reserved,
            done,
        })
        .await?;
        result.await.unwrap_or_else(|_| Err(task_stopped()))
    }

    /// Trims every record below `offset`. Trimmed segments are deleted after
    /// [`WriterConfig::deletion_grace`](crate::WriterConfig::deletion_grace).
    ///
    /// Fails with [`Error::Unavailable`] if the store kept failing. The log may or may not be
    /// trimmed then, and the writer keeps running, so the trim can simply be requested again.
    pub async fn trim_before(&self, offset: u64) -> Result<()> {
        let (done, result) = oneshot::channel();
        self.send(Command::Trim { offset, done }).await?;
        result.await.unwrap_or_else(|_| Err(task_stopped()))
    }

    /// Reserves the bytes `record` takes up in a segment. A record larger than the limit waits
    /// until no other append is pending.
    async fn reserve(&self, record: &Bytes) -> OwnedSemaphorePermit {
        let stored_len = RECORD_PREFIX_LEN.saturating_add(record.len());
        let bytes = u32::try_from(stored_len)
            .unwrap_or(u32::MAX)
            .min(self.max_pending_bytes);
        Arc::clone(&self.pending_bytes)
            .acquire_many_owned(bytes)
            .await
            .expect("the semaphore is never closed")
    }

    async fn send(&self, command: Command) -> Result<()> {
        self.commands
            .send(command)
            .await
            .map_err(|_| task_stopped())
    }
}

fn task_stopped() -> Error {
    Error::Unavailable("writer task stopped".into())
}

struct PendingAppend {
    offset: u64,
    done: oneshot::Sender<Result<u64>>,
    /// Released once the append resolves.
    _reserved: OwnedSemaphorePermit,
}

/// Background task that owns the protocol state machine and runs its requests concurrently.
struct Task {
    core: fencelog_core::Writer,
    store: Store,
    clock: Clock,
    ios: JoinSet<(IoId, IoResult)>,
    appends: VecDeque<PendingAppend>,
    trims: Vec<(u64, oneshot::Sender<Result<()>>)>,
}

impl Task {
    async fn run(mut self, mut commands: mpsc::Receiver<Command>) {
        loop {
            self.dispatch();
            let deadline = self.core.poll_timeout().map(|d| self.clock.instant(d));
            tokio::select! {
                command = commands.recv() => match command {
                    Some(command) => self.handle(command),
                    None => return,
                },
                Some(joined) = self.ios.join_next() => {
                    let (id, result) = joined.unwrap_or_else(|error| {
                        std::panic::resume_unwind(error.into_panic())
                    });
                    self.core.handle_io(id, result, self.clock.now());
                }
                () = sleep_until(deadline) => self.core.handle_timeout(self.clock.now()),
            }
        }
    }

    fn handle(&mut self, command: Command) {
        let now = self.clock.now();
        match command {
            Command::Append {
                record,
                reserved,
                done,
            } => match self.core.append(record, now) {
                Ok(offset) => self.appends.push_back(PendingAppend {
                    offset,
                    done,
                    _reserved: reserved,
                }),
                Err(error) => drop(done.send(Err(error))),
            },
            Command::Trim { offset, done } => match self.core.trim_before(offset, now) {
                Ok(()) => self.trims.push((offset, done)),
                Err(error) => drop(done.send(Err(error))),
            },
        }
    }

    fn dispatch(&mut self) {
        while let Some(request) = self.core.poll_request() {
            let store = self.store.clone();
            self.ios
                .spawn(async move { (request.id, store.execute(request.op).await) });
        }
        while let Some(event) = self.core.poll_event() {
            match event {
                WriterEvent::Durable { next_offset } => {
                    while let Some(append) = self.appends.front()
                        && append.offset < next_offset
                    {
                        let append = self.appends.pop_front().unwrap();
                        let _ = append.done.send(Ok(append.offset));
                    }
                }
                WriterEvent::Trimmed { trim_before } => {
                    let (finished, waiting) = std::mem::take(&mut self.trims)
                        .into_iter()
                        .partition(|(offset, _)| *offset <= trim_before);
                    self.trims = waiting;
                    for (_, done) in finished {
                        let _ = done.send(Ok(()));
                    }
                }
                WriterEvent::TrimFailed(error) => {
                    for (_, done) in self.trims.drain(..) {
                        let _ = done.send(Err(error.clone()));
                    }
                }
                WriterEvent::Stopped(error) => {
                    for append in self.appends.drain(..) {
                        let _ = append.done.send(Err(error.clone()));
                    }
                    for (_, done) in self.trims.drain(..) {
                        let _ = done.send(Err(error.clone()));
                    }
                }
            }
        }
    }
}
