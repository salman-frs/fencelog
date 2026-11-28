use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use fencelog_core::{IoId, IoResult, ReaderConfig};
use futures_core::Stream;
use tokio::time::Sleep;

use crate::clock::Clock;
use crate::store::Store;
use crate::{Record, Result};

type IoFuture = Pin<Box<dyn Future<Output = IoResult> + Send>>;

/// A stream of records in offset order that waits for new records at the tail.
///
/// The stream ends after yielding its first error. Open a new reader to continue, for example
/// from the offset after the last record received.
pub struct Reader {
    core: fencelog_core::Reader,
    store: Store,
    clock: Clock,
    in_flight: Option<(IoId, IoFuture)>,
    sleep: Option<Pin<Box<Sleep>>>,
    ended: bool,
}

impl Reader {
    pub(crate) fn new(store: Store, start: u64, config: ReaderConfig) -> Reader {
        Reader {
            core: fencelog_core::Reader::new(start, config),
            store,
            clock: Clock::start(),
            in_flight: None,
            sleep: None,
            ended: false,
        }
    }

    fn poll_io(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.in_flight.is_none()
            && let Some(request) = self.core.poll_request()
        {
            let store = self.store.clone();
            let io: IoFuture = Box::pin(async move { store.execute(request.op).await });
            self.in_flight = Some((request.id, io));
        }
        let Some((id, io)) = &mut self.in_flight else {
            return Poll::Pending;
        };
        let result = ready!(io.as_mut().poll(cx));
        let id = *id;
        self.in_flight = None;
        self.core.handle_io(id, result, self.clock.now());
        Poll::Ready(())
    }

    fn poll_timer(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(deadline) = self.core.poll_timeout() else {
            return Poll::Pending;
        };
        let deadline = self.clock.instant(deadline);
        let sleep = self
            .sleep
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(deadline)));
        sleep.as_mut().reset(deadline);
        ready!(sleep.as_mut().poll(cx));
        self.core.handle_timeout(self.clock.now());
        Poll::Ready(())
    }
}

impl Stream for Reader {
    type Item = Result<Record>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.ended {
                return Poll::Ready(None);
            }
            if let Some(item) = this.core.poll_record() {
                this.ended = item.is_err();
                return Poll::Ready(Some(item));
            }
            if this.poll_io(cx).is_ready() || this.poll_timer(cx).is_ready() {
                continue;
            }
            return Poll::Pending;
        }
    }
}
