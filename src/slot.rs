//! The one-shot link between a running task and its [`TaskHandle`](crate::TaskHandle).
//!
//! It carries the result one way and an abort request the other. A plain oneshot
//! channel can't do the second: it only tells the sender that the receiver is
//! gone, and dropping a handle must not cancel its task. Keeping both in one
//! shared cell means an abortable task still costs a single allocation.

use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use crate::error::Result;

pub(crate) struct Slot<T> {
    state: Mutex<State<T>>,
}

struct State<T> {
    result: Option<Result<T>>,
    /// The sender is gone, whether or not it left a result.
    finished: bool,
    aborted: bool,
    result_waker: Option<Waker>,
    abort_waker: Option<Waker>,
}

/// The task's end. Dropping it without sending finishes the slot empty.
pub(crate) struct Sender<T>(Arc<Slot<T>>);

/// The handle's end.
pub(crate) struct Receiver<T>(Arc<Slot<T>>);

pub(crate) fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let slot = Arc::new(Slot {
        state: Mutex::new(State {
            result: None,
            finished: false,
            aborted: false,
            result_waker: None,
            abort_waker: None,
        }),
    });
    (Sender(slot.clone()), Receiver(slot))
}

impl<T> Slot<T> {
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn poll_aborted(&self, cx: &Context<'_>) -> bool {
        let mut state = self.lock();
        if !state.aborted {
            store_waker(&mut state.abort_waker, cx);
        }
        state.aborted
    }
}

fn store_waker(slot: &mut Option<Waker>, cx: &Context<'_>) {
    match slot {
        Some(waker) if waker.will_wake(cx.waker()) => {}
        _ => *slot = Some(cx.waker().clone()),
    }
}

impl<T> Sender<T> {
    /// Stores the result; dropping `self` then wakes the handle.
    pub(crate) fn send(self, result: Result<T>) {
        self.0.lock().result = Some(result);
    }

    /// The shared slot, for [`unless_aborted`].
    pub(crate) fn slot(&self) -> &Arc<Slot<T>> {
        &self.0
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.0.lock();
            state.finished = true;
            state.result_waker.take()
        };
        // Outside the lock: waking can run arbitrary executor code.
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<T> Receiver<T> {
    pub(crate) fn is_finished(&self) -> bool {
        self.0.lock().finished
    }

    /// Asks the task to end. No effect once it has finished.
    pub(crate) fn abort(&self) {
        let waker = {
            let mut state = self.0.lock();
            state.aborted = true;
            state.abort_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<T> Future for Receiver<T> {
    /// `None` if the sender was dropped without a result.
    type Output = Option<Result<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.0.lock();
        if state.finished {
            return Poll::Ready(state.result.take());
        }
        store_waker(&mut state.result_waker, cx);
        Poll::Pending
    }
}

/// Runs `fut`, dropping it and returning `None` if the handle is aborted first.
/// Without a slot (a fire-and-forget task) nothing can abort it.
pub(crate) async fn unless_aborted<T, F: Future>(
    slot: Option<&Arc<Slot<T>>>,
    fut: F,
) -> Option<F::Output> {
    let mut fut = pin!(fut);
    poll_fn(|cx| {
        // `fut` first, so work that finishes without waiting never registers.
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        match slot {
            Some(slot) if slot.poll_aborted(cx) => Poll::Ready(None),
            _ => Poll::Pending,
        }
    })
    .await
}

/// Whether the task behind `slot` has been asked to end.
pub(crate) fn is_aborted<T>(slot: Option<&Arc<Slot<T>>>) -> bool {
    slot.is_some_and(|slot| slot.lock().aborted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use futures::executor::block_on;
    use futures::FutureExt;

    #[test]
    fn delivers_the_result() {
        let (tx, mut rx) = channel();
        assert!(!rx.is_finished());
        assert!((&mut rx).now_or_never().is_none());
        tx.send(Ok(5));
        assert!(rx.is_finished());
        assert_eq!(block_on(rx), Some(Ok(5)));
    }

    #[test]
    fn dropped_sender_finishes_empty() {
        let (tx, rx) = channel::<u8>();
        drop(tx);
        assert!(rx.is_finished());
        assert_eq!(block_on(rx), None);
    }

    #[test]
    fn abort_ends_a_pending_future_but_dropping_the_handle_does_not() {
        let (tx, rx) = channel::<u8>();
        let slot = Some(tx.slot());
        let mut waiting = Box::pin(unless_aborted(slot, std::future::pending::<()>()));
        assert!(waiting.as_mut().now_or_never().is_none());
        rx.abort();
        assert_eq!(waiting.now_or_never(), Some(None));

        let (tx, rx) = channel::<u8>();
        drop(rx);
        assert!(!is_aborted(Some(tx.slot())));
        tx.send(Err(Error::Canceled));
    }
}
