//! A small, runtime-agnostic cancellation token.
//!
//! A runtime-agnostic stand-in for a cancellation context, with no `std`
//! synchronization context or runtime dependency.
//! A [`CancelToken`] can be cancelled once; all clones observe the cancellation
//! and any number of tasks can `await` it. An optional [`Error`] cause is stored
//! so waiters can learn *why* cancellation happened (e.g. the pool was stopped
//! versus an explicit cancel).

use std::fmt;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use event_listener::Event;
use futures::future::{select, Either};

use crate::error::Error;
use crate::runtime::Spawner;

/// A cloneable handle to a one-shot cancellation signal.
///
/// Cloning shares the same signal: cancelling any clone cancels them all.
///
/// ```
/// use pond::CancelToken;
///
/// let token = CancelToken::new();
/// assert!(!token.is_cancelled());
///
/// let clone = token.clone();
/// token.cancel();
/// assert!(clone.is_cancelled()); // clones observe the same cancellation
/// ```
#[derive(Clone)]
pub struct CancelToken {
    inner: Arc<Inner>,
}

struct Inner {
    cancelled: AtomicBool,
    cause: Mutex<Option<Error>>,
    event: Event,
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .field("cause", &self.cause())
            .finish()
    }
}

impl CancelToken {
    /// Creates a new, un-cancelled token.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                cancelled: AtomicBool::new(false),
                cause: Mutex::new(None),
                event: Event::new(),
            }),
        }
    }

    /// Cancels the token with the default [`Error::Canceled`] cause.
    ///
    /// Subsequent calls are no-ops; the first cause to be set wins.
    pub fn cancel(&self) {
        self.cancel_with(Error::Canceled);
    }

    /// Cancels the token, recording `cause` as the reason (if not already cancelled).
    pub fn cancel_with(&self, cause: Error) {
        // Set the cause before flipping the flag so a waiter that observes
        // cancellation always sees a cause.
        {
            let mut guard = self
                .inner
                .cause
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if guard.is_none() {
                *guard = Some(cause);
            }
        }
        // ordering: `Release` publishes the cause (set above) to any thread that
        // later observes cancellation via an `Acquire` load.
        if !self.inner.cancelled.swap(true, Ordering::Release) {
            // First cancellation: wake everyone.
            self.inner.event.notify(usize::MAX);
        }
    }

    /// Returns `true` if the token has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        // ordering: `Acquire` pairs with the `Release` swap in `cancel_with` so a
        // reader that sees `true` also sees the recorded cause.
        self.inner.cancelled.load(Ordering::Acquire)
    }

    /// Returns the recorded cancellation cause, if cancelled.
    pub fn cause(&self) -> Option<Error> {
        if self.is_cancelled() {
            self.inner
                .cause
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        } else {
            None
        }
    }

    /// Cancels this token when `fut` completes.
    ///
    /// Spawns a lightweight watcher on `spawner` that awaits `fut` and then
    /// cancels. This bridges any external cancellation source into a
    /// pool/group/subpool — e.g. a `tokio_util::sync::CancellationToken`'s
    /// `cancelled()` future, a request-scoped future, or a `oneshot` receiver.
    /// The future's output (if any) is ignored.
    pub fn cancel_on<S, F>(&self, spawner: &S, fut: F)
    where
        S: Spawner,
        F: Future + Send + 'static,
        F::Output: Send,
    {
        let token = self.clone();
        spawner.spawn(Box::pin(async move {
            let _ = fut.await;
            token.cancel();
        }));
    }

    /// Cancels this token after `dur` elapses (a deadline).
    ///
    /// Uses the runtime's timer via [`Spawner::sleep`]; the watcher is spawned on
    /// `spawner`. The bundled runtime adapters all use native timers; a custom
    /// [`Spawner`] without its own `sleep` falls back to a blocking one.
    ///
    /// The watcher lives until the deadline passes, even if the token is dropped or
    /// cancelled first. [`PoolBuilder::deadline`](crate::PoolBuilder::deadline)
    /// ends with its pool instead.
    pub fn cancel_after<S>(&self, spawner: &S, dur: std::time::Duration)
    where
        S: Spawner,
    {
        let token = self.clone();
        let sleep = spawner.sleep(dur);
        spawner.spawn(Box::pin(async move {
            sleep.await;
            token.cancel();
        }));
    }

    /// Resolves once the token is cancelled. Returns immediately if already cancelled.
    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            // Register interest *before* re-checking to avoid missing a wake.
            let listener = self.inner.event.listen();
            if self.is_cancelled() {
                return;
            }
            listener.await;
        }
    }
}

/// Awaits `fut` on behalf of a background watcher that must not outlive `owner`.
/// Returns `true` if `fut` completed, or `false` once `owner` is gone (its `Drop`
/// must notify `shutdown`).
///
/// The watcher may first run after `owner` has already dropped, when the
/// notification has come and gone. Registering the listener and only then
/// checking `owner` covers both orderings.
pub(crate) async fn unless_dropped<T>(fut: impl Future, shutdown: &Event, owner: &Weak<T>) -> bool {
    let dropped = shutdown.listen();
    // ordering: pairs with the full fence in `Event::notify`, so either this load
    // sees the strong count at zero or the notify sees the listener.
    fence(Ordering::SeqCst);
    if owner.strong_count() == 0 {
        return false;
    }
    matches!(select(pin!(fut), dropped).await, Either::Left(_))
}

/// Cancels `token` when dropped, unless disarmed with [`std::mem::forget`].
///
/// Group tasks hold one while running, so both a returned error and a panic
/// (caught further out, by the pool) cancel the group as soon as they happen.
pub(crate) struct CancelOnDrop<'a>(pub(crate) &'a CancelToken);

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    #[test]
    fn starts_uncancelled() {
        let t = CancelToken::new();
        assert!(!t.is_cancelled());
        assert_eq!(t.cause(), None);
    }

    #[test]
    fn cancel_sets_flag_and_default_cause() {
        let t = CancelToken::new();
        t.cancel();
        assert!(t.is_cancelled());
        assert_eq!(t.cause(), Some(Error::Canceled));
    }

    #[test]
    fn first_cause_wins() {
        let t = CancelToken::new();
        t.cancel_with(Error::PoolStopped);
        t.cancel_with(Error::Canceled);
        assert_eq!(t.cause(), Some(Error::PoolStopped));
    }

    #[test]
    fn clone_shares_state() {
        let t = CancelToken::new();
        let t2 = t.clone();
        t.cancel_with(Error::GroupStopped);
        assert!(t2.is_cancelled());
        assert_eq!(t2.cause(), Some(Error::GroupStopped));
    }

    #[test]
    fn cancelled_returns_immediately_when_already_cancelled() {
        let t = CancelToken::new();
        t.cancel();
        block_on(t.cancelled());
    }

    #[test]
    fn cancelled_resolves_after_cancel() {
        let t = CancelToken::new();
        let t2 = t.clone();
        // Cancel, then await: the await must observe it.
        t.cancel();
        block_on(async move {
            t2.cancelled().await;
        });
    }
}
