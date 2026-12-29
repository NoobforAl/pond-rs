//! Task groups: submit many related tasks and wait for them together.
//!
//! * [`ResultTaskGroup`] collects task outputs **in submission order**.
//! * [`TryTaskGroup`] additionally short-circuits: the first failing task (a
//!   returned `Err` or a panic) cancels the remaining *queued* tasks (in-flight
//!   tasks are allowed to finish).
//!
//! A group owns its own [`CancelToken`], so cancelling a group never affects the
//! parent pool.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};

use futures::FutureExt;

use crate::cancel::{CancelOnDrop, CancelToken};
use crate::context::TaskContext;
use crate::error::{panic_message, Error};
use crate::pool::{Pool, TaskHandle};
use crate::runtime::Spawner;
use crate::sink::ResultSink;
use crate::submit::TaskSink;
use crate::subpool::Subpool;

/// What happened to a single group task once a worker reached it.
enum Outcome<V> {
    /// The task ran and produced a value.
    Done(V),
    /// The group was cancelled before this task started, so it was skipped.
    Skipped,
}

/// Error returned by [`TryTaskGroup::wait`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupError<E> {
    /// A task returned this error.
    Task(E),
    /// A task failed at the pool level (e.g. panicked or was cancelled).
    Pool(Error),
}

impl<E: fmt::Display> fmt::Display for GroupError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GroupError::Task(e) => write!(f, "task error: {e}"),
            GroupError::Pool(e) => write!(f, "{e}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for GroupError<E> {}

/// A group of tasks whose outputs are collected in submission order.
///
/// Create one with [`Pool::group`].
pub struct ResultTaskGroup<P: TaskSink, T> {
    pool: P,
    token: CancelToken,
    handles: Vec<TaskHandle<Outcome<T>>>,
}

impl<P: TaskSink, T> fmt::Debug for ResultTaskGroup<P, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResultTaskGroup")
            .field("tasks", &self.handles.len())
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl<P: TaskSink, T: Send + 'static> ResultTaskGroup<P, T> {
    pub(crate) fn new(pool: P) -> Self {
        Self::new_with_token(pool, CancelToken::new())
    }

    pub(crate) fn new_with_token(pool: P, token: CancelToken) -> Self {
        Self {
            pool,
            token,
            handles: Vec::new(),
        }
    }

    /// Submits a task to the group. Chainable.
    pub fn submit<F, Fut>(&mut self, task: F) -> &mut Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = T> + Send + 'static,
    {
        let token = self.token.clone();
        let handle = self.pool.submit(move || async move {
            if token.is_cancelled() {
                return Outcome::Skipped;
            }
            // A panic unwinds through this and cancels the group immediately.
            let on_panic = CancelOnDrop(&token);
            let value = task().await;
            std::mem::forget(on_panic);
            Outcome::Done(value)
        });
        self.handles.push(handle);
        self
    }

    /// Submits a task that receives a [`TaskContext`] bound to the group's
    /// cancel token (so it can observe group cancellation). Chainable.
    pub fn submit_ctx<F, Fut>(&mut self, task: F) -> &mut Self
    where
        F: FnOnce(TaskContext) -> Fut + Send + 'static,
        Fut: Future<Output = T> + Send + 'static,
    {
        let ctx = TaskContext::new(self.token.clone(), self.pool.task_data());
        self.submit(move || task(ctx))
    }

    /// Returns the group's [`CancelToken`].
    pub fn cancel_token(&self) -> CancelToken {
        self.token.clone()
    }

    /// Cancels the group: queued tasks are skipped; running tasks finish.
    pub fn cancel(&self) {
        self.token.cancel();
    }

    /// Waits for all tasks, returning their outputs in submission order.
    ///
    /// A panicking task cancels the group as soon as it happens, whether or not
    /// `wait` is running yet. If any task panicked, the error of the earliest one
    /// in submission order is returned. Otherwise, if the group was cancelled and
    /// any task was skipped as a result, the cancellation cause is returned: a
    /// partial `Vec` would silently no longer line up with what was submitted.
    ///
    /// # Errors
    ///
    /// The first failure or the cancellation cause, as above.
    pub async fn wait(self) -> Result<Vec<T>, Error> {
        let mut out = Vec::with_capacity(self.handles.len());
        let mut first_err: Option<Error> = None;
        let mut skipped = false;
        for handle in self.handles {
            match handle.await {
                Ok(Outcome::Done(v)) => {
                    if first_err.is_none() {
                        out.push(v);
                    }
                }
                Ok(Outcome::Skipped) => skipped = true,
                Err(e) => {
                    if first_err.is_none() {
                        self.token.cancel();
                        first_err = Some(e);
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None if skipped => Err(self.token.cause().unwrap_or(Error::Canceled)),
            None => Ok(out),
        }
    }
}

/// A group of fallible tasks that short-circuits on the first error.
///
/// Create one with [`Pool::try_group`]. [`wait`](TryTaskGroup::wait) returns the
/// collected `Ok` values in submission order, or the first error (which cancels
/// the remaining queued tasks).
///
/// ```
/// # #[tokio::main]
/// # async fn main() {
/// use pond::{GroupError, Pool};
///
/// let pool = Pool::builder().max_concurrency(4).build();
/// let mut group = pool.try_group::<i32, String>();
/// for i in 0..5 {
///     group.submit(move || async move {
///         if i == 3 { Err(format!("task {i} failed")) } else { Ok(i) }
///     });
/// }
/// match group.wait().await {
///     Ok(values) => unreachable!("task 3 fails: {values:?}"),
///     Err(GroupError::Task(e)) => assert_eq!(e, "task 3 failed"),
///     Err(GroupError::Pool(e)) => panic!("unexpected pool error: {e}"),
/// }
/// # }
/// ```
pub struct TryTaskGroup<P: TaskSink, T, E> {
    pool: P,
    token: CancelToken,
    #[allow(clippy::type_complexity)]
    handles: Vec<TaskHandle<Outcome<Result<T, E>>>>,
}

impl<P: TaskSink, T, E> fmt::Debug for TryTaskGroup<P, T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TryTaskGroup")
            .field("tasks", &self.handles.len())
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl<P: TaskSink, T: Send + 'static, E: Send + 'static> TryTaskGroup<P, T, E> {
    pub(crate) fn new(pool: P) -> Self {
        Self::new_with_token(pool, CancelToken::new())
    }

    pub(crate) fn new_with_token(pool: P, token: CancelToken) -> Self {
        Self {
            pool,
            token,
            handles: Vec::new(),
        }
    }

    /// Submits a fallible task to the group. Chainable.
    pub fn submit<F, Fut>(&mut self, task: F) -> &mut Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        let token = self.token.clone();
        let handle = self.pool.submit(move || async move {
            if token.is_cancelled() {
                return Outcome::Skipped;
            }
            // Cancels the group immediately on a returned `Err` or a panic.
            let on_failure = CancelOnDrop(&token);
            let result = task().await;
            if result.is_ok() {
                std::mem::forget(on_failure);
            }
            Outcome::Done(result)
        });
        self.handles.push(handle);
        self
    }

    /// Submits a fallible task that receives a [`TaskContext`] bound to the
    /// group's cancel token. Chainable.
    pub fn submit_ctx<F, Fut>(&mut self, task: F) -> &mut Self
    where
        F: FnOnce(TaskContext) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        let ctx = TaskContext::new(self.token.clone(), self.pool.task_data());
        self.submit(move || task(ctx))
    }

    /// Returns the group's [`CancelToken`].
    pub fn cancel_token(&self) -> CancelToken {
        self.token.clone()
    }

    /// Cancels the group: queued tasks are skipped; running tasks finish.
    pub fn cancel(&self) {
        self.token.cancel();
    }

    /// Waits for all tasks to finish or be skipped, and returns their outputs in
    /// submission order.
    ///
    /// A failing task cancels the remaining queued tasks as soon as it fails,
    /// whether or not `wait` is running yet. If any task failed, the error of the
    /// earliest one in submission order is returned. Otherwise, if the group was
    /// cancelled and any task was skipped as a result, the cancellation cause is
    /// returned as [`GroupError::Pool`].
    ///
    /// # Errors
    ///
    /// The first failure or the cancellation cause, as above.
    pub async fn wait(self) -> Result<Vec<T>, GroupError<E>> {
        let mut out = Vec::with_capacity(self.handles.len());
        let mut first_err: Option<GroupError<E>> = None;
        let mut skipped = false;
        for handle in self.handles {
            match handle.await {
                Ok(Outcome::Done(Ok(v))) => {
                    if first_err.is_none() {
                        out.push(v);
                    }
                }
                Ok(Outcome::Done(Err(e))) => {
                    if first_err.is_none() {
                        self.token.cancel();
                        first_err = Some(GroupError::Task(e));
                    }
                }
                Ok(Outcome::Skipped) => skipped = true,
                Err(pe) => {
                    if first_err.is_none() {
                        self.token.cancel();
                        first_err = Some(GroupError::Pool(pe));
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None if skipped => Err(GroupError::Pool(
                self.token.cause().unwrap_or(Error::Canceled),
            )),
            None => Ok(out),
        }
    }
}

/// Builder for a [`ResultTaskGroup`] with a concurrency cap and/or an external
/// cancel token.
///
/// A capped group runs on a dedicated [`Subpool`] of the parent pool, so it can
/// only use up to `max_concurrency` of the parent's workers — e.g. on a pool of
/// 100, `max_concurrency(10)` leaves 90 workers for everything else.
#[must_use = "a builder does nothing until `build` is called"]
pub struct GroupBuilder<S: Spawner, T> {
    parent: Pool<S>,
    max_concurrency: usize,
    cancel_token: Option<CancelToken>,
    _marker: PhantomData<fn() -> T>,
}

impl<S: Spawner, T> fmt::Debug for GroupBuilder<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupBuilder")
            .field("max_concurrency", &self.max_concurrency)
            .field("cancel_token", &self.cancel_token)
            .field("parent", &self.parent)
            .finish_non_exhaustive()
    }
}

impl<S: Spawner, T: Send + 'static> GroupBuilder<S, T> {
    pub(crate) fn new(parent: Pool<S>) -> Self {
        Self {
            parent,
            max_concurrency: 0,
            cancel_token: None,
            _marker: PhantomData,
        }
    }

    /// Caps how many of the group's tasks may run at once (`0` = inherit the
    /// parent's limit).
    pub fn max_concurrency(mut self, max: usize) -> Self {
        self.max_concurrency = max;
        self
    }

    /// Uses an external [`CancelToken`] for the group (e.g. to tie it to a
    /// request context). The analogue of Go pond's `NewGroupContext`.
    pub fn cancel_token(mut self, token: CancelToken) -> Self {
        self.cancel_token = Some(token);
        self
    }

    /// Builds the group.
    #[must_use]
    pub fn build(self) -> ResultTaskGroup<Subpool<S>, T> {
        let sub = Subpool::from_parts(
            self.parent,
            self.max_concurrency,
            usize::MAX,
            CancelToken::new(),
        );
        let token = self.cancel_token.unwrap_or_default();
        ResultTaskGroup::new_with_token(sub, token)
    }

    /// Builds a streaming group: instead of collecting results to await with
    /// `wait()`, each task's `T` is pushed to `sink` as it completes. Use this
    /// when you'd rather receive results on a channel than hold a `Vec`.
    pub fn result_channel<K>(self, sink: K) -> StreamGroup<S, T>
    where
        K: ResultSink<T>,
    {
        let token = self.cancel_token.unwrap_or_default();
        let sub = Subpool::from_parts(self.parent, self.max_concurrency, usize::MAX, token);
        StreamGroup::new(sub, Arc::new(sink))
    }
}

/// Builder for a [`TryTaskGroup`] with a concurrency cap and/or an external
/// cancel token. See [`GroupBuilder`].
#[must_use = "a builder does nothing until `build` is called"]
pub struct TryGroupBuilder<S: Spawner, T, E> {
    parent: Pool<S>,
    max_concurrency: usize,
    cancel_token: Option<CancelToken>,
    _marker: PhantomData<fn() -> (T, E)>,
}

impl<S: Spawner, T, E> fmt::Debug for TryGroupBuilder<S, T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TryGroupBuilder")
            .field("max_concurrency", &self.max_concurrency)
            .field("cancel_token", &self.cancel_token)
            .field("parent", &self.parent)
            .finish_non_exhaustive()
    }
}

impl<S: Spawner, T: Send + 'static, E: Send + 'static> TryGroupBuilder<S, T, E> {
    pub(crate) fn new(parent: Pool<S>) -> Self {
        Self {
            parent,
            max_concurrency: 0,
            cancel_token: None,
            _marker: PhantomData,
        }
    }

    /// Caps how many of the group's tasks may run at once (`0` = inherit).
    pub fn max_concurrency(mut self, max: usize) -> Self {
        self.max_concurrency = max;
        self
    }

    /// Uses an external [`CancelToken`] for the group.
    pub fn cancel_token(mut self, token: CancelToken) -> Self {
        self.cancel_token = Some(token);
        self
    }

    /// Builds the group.
    #[must_use]
    pub fn build(self) -> TryTaskGroup<Subpool<S>, T, E> {
        let sub = Subpool::from_parts(
            self.parent,
            self.max_concurrency,
            usize::MAX,
            CancelToken::new(),
        );
        let token = self.cancel_token.unwrap_or_default();
        TryTaskGroup::new_with_token(sub, token)
    }

    /// Builds a streaming group that pushes each task's `Result<T, E>` to `sink`
    /// as it completes (both successes and errors flow through the channel).
    pub fn result_channel<K>(self, sink: K) -> StreamGroup<S, Result<T, E>>
    where
        K: ResultSink<Result<T, E>>,
    {
        let token = self.cancel_token.unwrap_or_default();
        let sub = Subpool::from_parts(self.parent, self.max_concurrency, usize::MAX, token);
        StreamGroup::new(sub, Arc::new(sink))
    }
}

/// A streaming task group created by
/// [`GroupBuilder::result_channel`] / [`TryGroupBuilder::result_channel`].
///
/// Tasks run on a concurrency-capped subpool and each result is pushed to the
/// configured [`ResultSink`] as it finishes; [`wait`](StreamGroup::wait) just
/// awaits completion (the results are already on your channel).
pub struct StreamGroup<S: Spawner, V> {
    sub: Subpool<S>,
    sink: Arc<dyn ResultSink<V>>,
    failures: Arc<Mutex<StreamFailures>>,
}

/// What went wrong in a [`StreamGroup`], for `wait` to report.
#[derive(Default)]
struct StreamFailures {
    first_panic: Option<Error>,
    /// Some task never ran to completion: rejected, cancelled or abandoned.
    unfinished: bool,
}

/// Travels with one stream task and records how it failed, if it did. Dropped
/// unfinished, it marks the task as never completed, whoever discarded it.
struct StreamReport {
    failures: Arc<Mutex<StreamFailures>>,
    finished: bool,
}

impl StreamReport {
    fn finish(mut self, panic: Option<Error>) {
        self.finished = true;
        if let Some(panic) = panic {
            let mut failures = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
            failures.first_panic.get_or_insert(panic);
        }
    }
}

impl Drop for StreamReport {
    fn drop(&mut self) {
        if !self.finished {
            self.failures
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .unfinished = true;
        }
    }
}

impl<S: Spawner, V> fmt::Debug for StreamGroup<S, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamGroup")
            .field("subpool", &self.sub)
            .finish_non_exhaustive()
    }
}

impl<S: Spawner, V: Send + 'static> StreamGroup<S, V> {
    fn new(sub: Subpool<S>, sink: Arc<dyn ResultSink<V>>) -> Self {
        Self {
            sub,
            sink,
            failures: Arc::default(),
        }
    }

    /// Submits a task; its output is streamed to the sink on completion.
    pub fn submit<F, Fut>(&self, task: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = V> + Send + 'static,
    {
        let sink = self.sink.clone();
        // Fire-and-forget: the result goes to the sink, not a handle.
        let report = StreamReport {
            failures: self.failures.clone(),
            finished: false,
        };
        self.sub.spawn(move || async move {
            let run = async move {
                let value = task().await;
                sink.send(value);
            };
            // Caught here rather than by the subpool, to keep the message.
            let panic = AssertUnwindSafe(run).catch_unwind().await.err();
            report.finish(panic.map(|p| Error::Panicked(panic_message(&*p))));
        });
    }

    /// Awaits completion of all submitted tasks. Results were delivered to the
    /// sink as they finished. After this the group accepts no more tasks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Panicked`] if a task panicked (the first to do so).
    /// Otherwise, if any task never completed because the group was cancelled or
    /// the pool stopped, returns that reason: the results on the sink are then
    /// incomplete. A panic doesn't cancel the rest of the group.
    pub async fn wait(self) -> crate::error::Result<()> {
        self.sub.stop_and_wait().await;
        let mut failures = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        match failures.first_panic.take() {
            Some(panic) => Err(panic),
            None if failures.unfinished => Err(self.sub.stop_error()),
            None => Ok(()),
        }
    }

    /// Cancels the group: queued tasks are abandoned, running ones finish.
    pub fn cancel(&self) {
        self.sub.cancel();
    }
}
