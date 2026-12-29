#![allow(missing_docs)]
//! Task handles: `is_finished`, `abort`, timeouts, and the blocking pool's
//! non-consuming waits. Also schedules that must not overlap, which rely on them.

#[cfg(feature = "runtime-tokio")]
mod asynchronous {
    use std::future::pending;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;
    use std::time::Duration;

    use pond::{Error, Overlap, Pool};
    use tokio::sync::Notify;
    use tokio::time::sleep;

    struct SetOnDrop(Arc<AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }

    #[tokio::test]
    async fn is_finished_tracks_the_task() {
        let pool = Pool::builder().max_concurrency(1).build();
        let go = Arc::new(Notify::new());
        let g = go.clone();
        let handle = pool.submit(move || async move { g.notified().await });
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());
        go.notify_one();
        pool.stop_and_wait().await;
        assert!(handle.is_finished());
        assert_eq!(handle.await, Ok(()));
        // A rejected submission is finished from the start.
        assert!(pool.submit(|| async {}).is_finished());
    }

    #[tokio::test]
    async fn abort_drops_a_running_task_and_frees_its_worker() {
        let pool = Pool::builder().max_concurrency(1).build();
        let started = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let (s, guard) = (started.clone(), SetOnDrop(dropped.clone()));
        let handle = pool.submit(move || async move {
            let _guard = guard;
            s.notify_one();
            pending::<()>().await;
        });
        started.notified().await;
        handle.abort();
        assert_eq!(handle.await, Err(Error::Canceled));
        assert!(dropped.load(SeqCst), "dropped before the handle resolves");
        assert_eq!(pool.submit(|| async { 1 }).await, Ok(1));
        pool.stop_and_wait().await;
    }

    #[tokio::test]
    async fn abort_skips_a_queued_task_and_frees_its_queue_place() {
        let pool = Pool::builder().max_concurrency(1).queue_size(1).build();
        let go = Arc::new(Notify::new());
        let g = go.clone();
        let running = pool.submit(move || async move { g.notified().await });
        tokio::task::yield_now().await;
        let ran = Arc::new(AtomicBool::new(false));
        let r = ran.clone();
        let queued = pool.submit(move || async move { r.store(true, SeqCst) });
        assert_eq!(pool.submit(|| async {}).await, Err(Error::QueueFull));

        queued.abort();
        // Resolves while the only worker is still busy.
        assert_eq!(queued.await, Err(Error::Canceled));
        let next = pool.submit(|| async { 2 });
        go.notify_one();
        assert_eq!(running.await, Ok(()));
        assert_eq!(next.await, Ok(2));
        assert!(!ran.load(SeqCst));
    }

    #[tokio::test]
    async fn abort_after_the_end_keeps_the_result_and_dropping_never_aborts() {
        let pool = Pool::builder().max_concurrency(1).build();
        let done = pool.submit(|| async { 5 });
        while !done.is_finished() {
            tokio::task::yield_now().await;
        }
        done.abort();
        assert_eq!(done.await, Ok(5));

        let ran = Arc::new(AtomicBool::new(false));
        let r = ran.clone();
        drop(pool.submit(move || async move {
            tokio::task::yield_now().await;
            r.store(true, SeqCst);
        }));
        pool.stop_and_wait().await;
        assert!(ran.load(SeqCst));
    }

    #[tokio::test]
    async fn abort_works_at_every_stage_of_a_subpool_task() {
        let pool = Pool::builder().max_concurrency(1).build();
        let sub = pool.subpool(1);
        // Running.
        let started = Arc::new(Notify::new());
        let s = started.clone();
        let handle = sub.submit(move || async move {
            s.notify_one();
            pending::<()>().await;
        });
        started.notified().await;
        // Queued behind it in the subpool.
        let queued = sub.submit(|| async {});
        queued.abort();
        assert_eq!(queued.await, Err(Error::Canceled));
        handle.abort();
        assert_eq!(handle.await, Err(Error::Canceled));

        // Holding the subpool's permit, waiting for a busy parent.
        let go = Arc::new(Notify::new());
        let g = go.clone();
        let busy = pool.submit(move || async move { g.notified().await });
        tokio::task::yield_now().await;
        let waiting = sub.submit(|| async {});
        tokio::task::yield_now().await;
        waiting.abort();
        assert_eq!(waiting.await, Err(Error::Canceled));
        go.notify_one();
        assert_eq!(busy.await, Ok(()));

        assert_eq!(sub.submit(|| async { 3 }).await, Ok(3));
        sub.stop_and_wait().await;
        pool.stop_and_wait().await;
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_covers_running_time_only() {
        let limit = Duration::from_secs(1);
        let pool = Pool::builder().max_concurrency(1).build();
        let sub = pool.subpool(1);

        let slow = pool.submit_with_timeout(limit, || sleep(Duration::from_secs(60)));
        // Queued behind `slow` for its full second, then runs well within its own.
        let queued = pool.submit_with_timeout(limit, || async {
            sleep(Duration::from_millis(500)).await;
            4
        });
        assert_eq!(slow.await, Err(Error::TimedOut));
        assert_eq!(queued.await, Ok(4));

        assert_eq!(
            sub.submit_with_timeout(limit, pending::<()>).await,
            Err(Error::TimedOut)
        );
        let panicked = pool.submit_with_timeout(limit, || async { panic!("boom") });
        let panicked: pond::Result<()> = panicked.await;
        assert_eq!(panicked, Err(Error::Panicked("boom".into())));
        pool.stop_and_wait().await;
    }

    #[tokio::test(start_paused = true)]
    async fn skipping_schedule_never_overlaps() {
        for (overlap, expected_peak) in [(Overlap::Skip, 1), (Overlap::Allow, 3)] {
            let pool = Pool::builder().build();
            let live = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let runs = Arc::new(AtomicUsize::new(0));
            let (l, p, r) = (live.clone(), peak.clone(), runs.clone());
            let task = pool.schedule_every_with(Duration::from_millis(100), overlap, move || {
                let (l, p, r) = (l.clone(), p.clone(), r.clone());
                async move {
                    r.fetch_add(1, SeqCst);
                    p.fetch_max(l.fetch_add(1, SeqCst) + 1, SeqCst);
                    sleep(Duration::from_millis(250)).await;
                    l.fetch_sub(1, SeqCst);
                }
            });
            sleep(Duration::from_secs(2)).await;
            task.stop();
            pool.stop_and_wait().await;
            assert_eq!(peak.load(SeqCst), expected_peak, "{overlap:?}");
            assert!(runs.load(SeqCst) >= 5, "kept firing after a skip");
        }
    }

    #[tokio::test]
    async fn pools_and_handles_are_debug() {
        let pool = Pool::builder().pool_name("db").max_concurrency(3).build();
        let text = format!("{pool:?}");
        assert!(text.contains("db") && text.contains('3'), "{text}");
        // `T` needs no `Debug` of its own.
        struct Opaque;
        let handle = pool.submit(|| async { Opaque });
        assert!(format!("{handle:?}").contains("TaskHandle"));
    }
}

#[cfg(feature = "blocking")]
mod blocking {
    use std::sync::mpsc;
    use std::time::Duration;

    use pond::blocking::Pool;
    use pond::Error;

    #[test]
    fn waits_without_consuming_the_handle() {
        let pool = Pool::new(1);
        let (go, gate) = mpsc::channel::<()>();
        let mut handle = pool.submit(move || {
            let _ = gate.recv();
            9
        });
        assert!(!handle.is_finished());
        assert_eq!(handle.try_wait(), None);
        assert_eq!(handle.wait_timeout(Duration::from_millis(20)), None);
        go.send(()).unwrap();
        assert_eq!(handle.wait_timeout(Duration::from_secs(10)), Some(Ok(9)));
        assert!(handle.is_finished());
        assert_eq!(handle.try_wait(), None, "handed over once");
        pool.stop_and_wait();

        let mut rejected = pool.submit(|| 1);
        assert_eq!(rejected.try_wait(), Some(Err(Error::PoolStopped)));
    }

    #[test]
    fn unrecovered_panic_still_finishes_the_handle() {
        let pool = Pool::builder()
            .max_concurrency(1)
            .panic_recovery(false)
            .build();
        let mut handle = pool.submit(|| panic!("expected in test output"));
        let result: Option<pond::Result<()>> = handle.wait_timeout(Duration::from_secs(10));
        assert_eq!(result, Some(Err(Error::Canceled)));
        pool.stop_and_wait();
    }
}
