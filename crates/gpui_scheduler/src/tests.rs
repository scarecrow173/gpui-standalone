use super::*;
use futures::{
    FutureExt,
    channel::{mpsc, oneshot},
    executor::block_on,
    future,
    sink::SinkExt,
    stream::{FuturesUnordered, StreamExt},
};
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashSet},
    mem,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Waker},
};

#[test]
#[allow(deprecated)]
fn realtime_priority_stays_on_the_test_scheduler() {
    TestRuntime::once(async |scheduler| {
        let task = scheduler
            .background()
            .spawn_with_priority(Priority::RealtimeAudio, async {
                std::cell::Cell::new(std::thread::current().id())
            });
        assert_eq!(scheduler.pending_task_counts(), (1, 0));
        assert_eq!(task.await.get(), std::thread::current().id());
    });
}

#[test]
fn test_foreground_executor_spawn() {
    let result = TestRuntime::once(async |scheduler| {
        let task = scheduler.foreground().spawn(async move { 42 });
        task.await
    });
    assert_eq!(result, 42);
}

#[test]
fn test_send_local_executor_worker_submission_and_wakeup() {
    let scheduler = TestRuntime::new(TestSchedulerConfig::default())
        .scheduler()
        .clone();
    let dispatch_thread = std::thread::current().id();
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler, move |_| {
        notify.send(()).ok();
    });
    let executor = session.executor();
    let executor = Arc::new(executor.to_send());
    let (waker_sender, waker_receiver) = flume::bounded::<Waker>(1);
    let (result_sender, result_receiver) = flume::bounded(1);
    let timeout = Duration::from_secs(5);

    let worker = std::thread::spawn({
        move || {
            assert_ne!(std::thread::current().id(), dispatch_thread);
            let mut polls = 0;
            let task = executor.spawn(future::poll_fn(move |cx| {
                assert_eq!(std::thread::current().id(), dispatch_thread);
                polls += 1;
                if polls == 1 {
                    waker_sender
                        .send(cx.waker().clone())
                        .expect("worker dropped");
                    Poll::Pending
                } else {
                    assert_eq!(polls, 2);
                    Poll::Ready(std::cell::Cell::new(42))
                }
            }));
            waker_receiver
                .recv_timeout(timeout)
                .expect("task was not polled")
                .wake();
            result_sender
                .send(block_on(task).get())
                .expect("result receiver dropped");
        }
    });

    for _ in 0..2 {
        turns
            .recv_timeout(timeout)
            .expect("task did not request a turn");
        session.turn();
    }
    assert_eq!(
        result_receiver
            .recv_timeout(timeout)
            .expect("task did not complete"),
        42
    );
    worker.join().expect("worker panicked");
}

#[test]
fn test_send_local_executor_keeps_session_open_without_retaining_scheduler() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let weak_scheduler = Arc::downgrade(scheduler.scheduler());
    let executor = scheduler.foreground();
    let send_executor = executor.to_send();
    let executor_clone = send_executor.clone();
    drop(send_executor);
    drop(executor);
    drop(scheduler);

    let task = std::thread::spawn(move || {
        let task = executor_clone.spawn(async { 42 });
        (executor_clone, task)
    })
    .join()
    .expect("worker panicked");
    let (executor, task) = task;
    runtime.driver().run();
    assert_eq!(block_on(task), 42);
    drop(runtime);
    assert!(weak_scheduler.upgrade().is_none());
    assert_eq!(
        executor.spawn(async { 7 }).fallible().now_or_never(),
        Some(None)
    );
}

#[test]
fn test_background_executor_spawn() {
    TestRuntime::once(async |scheduler| {
        let task = scheduler.background().spawn(async move { 42 });
        let result = task.await;
        assert_eq!(result, 42);
    });
}

#[test]
fn test_background_executor_spawn_blocking() {
    TestRuntime::many(20, async |scheduler| {
        let caller = std::thread::current().id();
        let (send, receive) = std::sync::mpsc::channel();
        let task = scheduler.background().spawn_blocking(move || {
            assert_eq!(std::thread::current().id(), caller);
            receive.try_recv().unwrap()
        });
        send.send(42).unwrap();
        assert_eq!(task.await, 42);
    });
}

#[test]
fn spawn_blocking_cancelled_before_start() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let task = scheduler.background().spawn_blocking(|| {
        panic!("cancelled work must not start");
    });
    drop(task);
    scheduler.run();
}

#[test]
fn dedicated_executor_submits_each_task_directly_to_its_session() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver().clone();
    let dedicated = scheduler.background().dedicated().executor();
    assert_eq!(scheduler.pending_task_counts(), (0, 0));
    let first = dedicated.spawn(async { 1 });
    let second = dedicated.spawn(async { 2 });
    assert_eq!(scheduler.pending_task_counts(), (2, 0));
    assert!(scheduler.tick());
    assert_eq!(first.now_or_never(), Some(1));
    assert!(!second.is_ready());
    scheduler.run();
    assert_eq!(second.now_or_never(), Some(2));
}

#[test]
#[expect(deprecated, reason = "covers the aliases kept for one release")]
fn deprecated_dedicated_aliases_start_dedicated_sessions() {
    let runtime = TestRuntime::new(Default::default());
    let driver = runtime.driver().clone();
    let foreground = driver.foreground();
    let foreground_session = foreground.session_id();

    let dedicated = DedicatedExecutor::new(&driver.background());
    let from_handle = dedicated.spawn(async { 1 });
    let from_local = foreground.spawn_dedicated(|local| async move { local.session_id() });
    driver.run();

    assert_eq!(from_handle.now_or_never(), Some(1));
    let dedicated_session = from_local.now_or_never().unwrap();
    assert_ne!(dedicated_session, foreground_session);
}

#[test]
fn detached_submission_is_not_destroyed_inside_wake_or_executor_drop() {
    struct Unregister {
        lock: Arc<std::sync::Mutex<()>>,
        result: std::sync::mpsc::Sender<bool>,
    }

    impl Drop for Unregister {
        fn drop(&mut self) {
            self.result.send(self.lock.try_lock().is_ok()).unwrap();
        }
    }

    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver().clone();
    let dedicated = scheduler.background().dedicated().executor();
    let lock = Arc::new(std::sync::Mutex::new(()));
    let (result, cleanup) = std::sync::mpsc::channel();
    let unregister = Unregister {
        lock: lock.clone(),
        result,
    };
    let (wake, wait) = oneshot::channel::<()>();
    dedicated
        .spawn(async move {
            let _unregister = unregister;
            wait.await.unwrap();
        })
        .detach();
    scheduler.run();
    {
        let _guard = lock.lock().unwrap();
        drop(dedicated);
        wake.send(()).unwrap();
    }
    scheduler.run();
    assert!(cleanup.try_recv().unwrap(), "cleanup ran too early");
}

#[test]
fn late_dedicated_wake_does_not_offload_nested_local_cancellation() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver().clone();
    let dedicated = scheduler.background().dedicated().executor();
    let (wake, wait) = oneshot::channel::<()>();
    let (notify, dropped) = std::sync::mpsc::channel();
    let root = scheduler.background().spawn_dedicated(move |_| async move {
        let value = Rc::new(42);
        let _guard = std::mem::DropGuard::new(notify, |tx| {
            let _ = tx.send(std::thread::current().id());
        });
        future::pending::<()>().await;
        *value
    });
    dedicated
        .spawn(async move {
            let _root = root;
            let _ = wait.await;
        })
        .detach();
    scheduler.run();
    runtime.finish();
    drop(scheduler);
    let _ = wake.send(());
    assert_eq!(dropped.try_recv().unwrap(), std::thread::current().id());
}

/// Runs a custom session's pending turns.
fn run_turns(session: &LocalSession, turns: &flume::Receiver<()>) {
    for () in turns.try_iter() {
        session.turn();
    }
}

fn custom_session() -> (DedicatedExecutor, LocalSession, flume::Receiver<()>) {
    let (notify, turns) = flume::unbounded();
    let scheduler = TestRuntime::new(Default::default()).scheduler().clone();
    let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler, move |_| {
        notify.send(()).ok();
    });
    (dedicated, seed.start(), turns)
}

#[test]
fn stale_wakers_do_not_keep_a_session_running() {
    let (dedicated, session, turns) = custom_session();
    let (tx, rx) = oneshot::channel();
    let mut tx = Some(tx);
    let task = dedicated.spawn(future::poll_fn(move |cx| {
        tx.take().unwrap().send(cx.waker().clone()).unwrap();
        Poll::<()>::Pending
    }));
    run_turns(&session, &turns);
    let stale = rx.now_or_never().unwrap().unwrap();
    drop(dedicated);
    assert!(!session.is_finished());
    run_turns(&session, &turns);
    assert!(session.is_finished());
    assert_eq!(task.fallible().now_or_never(), Some(None));
    // Even though the waker is still alive.
    assert!(turns.is_disconnected());
    stale.wake();
}

#[test]
fn unreachable_detached_submission_releases_its_executor() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver().clone();
    let dedicated = Arc::new(scheduler.background().dedicated().executor());
    let weak = Arc::downgrade(&dedicated);
    let captured = dedicated.clone();
    dedicated
        .spawn(async move {
            let _keep_alive = captured;
            future::pending::<()>().await;
        })
        .detach();
    scheduler.run();
    drop(dedicated);
    assert!(weak.upgrade().is_none());
}

#[test]
#[should_panic(expected = "dedicated root")]
fn detached_dedicated_root_panics_fail_the_test() {
    TestRuntime::once(async |scheduler| {
        scheduler
            .background()
            .spawn_dedicated(|_| async {
                panic!("dedicated root");
            })
            .detach();
    });
}

#[test]
#[should_panic(expected = "detached submission")]
fn detached_dedicated_submission_panics_fail_the_test() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver();
    let dedicated = scheduler.background().dedicated().executor();
    dedicated
        .spawn(async { panic!("detached submission") })
        .detach();
    scheduler.run();
}

#[test]
#[should_panic(expected = "unobserved submission")]
fn simulated_dedicated_panics_fail_before_late_detach() {
    TestRuntime::once(async |scheduler| {
        let dedicated = scheduler.background().dedicated().executor();
        let task = dedicated.spawn(async { panic!("unobserved submission") });
        scheduler.run();
        task.detach();
    });
}

#[test]
fn custom_dedicated_queue_propagates_panics_to_the_awaiter() {
    let (dedicated, session, turns) = custom_session();
    let failed = dedicated.spawn(async { panic!("failed submission") });
    let next = dedicated.spawn(async { 42 });
    run_turns(&session, &turns);
    assert_eq!(next.now_or_never(), Some(42));
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| failed.now_or_never()))
        .unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"failed submission"));
}

struct RecordDrop<T: Copy>(T, Arc<parking_lot::Mutex<Vec<T>>>);

impl<T: Copy> Drop for RecordDrop<T> {
    fn drop(&mut self) {
        self.1.lock().push(self.0);
    }
}

#[test]
fn dropping_a_dedicated_executor_cancels_its_tasks() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver();
    let (custom, session, turns) = custom_session();
    for dedicated in [scheduler.background().dedicated().executor(), custom] {
        let run = || {
            scheduler.run();
            run_turns(&session, &turns);
        };
        let drops = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let record = |name| RecordDrop(name, drops.clone());

        let finished = dedicated.spawn(async { 42 });
        let mut wakes = Vec::new();
        let mut park = |name| {
            let (wake, woken) = oneshot::channel::<()>();
            wakes.push(wake);
            let record = record(name);
            dedicated.spawn(async move {
                woken.await.ok();
                drop(record);
            })
        };
        let parked = park("parked");
        park("parked, detached").detach();
        run();

        let polled = Arc::new(AtomicBool::new(false));
        let enqueue = |name| {
            let (polled, record) = (polled.clone(), record(name));
            dedicated.spawn(async move {
                polled.store(true, SeqCst);
                drop(record);
            })
        };
        let queued = enqueue("queued");
        enqueue("queued, detached").detach();

        drop(dedicated);
        assert!(drops.lock().is_empty());
        for wake in wakes {
            wake.send(()).ok();
        }
        run();
        let mut dropped = mem::take(&mut *drops.lock());
        dropped.sort();
        assert_eq!(
            dropped,
            ["parked", "parked, detached", "queued", "queued, detached"]
        );
        assert!(!polled.load(SeqCst));
        assert_eq!(finished.now_or_never(), Some(42));
        for task in [parked, queued] {
            assert_eq!(task.fallible().now_or_never(), Some(None));
        }
    }
    assert!(session.is_finished());
}

#[test]
fn dropping_a_dedicated_executor_cancels_its_tasks_in_a_fixed_order() {
    let run = || {
        let runtime = TestRuntime::new(TestSchedulerConfig::with_seed(7));
        let scheduler = runtime.driver();
        let dedicated = scheduler.background().dedicated().executor();
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut wakes = Vec::new();
        for ix in 0..50 {
            let (wake, woken) = oneshot::channel::<()>();
            wakes.push(Some(wake));
            let record = RecordDrop(ix, order.clone());
            dedicated
                .spawn(async move {
                    woken.await.ok();
                    drop(record);
                })
                .detach();
        }
        scheduler.run();
        // Finish some tasks, which reorders the remaining entries.
        for wake in wakes.iter_mut().step_by(3) {
            wake.take().unwrap().send(()).unwrap();
        }
        scheduler.run();
        drop(dedicated);
        scheduler.run();
        mem::take(&mut *order.lock())
    };
    let first = run();
    assert_eq!(first.len(), 50);
    assert_eq!(first, run());
}

#[test]
fn dedicated_task_that_drops_its_executor_is_cancelled_after_the_current_poll() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver();
    let dedicated = scheduler.background().dedicated().executor();
    let (sender, receiver) = oneshot::channel::<DedicatedExecutor>();
    let (reached, events) = std::sync::mpsc::channel();
    let (_wake, woken) = oneshot::channel::<()>();
    let task = dedicated.spawn(async move {
        drop(receiver.await.unwrap());
        reached.send(()).unwrap();
        woken.await.ok();
    });
    sender.send(dedicated).ok().unwrap();
    scheduler.run();
    assert_eq!(events.try_recv(), Ok(()));
    assert_eq!(
        events.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected)
    );
    assert_eq!(task.fallible().now_or_never(), Some(None));
}

#[test]
fn test_dedicated_executor_spawn() {
    TestRuntime::once(async |scheduler| {
        let dedicated = scheduler.background().dedicated().executor();
        let task = dedicated.spawn(async move { 42 });
        assert_eq!(task.await, 42);
    });
}

#[test]
fn cancelling_a_parked_dedicated_root_does_not_retain_the_test_scheduler() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler = runtime.driver().clone();
    let weak = Arc::downgrade(scheduler.scheduler());
    let task = scheduler.background().spawn_dedicated(|_| async {
        let value = Rc::new(42);
        future::pending::<()>().await;
        *value
    });
    scheduler.run();
    drop(task);
    drop(scheduler);
    drop(runtime);
    assert!(weak.upgrade().is_none());
}

#[test]
fn unpolled_dedicated_roots_do_not_retain_the_test_scheduler() {
    let runtime = TestRuntime::new(Default::default());
    let weak = Arc::downgrade(runtime.scheduler());
    let background = runtime.driver().background();
    let run = || async { panic!("cancelled work must not start") };
    background.spawn_dedicated(move |_| run()).detach();
    drop(runtime);
    background.spawn_dedicated(move |_| run()).detach();
    drop(background);
    assert!(weak.upgrade().is_none());
}

#[test]
fn test_scheduler_drops_with_stalled_detached_foreground_task() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let weak_scheduler = Arc::downgrade(scheduler.scheduler());
    let (sender, receiver) = oneshot::channel::<()>();

    scheduler
        .foreground()
        .spawn(async move {
            receiver.await.ok();
        })
        .detach();
    scheduler.run();

    drop(scheduler);
    drop(runtime);
    assert!(weak_scheduler.upgrade().is_none());
    drop(sender);
}

#[test]
fn test_scheduler_drops_with_stalled_detached_background_task() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let weak_scheduler = Arc::downgrade(scheduler.scheduler());
    let (sender, receiver) = oneshot::channel::<()>();

    scheduler
        .background()
        .spawn(async move {
            receiver.await.ok();
        })
        .detach();
    scheduler.run();

    drop(scheduler);
    drop(runtime);
    assert!(weak_scheduler.upgrade().is_none());
    drop(sender);
}

#[test]
fn test_foreground_ordering() {
    let mut traces = HashSet::new();

    TestRuntime::many(if cfg!(miri) { 5 } else { 100 }, async |scheduler| {
        #[derive(Hash, PartialEq, Eq)]
        struct TraceEntry {
            session: usize,
            task: usize,
        }

        let trace = Rc::new(RefCell::new(Vec::new()));

        let foreground_1 = scheduler.foreground();
        for task in 0..10 {
            foreground_1
                .spawn({
                    let trace = trace.clone();
                    async move {
                        trace.borrow_mut().push(TraceEntry { session: 0, task });
                    }
                })
                .detach();
        }

        let foreground_2 = scheduler.foreground();
        for task in 0..10 {
            foreground_2
                .spawn({
                    let trace = trace.clone();
                    async move {
                        trace.borrow_mut().push(TraceEntry { session: 1, task });
                    }
                })
                .detach();
        }

        scheduler.run();

        assert_eq!(
            trace
                .borrow()
                .iter()
                .filter(|entry| entry.session == 0)
                .map(|entry| entry.task)
                .collect::<Vec<_>>(),
            (0..10).collect::<Vec<_>>()
        );
        assert_eq!(
            trace
                .borrow()
                .iter()
                .filter(|entry| entry.session == 1)
                .map(|entry| entry.task)
                .collect::<Vec<_>>(),
            (0..10).collect::<Vec<_>>()
        );

        traces.insert(trace.take());
    });

    assert!(traces.len() > 1, "Expected at least two traces");
}

#[test]
fn zero_duration_timers_are_ready_without_scheduling() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    assert_eq!(
        scheduler.background().timer(Duration::ZERO).now_or_never(),
        Some(())
    );
    assert_eq!(
        scheduler.foreground().timer(Duration::ZERO).now_or_never(),
        Some(())
    );
    assert!(!scheduler.has_pending_tasks());
}

#[test]
fn delays_too_long_for_the_clock_do_not_panic() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let never = scheduler.background().timer(Duration::MAX);
    scheduler.advance_clock(Duration::from_secs(60 * 60));
    assert_eq!(never.now_or_never(), None);

    let result = scheduler
        .foreground()
        .block_with_timeout(Duration::MAX, async { 42 });
    assert_eq!(result.ok(), Some(42));
}

#[test]
fn test_timer_ordering() {
    TestRuntime::many(1, async |scheduler| {
        let background = scheduler.background();
        let futures = FuturesUnordered::new();
        futures.push(
            async {
                background.timer(Duration::from_millis(100)).await;
                2
            }
            .boxed(),
        );
        futures.push(
            async {
                background.timer(Duration::from_millis(50)).await;
                1
            }
            .boxed(),
        );
        futures.push(
            async {
                background.timer(Duration::from_millis(150)).await;
                3
            }
            .boxed(),
        );
        assert_eq!(futures.collect::<Vec<_>>().await, vec![1, 2, 3]);
    });
}

#[test]
fn test_foreground_task_can_hold_mut_borrow_across_await() {
    TestRuntime::once(async |scheduler| {
        let foreground = scheduler.foreground();
        let (sender, mut receiver) = mpsc::unbounded::<()>();

        foreground
            .spawn(async move {
                receiver.next().await;
            })
            .detach();

        scheduler.run();
        sender.unbounded_send(()).unwrap();
        scheduler.run();
    });
}

#[test]
fn test_send_from_bg_to_fg() {
    TestRuntime::once(async |scheduler| {
        let foreground = scheduler.foreground();
        let background = scheduler.background();

        let (sender, receiver) = oneshot::channel::<i32>();

        background
            .spawn(async move {
                sender.send(42).unwrap();
            })
            .detach();

        let task = foreground.spawn(async move { receiver.await.unwrap() });
        let result = task.await;
        assert_eq!(result, 42);
    });
}

#[test]
fn test_randomize_order() {
    // Test deterministic mode: different seeds should produce same execution order
    let mut deterministic_results = HashSet::new();
    for seed in 0..10 {
        let config = TestSchedulerConfig {
            seed,
            randomize_order: false,
            ..Default::default()
        };
        let order = block_on(capture_execution_order(config));
        assert_eq!(order.len(), 6);
        deterministic_results.insert(order);
    }

    // All deterministic runs should produce the same result
    assert_eq!(
        deterministic_results.len(),
        1,
        "Deterministic mode should always produce same execution order"
    );

    // Test randomized mode: different seeds can produce different execution orders
    let mut randomized_results = HashSet::new();
    for seed in 0..20 {
        let config = TestSchedulerConfig::with_seed(seed);
        let order = block_on(capture_execution_order(config));
        assert_eq!(order.len(), 6);
        randomized_results.insert(order);
    }

    // Randomized mode should produce multiple different execution orders
    assert!(
        randomized_results.len() > 1,
        "Randomized mode should produce multiple different orders"
    );
}

async fn capture_execution_order(config: TestSchedulerConfig) -> Vec<String> {
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();
    let foreground = scheduler.foreground();
    let background = scheduler.background();

    let (sender, receiver) = mpsc::unbounded::<String>();

    // Spawn foreground tasks
    for i in 0..3 {
        let mut sender = sender.clone();
        foreground
            .spawn(async move {
                sender.send(format!("fg-{}", i)).await.ok();
            })
            .detach();
    }

    // Spawn background tasks
    for i in 0..3 {
        let mut sender = sender.clone();
        background
            .spawn(async move {
                sender.send(format!("bg-{}", i)).await.ok();
            })
            .detach();
    }

    drop(sender); // Close sender to signal no more messages
    scheduler.run();

    receiver.collect().await
}

#[test]
fn test_block() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let (tx, rx) = oneshot::channel();

    // Spawn background task to send value
    scheduler
        .background()
        .spawn(async move {
            tx.send(42).unwrap();
        })
        .detach();

    // Block on receiving the value
    let result = scheduler.foreground().block_on(async { rx.await.unwrap() });
    assert_eq!(result, 42);
}

#[test]
#[should_panic(expected = "Parking forbidden.")]
fn test_parking_panics() {
    let config = TestSchedulerConfig {
        capture_pending_traces: true,
        ..Default::default()
    };
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();
    scheduler.foreground().block_on(async {
        let (_tx, rx) = oneshot::channel::<()>();
        rx.await.unwrap(); // This will never complete
    });
}

#[test]
fn parking_panic_lists_the_pending_tasks() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver().clone();
    let (_sender, receiver) = oneshot::channel::<()>();
    let foreground = driver.foreground();
    let foreground_line = line!() + 1;
    let _foreground_task = foreground.spawn(async move {
        receiver.await.ok();
    });
    let background_line = line!() + 1;
    let _background_task = driver.background().spawn(future::pending::<()>());
    driver.background().spawn(async {}).detach();

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        driver.block_on(future::pending::<()>());
    }))
    .unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    let file = file!();
    let (header, rest) = message.split_once('\n').unwrap();
    assert_eq!(header, "Parking forbidden. Pending tasks:");
    // What follows the tasks depends on whether backtraces are available.
    let tasks: Vec<_> = rest.lines().filter(|line| line.starts_with("  ")).collect();
    let [foreground_task, background_task] = tasks.as_slice() else {
        panic!("unexpected message: {message}");
    };
    assert!(
        foreground_task.starts_with(&format!("  {:?}: task ", foreground.session_id()))
            && foreground_task.contains(&format!(
                " (idle, polls: 1) spawned at {file}:{foreground_line}:"
            )),
        "{foreground_task}"
    );
    assert!(
        background_task.starts_with("  background: task ")
            && background_task.contains(&format!(" spawned at {file}:{background_line}:")),
        "{background_task}"
    );
}

#[test]
fn test_block_with_parking() {
    let config = TestSchedulerConfig {
        allow_parking: true,
        ..Default::default()
    };
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();
    let (tx, rx) = oneshot::channel();

    // Spawn background task to send value
    scheduler
        .background()
        .spawn(async move {
            tx.send(42).unwrap();
        })
        .detach();

    // Block on receiving the value (will park if needed)
    let result = scheduler.foreground().block_on(async { rx.await.unwrap() });
    assert_eq!(result, 42);
}

#[test]
fn test_helper_methods() {
    // Test the once method
    let result = TestRuntime::once(async |scheduler: TestDriver| {
        let background = scheduler.background();
        background.spawn(async { 42 }).await
    });
    assert_eq!(result, 42);

    // Test the many method
    let results = TestRuntime::many(3, async |scheduler: TestDriver| {
        let background = scheduler.background();
        background.spawn(async { 10 }).await
    });
    assert_eq!(results, vec![10, 10, 10]);
}

#[test]
fn test_many_with_arbitrary_seed() {
    for seed in [0u64, 1, 5, 42] {
        let mut seeds_seen = Vec::new();
        let iterations = 3usize;

        for current_seed in seed..seed + iterations as u64 {
            let runtime = TestRuntime::new(TestSchedulerConfig::with_seed(current_seed));
            let scheduler = runtime.driver().clone();
            let captured_seed = current_seed;
            scheduler
                .foreground()
                .block_on(async { seeds_seen.push(captured_seed) });
            scheduler.run();
        }

        assert_eq!(
            seeds_seen,
            (seed..seed + iterations as u64).collect::<Vec<_>>(),
            "Expected {iterations} iterations starting at seed {seed}"
        );
    }
}

#[test]
fn test_block_with_timeout() {
    // Test case: future completes within timeout
    TestRuntime::once(async |scheduler| {
        let foreground = scheduler.foreground();
        let future = future::ready(42);
        let output = foreground.block_with_timeout(Duration::from_millis(100), future);
        assert_eq!(output.ok(), Some(42));
    });

    // Test case: future times out
    TestRuntime::once(async |scheduler| {
        // Make timeout behavior deterministic by forcing the timeout tick budget to be exactly 0.
        // This prevents `block_with_timeout` from making progress via extra scheduler stepping and
        // accidentally completing work that we expect to time out.
        scheduler.set_timeout_ticks(0..=0);

        let foreground = scheduler.foreground();
        let future = future::pending::<()>();
        let output = foreground.block_with_timeout(Duration::from_millis(50), future);
        assert!(output.is_err(), "future should not have finished");
    });

    // Test case: future makes progress via timer but still times out
    let mut results = BTreeSet::new();
    TestRuntime::many(if cfg!(miri) { 5 } else { 100 }, async |scheduler| {
        // Keep the existing probabilistic behavior here (do not force 0 ticks), since this subtest
        // is explicitly checking that some seeds/timeouts can complete while others can time out.
        let task = scheduler.background().spawn(async move {
            Yield { polls: 10 }.await;
            42
        });
        let output = scheduler
            .foreground()
            .block_with_timeout(Duration::from_millis(50), task);
        results.insert(output.ok());
    });
    assert_eq!(
        results.into_iter().collect::<Vec<_>>(),
        if cfg!(miri) {
            vec![Some(42)]
        } else {
            vec![None, Some(42)]
        }
    );

    // Regression test:
    // A timed-out future must not be cancelled. The returned future should still be
    // pollable to completion later. We also want to ensure time only advances when we
    // explicitly advance it (not by yielding).
    TestRuntime::once(async |scheduler| {
        // Force immediate timeout: the timeout tick budget is 0 so we will not step or
        // advance timers inside `block_with_timeout`.
        scheduler.set_timeout_ticks(0..=0);

        let background = scheduler.background();

        // This task should only complete once time is explicitly advanced.
        let task = background.spawn({
            let scheduler = scheduler.scheduler().clone();
            async move {
                scheduler.timer(Duration::from_millis(100)).await;
                123
            }
        });

        // This should time out before we advance time enough for the timer to fire.
        let timed_out = scheduler
            .foreground()
            .block_with_timeout(Duration::from_millis(50), task);
        assert!(
            timed_out.is_err(),
            "expected timeout before advancing the clock enough for the timer"
        );

        // Now explicitly advance time and ensure the returned future can complete.
        let mut task = timed_out.err().unwrap();
        scheduler.advance_clock(Duration::from_millis(100));
        scheduler.run();

        let output = scheduler.foreground().block_on(&mut task);
        assert_eq!(output, 123);
    });
}

// Regression test for https://github.com/zed-industries/zed/issues/66801.
// A timed block on the test thread used to lock `rng` and then `state`, while scheduling from
// another thread locks `state` and then `rng`, so the two could deadlock.
#[test]
#[cfg_attr(miri, ignore)]
fn test_block_with_timeout_does_not_deadlock_with_off_thread_scheduling() {
    const SPAWN_COUNT: usize = 2_000;

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = TestRuntime::new(TestSchedulerConfig {
            allow_parking: true,
            timeout_ticks: 0..=0,
            ..Default::default()
        });
        let scheduler = runtime.driver().clone();
        let foreground = scheduler.foreground();
        let background = scheduler.background();

        let start = Arc::new(std::sync::Barrier::new(2));
        let spawner_finished = Arc::new(AtomicBool::new(false));
        let spawner = std::thread::spawn({
            let start = start.clone();
            let spawner_finished = spawner_finished.clone();
            move || {
                start.wait();
                for _ in 0..SPAWN_COUNT {
                    background.spawn(async {}).detach();
                }
                spawner_finished.store(true, SeqCst);
            }
        });

        start.wait();
        while !spawner_finished.load(SeqCst) {
            let timed_out = foreground
                .block_with_timeout(Duration::ZERO, future::pending::<()>())
                .is_err();
            assert!(timed_out);
        }
        spawner.join().expect("spawner thread panicked");
        scheduler.run();
        done_tx.send(()).ok();
    });

    match done_rx.recv_timeout(Duration::from_secs(60)) {
        Ok(()) => {}
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("timed block on the test thread deadlocked with scheduling from another thread")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("test scheduler thread panicked")
        }
    }
}

// When calling block, we shouldn't make progress on foreground-spawned futures with the same session id.
#[test]
fn test_block_does_not_progress_same_session_foreground() {
    let mut task2_made_progress_once = false;
    TestRuntime::many(if cfg!(miri) { 5 } else { 1000 }, async |scheduler| {
        let foreground1 = scheduler.foreground();
        let foreground2 = scheduler.foreground();

        let task1 = foreground1.spawn(async move {});
        let task2 = foreground2.spawn(async move {});

        foreground1.block_on(async {
            scheduler.yield_random().await;
            assert!(!task1.is_ready());
            task2_made_progress_once |= task2.is_ready();
        });

        task1.await;
        task2.await;
    });

    assert!(
        task2_made_progress_once,
        "Expected task from different foreground executor to make progress (at least once)"
    );
}

struct Yield {
    polls: usize,
}

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.polls -= 1;
        if self.polls == 0 {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

#[test]
fn test_nondeterministic_wake_detection() {
    let config = TestSchedulerConfig {
        allow_parking: false,
        ..Default::default()
    };
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();

    // A future that captures its waker and sends it to an external thread
    struct SendWakerToThread {
        waker_tx: Option<std::sync::mpsc::Sender<Waker>>,
    }

    impl Future for SendWakerToThread {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if let Some(tx) = self.waker_tx.take() {
                tx.send(cx.waker().clone()).ok();
            }
            Poll::Ready(())
        }
    }

    let (waker_tx, waker_rx) = std::sync::mpsc::channel::<Waker>();

    // Get a waker by running a future that sends it
    scheduler.foreground().block_on(SendWakerToThread {
        waker_tx: Some(waker_tx),
    });

    // Spawn a real OS thread that will call wake() on the waker
    let handle = std::thread::spawn(move || {
        if let Ok(waker) = waker_rx.recv() {
            // This should trigger the non-determinism detection
            waker.wake();
        }
    });

    // Wait for the spawned thread to complete
    handle.join().ok();

    // The non-determinism error should be detected when the test finishes
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.finish();
    }));
    assert!(result.is_err(), "Expected finish to panic");
    let panic_payload = result.unwrap_err();
    let panic_message = panic_payload
        .downcast_ref::<String>()
        .map(|s| s.as_str())
        .or_else(|| panic_payload.downcast_ref::<&str>().copied())
        .unwrap_or("<unknown panic>");
    assert!(
        panic_message.contains("Your test is not deterministic"),
        "Expected panic message to contain non-determinism error, got: {}",
        panic_message
    );
}

#[test]
fn test_nondeterministic_wake_allowed_with_parking() {
    let config = TestSchedulerConfig {
        allow_parking: true,
        ..Default::default()
    };
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();

    // A future that captures its waker and sends it to an external thread
    struct WakeFromExternalThread {
        waker_sent: bool,
        waker_tx: Option<std::sync::mpsc::Sender<Waker>>,
    }

    impl Future for WakeFromExternalThread {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if !self.waker_sent {
                self.waker_sent = true;
                if let Some(tx) = self.waker_tx.take() {
                    tx.send(cx.waker().clone()).ok();
                }
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }
    }

    let (waker_tx, waker_rx) = std::sync::mpsc::channel::<Waker>();

    // Spawn a real OS thread that will call wake() on the waker
    std::thread::spawn(move || {
        if let Ok(waker) = waker_rx.recv() {
            // With allow_parking, this should NOT panic
            waker.wake();
        }
    });

    // This should complete without panicking
    scheduler.foreground().block_on(WakeFromExternalThread {
        waker_sent: false,
        waker_tx: Some(waker_tx),
    });
}

#[test]
fn test_nondeterministic_waker_drop_detection() {
    let config = TestSchedulerConfig {
        allow_parking: false,
        ..Default::default()
    };
    let runtime = TestRuntime::new(config);
    let scheduler = runtime.driver().clone();

    // A future that captures its waker and sends it to an external thread
    struct SendWakerToThread {
        waker_tx: Option<std::sync::mpsc::Sender<Waker>>,
    }

    impl Future for SendWakerToThread {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if let Some(tx) = self.waker_tx.take() {
                tx.send(cx.waker().clone()).ok();
            }
            Poll::Ready(())
        }
    }

    let (waker_tx, waker_rx) = std::sync::mpsc::channel::<Waker>();

    // Get a waker by running a future that sends it
    scheduler.foreground().block_on(SendWakerToThread {
        waker_tx: Some(waker_tx),
    });

    // Spawn a real OS thread that will drop the waker without calling wake
    let handle = std::thread::spawn(move || {
        if let Ok(waker) = waker_rx.recv() {
            // This should trigger the non-determinism detection on drop
            drop(waker);
        }
    });

    // Wait for the spawned thread to complete
    handle.join().ok();

    // The non-determinism error should be detected when the test finishes
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.finish();
    }));
    assert!(result.is_err(), "Expected finish to panic");
    let panic_payload = result.unwrap_err();
    let panic_message = panic_payload
        .downcast_ref::<String>()
        .map(|s| s.as_str())
        .or_else(|| panic_payload.downcast_ref::<&str>().copied())
        .unwrap_or("<unknown panic>");
    assert!(
        panic_message.contains("Your test is not deterministic"),
        "Expected panic message to contain non-determinism error, got: {}",
        panic_message
    );
}

#[test]
fn test_background_priority_scheduling() {
    use parking_lot::Mutex;

    // Run many iterations to get statistical significance
    let mut high_before_low_count = 0;
    let iterations = if cfg!(miri) { 5 } else { 100 };

    for seed in 0..iterations {
        let config = TestSchedulerConfig::with_seed(seed);
        let runtime = TestRuntime::new(config);
        let scheduler = runtime.driver().clone();
        let background = scheduler.background();

        let execution_order = Arc::new(Mutex::new(Vec::new()));

        // Spawn low priority tasks first
        for i in 0..3 {
            let order = execution_order.clone();
            background
                .spawn_with_priority(Priority::Low, async move {
                    order.lock().push(format!("low-{}", i));
                })
                .detach();
        }

        // Spawn high priority tasks second
        for i in 0..3 {
            let order = execution_order.clone();
            background
                .spawn_with_priority(Priority::High, async move {
                    order.lock().push(format!("high-{}", i));
                })
                .detach();
        }

        scheduler.run();

        // Count how many high priority tasks ran in the first half
        let order = execution_order.lock();
        let high_in_first_half = order
            .iter()
            .take(3)
            .filter(|s| s.starts_with("high"))
            .count();

        if high_in_first_half >= 2 {
            high_before_low_count += 1;
        }
    }

    // High priority tasks should tend to run before low priority tasks
    // With weights of 60 vs 10, high priority should dominate early execution
    assert!(
        high_before_low_count > iterations / 2,
        "Expected high priority tasks to run before low priority tasks more often. \
         Got {} out of {} iterations",
        high_before_low_count,
        iterations
    );
}

#[test]
fn test_spawn_dedicated_basic_round_trip() {
    let result = TestRuntime::once(async |scheduler| {
        scheduler
            .background()
            .spawn_dedicated(|_executor| async { 42 })
            .await
    });
    assert_eq!(result, 42);
}

#[test]
fn test_dedicated_builder_runs_named_work_on_the_test_loop() {
    let result = TestRuntime::once(async |scheduler| {
        scheduler
            .background()
            .dedicated()
            .name("named-dedicated")
            .spawn(|_executor| async { 42 })
            .await
    });
    assert_eq!(result, 42);
}

#[test]
fn test_spawn_dedicated_not_send_future() {
    let result = TestRuntime::once(async |scheduler| {
        scheduler
            .background()
            .spawn_dedicated(|_executor| async move {
                // `Rc<RefCell<_>>` is `!Send`. If `spawn_dedicated` required
                // the returned future to be `Send`, this wouldn't compile.
                let state = Rc::new(RefCell::new(0_i32));
                for _ in 0..5 {
                    *state.borrow_mut() += 1;
                }
                *state.borrow()
            })
            .await
    });
    assert_eq!(result, 5);
}

#[test]
fn test_spawn_dedicated_send_closure_captures() {
    use parking_lot::Mutex;

    let observed = TestRuntime::once(async |scheduler| {
        let shared = Arc::new(Mutex::new(0_i32));
        let shared_for_closure = shared.clone();
        let returned = scheduler
            .background()
            .spawn_dedicated(move |_executor| {
                // `shared_for_closure` crossed the `Send` boundary of the
                // closure; we then mutate it from inside the !Send future.
                let local = shared_for_closure;
                async move {
                    *local.lock() = 7;
                }
            })
            .await;
        let _: () = returned;
        *shared.lock()
    });
    assert_eq!(observed, 7);
}

#[test]
fn test_spawn_dedicated_inner_spawn_local() {
    let result = TestRuntime::once(async |scheduler| {
        scheduler
            .background()
            .spawn_dedicated(|executor| async move {
                // The provided executor can spawn additional `!Send` work
                // onto the same dedicated session.
                let inner = Rc::new(RefCell::new(0_i32));
                let inner_for_child = inner.clone();
                let child = executor.spawn(async move {
                    *inner_for_child.borrow_mut() = 99;
                    *inner_for_child.borrow()
                });
                child.await
            })
            .await
    });
    assert_eq!(result, 99);
}

#[test]
fn test_spawn_dedicated_determinism_under_many() {
    use parking_lot::Mutex;

    let outcomes = TestRuntime::many(if cfg!(miri) { 4 } else { 20 }, async |scheduler| {
        let trace = Arc::new(Mutex::new(Vec::<u32>::new()));

        let background = scheduler.background();
        let mut tasks = Vec::new();
        for id in 0..4_u32 {
            let trace = trace.clone();
            let task = background.spawn_dedicated(move |executor| async move {
                for step in 0..3 {
                    trace.lock().push(id * 100 + step);
                    executor.spawn(async {}).await;
                }
                id
            });
            tasks.push(task);
        }

        let mut outputs = Vec::new();
        for task in tasks {
            outputs.push(task.await);
        }

        (trace.lock().clone(), outputs)
    });

    // Re-running with the same seed should produce the same trace. Run a
    // second pass with identical seeds and compare to the first.
    let outcomes_replay = TestRuntime::many(if cfg!(miri) { 4 } else { 20 }, async |scheduler| {
        let trace = Arc::new(Mutex::new(Vec::<u32>::new()));

        let background = scheduler.background();
        let mut tasks = Vec::new();
        for id in 0..4_u32 {
            let trace = trace.clone();
            let task = background.spawn_dedicated(move |executor| async move {
                for step in 0..3 {
                    trace.lock().push(id * 100 + step);
                    executor.spawn(async {}).await;
                }
                id
            });
            tasks.push(task);
        }

        let mut outputs = Vec::new();
        for task in tasks {
            outputs.push(task.await);
        }

        (trace.lock().clone(), outputs)
    });

    assert_eq!(
        outcomes, outcomes_replay,
        "per-seed outcomes should be reproducible"
    );

    // Sanity: at least one seed produced a non-monotonic trace,
    // demonstrating that dedicated tasks really do interleave under the
    // scheduler's randomization.
    let any_interleaved = outcomes.iter().any(|(trace, _)| {
        trace
            .windows(2)
            .any(|window| window[0] / 100 != window[1] / 100)
    });
    assert!(
        any_interleaved,
        "expected at least one seed to interleave dedicated tasks"
    );
}

#[test]
fn test_spawn_dedicated_dropping_task_cancels_future() {
    use parking_lot::Mutex;

    let counter_after = TestRuntime::once(async |scheduler| {
        let counter = Arc::new(Mutex::new(0_u32));
        let (resume_tx, resume_rx) = oneshot::channel::<()>();

        let task = {
            let counter = counter.clone();
            scheduler
                .background()
                .spawn_dedicated(move |_executor| async move {
                    *counter.lock() = 1;
                    // Park here until the test resumes us. If the task is
                    // dropped before this resolves, the second assignment
                    // below must never happen.
                    let _ = resume_rx.await;
                    *counter.lock() = 2;
                })
        };

        // Let the dedicated future make its first observable step.
        scheduler.run();
        assert_eq!(*counter.lock(), 1);

        // Cancel by dropping the root task, then unblock the parked oneshot.
        // The future must not advance past the await: counter stays at 1.
        drop(task);
        let _ = resume_tx.send(());
        scheduler.run();

        *counter.lock()
    });

    assert_eq!(
        counter_after, 1,
        "dropping the dedicated task must cancel the root future before its second write"
    );
}

#[test]
fn test_spawn_dedicated_detached_child_runs_after_root_completes() {
    use parking_lot::Mutex;

    let child_ran = TestRuntime::once(async |scheduler| {
        let child_ran = Arc::new(Mutex::new(false));

        let task = {
            let child_ran = child_ran.clone();
            scheduler
                .background()
                .spawn_dedicated(move |executor| async move {
                    executor
                        .spawn(async move {
                            *child_ran.lock() = true;
                        })
                        .detach();
                    // Root returns immediately, before the child has had a
                    // chance to run.
                })
        };

        task.await;

        // Drain the dedicated session. The detached child must run.
        scheduler.run();

        *child_ran.lock()
    });

    assert!(
        child_ran,
        "detached child must complete after the root, not be cancelled with it"
    );
}

// The production smoke test for `spawn_dedicated` lives in the `gpui` crate
// alongside `PlatformScheduler`, which is the real production implementation
// of the `Scheduler` trait. See `crates/gpui/src/platform_scheduler.rs`.

/// Records where a parked future was destroyed, and whether that happened
/// inside a wake whose caller holds `producer_lock`.
struct DropProbe {
    producer_lock: Arc<parking_lot::Mutex<()>>,
    drops: Arc<parking_lot::Mutex<Vec<DropRecord>>>,
}

#[derive(Debug, PartialEq, Eq)]
struct DropRecord {
    thread: std::thread::ThreadId,
    inside_wake: bool,
}

impl DropProbe {
    fn new() -> Self {
        Self {
            producer_lock: Arc::default(),
            drops: Arc::default(),
        }
    }

    fn share(&self) -> Self {
        Self {
            producer_lock: self.producer_lock.clone(),
            drops: self.drops.clone(),
        }
    }
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        let inside_wake = self.producer_lock.try_lock().is_none();
        self.drops.lock().push(DropRecord {
            thread: std::thread::current().id(),
            inside_wake,
        });
    }
}

#[derive(Clone, Copy, Debug)]
enum OuterTask {
    Foreground,
    SendLocal,
    Background,
    Blocking,
    Dedicated,
    DedicatedExecutor,
}

impl OuterTask {
    const ALL: [Self; 6] = [
        Self::Foreground,
        Self::SendLocal,
        Self::Background,
        Self::Blocking,
        Self::Dedicated,
        Self::DedicatedExecutor,
    ];

    fn spawn_detached(
        self,
        scheduler: &TestDriver,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Option<DedicatedExecutor> {
        match self {
            Self::Foreground => scheduler.foreground().spawn(future).detach(),
            Self::SendLocal => scheduler.foreground().to_send().spawn(future).detach(),
            // `spawn_blocking` work cannot park, so it submits work that can.
            Self::Blocking => {
                let background = scheduler.background();
                scheduler
                    .background()
                    .spawn_blocking(move || background.spawn(future).detach())
                    .detach();
            }
            Self::Background => scheduler.background().spawn(future).detach(),
            Self::Dedicated => scheduler
                .background()
                .spawn_dedicated(move |_| future)
                .detach(),
            Self::DedicatedExecutor => {
                let executor = scheduler.background().dedicated().executor();
                executor.spawn(future).detach();
                return Some(executor);
            }
        }
        None
    }
}

/// Parks a local future owned by a parked `outer` task. The local future holds
/// an executor, and so the scheduler, strongly.
fn park_nested_tasks(
    scheduler: &TestDriver,
    outer: OuterTask,
    probe: &DropProbe,
) -> (oneshot::Sender<()>, Option<DedicatedExecutor>) {
    let (wake, woken) = oneshot::channel::<()>();
    let executor = scheduler.foreground();
    let local_probe = Rc::new(probe.share());
    let local = scheduler.foreground().spawn(async move {
        future::pending::<()>().await;
        drop((local_probe, executor));
        0i32
    });
    let outer_probe = probe.share();
    let dedicated = outer.spawn_detached(scheduler, async move {
        woken.await.ok();
        drop(outer_probe);
        local.await;
    });
    scheduler.run();
    assert!(probe.drops.lock().is_empty());
    (wake, dedicated)
}

#[test]
fn teardown_reclaims_parked_tasks_before_late_wakes() {
    for outer in OuterTask::ALL {
        for wake_on_other_thread in [false, true] {
            let runtime = TestRuntime::new(TestSchedulerConfig::default());
            let scheduler = runtime.driver().clone();
            let weak_scheduler = Arc::downgrade(scheduler.scheduler());
            let probe = DropProbe::new();
            let (wake, dedicated) = park_nested_tasks(&scheduler, outer, &probe);

            runtime.finish();
            let expected = [(); 2].map(|()| DropRecord {
                thread: std::thread::current().id(),
                inside_wake: false,
            });
            assert_eq!(*probe.drops.lock(), expected, "{outer:?}");
            drop(dedicated);
            drop(scheduler);
            assert!(weak_scheduler.upgrade().is_none(), "{outer:?}");

            let producer_lock = probe.producer_lock.clone();
            let late_wake = move || {
                let _guard = producer_lock.lock();
                wake.send(()).ok();
            };
            if wake_on_other_thread {
                std::thread::spawn(late_wake).join().unwrap();
            } else {
                late_wake();
            }
            assert_eq!(*probe.drops.lock(), expected, "{outer:?}");
        }
    }
}

#[test]
fn every_test_exit_reclaims_parked_tasks() {
    fn unwind(test: impl FnOnce()) {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(test)).unwrap_err();
    }

    let exits: [(&str, fn(&DropProbe) -> oneshot::Sender<()>); 3] = [
        ("once", |probe| {
            TestRuntime::once(async |scheduler| {
                park_nested_tasks(&scheduler, OuterTask::Background, probe).0
            })
        }),
        ("unwinding", |probe| {
            let mut wake = None;
            unwind(|| {
                TestRuntime::once(async |scheduler| {
                    wake = Some(park_nested_tasks(&scheduler, OuterTask::Background, probe).0);
                    panic!("expected test failure");
                })
            });
            wake.unwrap()
        }),
        ("finish", |probe| {
            let runtime = TestRuntime::new(TestSchedulerConfig::default());
            let scheduler = runtime.driver().clone();
            let (wake, _) = park_nested_tasks(&scheduler, OuterTask::Background, probe);
            runtime.finish();
            wake
        }),
    ];
    for (name, exit) in exits {
        let probe = DropProbe::new();
        let wake = exit(&probe);
        assert_eq!(probe.drops.lock().len(), 2, "{name}");
        wake.send(()).ok();
        assert_eq!(probe.drops.lock().len(), 2, "{name}");
    }
}

#[test]
fn teardown_drops_work_spawned_by_destructors_without_polling_it() {
    struct SpawnOnDrop {
        executor: BackgroundExecutor,
        probe: DropProbe,
        remaining: usize,
        polled: Arc<AtomicBool>,
    }

    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            if self.remaining == 0 {
                return;
            }
            let next = SpawnOnDrop {
                executor: self.executor.clone(),
                probe: self.probe.share(),
                remaining: self.remaining - 1,
                polled: self.polled.clone(),
            };
            let polled = self.polled.clone();
            self.executor
                .spawn(async move {
                    polled.store(true, SeqCst);
                    drop(next);
                })
                .detach();
        }
    }

    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let probe = DropProbe::new();
    let polled = Arc::new(AtomicBool::new(false));
    let bomb = SpawnOnDrop {
        executor: scheduler.background(),
        probe: probe.share(),
        remaining: 3,
        polled: polled.clone(),
    };
    let (_wake, woken) = oneshot::channel::<()>();
    scheduler
        .background()
        .spawn(async move {
            woken.await.ok();
            drop(bomb);
        })
        .detach();
    scheduler.run();

    drop(runtime);
    assert_eq!(probe.drops.lock().len(), 4);
    assert!(!polled.load(SeqCst));
    assert!(!scheduler.has_pending_tasks());
}

#[test]
fn teardown_cancels_parked_tasks_for_outside_awaiters() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let task = scheduler.background().spawn(future::pending::<()>());
    scheduler.run();
    drop(runtime);
    assert_eq!(task.fallible().now_or_never(), Some(None));
}

#[test]
fn teardown_cancels_parked_tasks_in_a_fixed_order() {
    let run = || {
        let runtime = TestRuntime::new(TestSchedulerConfig::with_seed(7));
        let scheduler = runtime.driver().clone();
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut wakes = Vec::new();
        for ix in 0..50 {
            let (wake, mut woken) = mpsc::unbounded::<()>();
            wakes.push(wake);
            let record = RecordDrop(ix, order.clone());
            scheduler
                .background()
                .spawn(async move {
                    while woken.next().await.is_some() {}
                    drop(record);
                })
                .detach();
        }
        scheduler.run();
        // Park some tasks again, which removes and re-adds their entries.
        for wake in wakes.iter().step_by(3) {
            wake.unbounded_send(()).unwrap();
        }
        scheduler.run();
        drop(runtime);
        mem::take(&mut *order.lock())
    };
    let first = run();
    assert_eq!(first.len(), 50);
    assert_eq!(first, run());
}

#[test]
fn tracking_does_not_keep_unreachable_tasks_alive() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let probe = DropProbe::new();
    let task_probe = probe.share();
    // Nothing holds this task's waker once it parks.
    scheduler
        .foreground()
        .spawn(async move {
            future::pending::<()>().await;
            drop(task_probe);
        })
        .detach();
    scheduler.run();
    assert_eq!(probe.drops.lock().len(), 1);
}

#[test]
fn dropping_the_runtime_reclaims_parked_tasks_while_the_scheduler_is_shared() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let probe = DropProbe::new();
    let task_probe = probe.share();
    let (wake, woken) = oneshot::channel::<()>();
    scheduler
        .foreground()
        .spawn(async move {
            woken.await.ok();
            drop(task_probe);
        })
        .detach();
    scheduler.run();
    assert!(probe.drops.lock().is_empty());

    drop(runtime);
    assert_eq!(probe.drops.lock().len(), 1);
    wake.send(()).unwrap_err();
}

// Only the thread that owns a test's sessions can run them.
static_assertions::assert_not_impl_any!(TestRuntime: Send, Sync);
static_assertions::assert_not_impl_any!(TestDriver: Send, Sync);
static_assertions::assert_impl_all!(TestScheduler: Send, Sync);

#[test]
fn local_tasks_are_cancelled_before_other_threads_can_own_the_scheduler() {
    type Spawn = fn(&TestDriver, DropProbe);
    let spawns: [Spawn; 2] = [
        // Queued.
        |scheduler, probe| {
            let task = scheduler.foreground().spawn(async move { drop(probe) });
            task.detach();
        },
        // Waiting on a timer.
        |scheduler, probe| {
            let timer = scheduler.background().timer(Duration::from_secs(1));
            let task = scheduler.foreground().spawn(async move {
                timer.await;
                drop(probe);
            });
            task.detach();
            scheduler.run();
        },
    ];
    for spawn in spawns {
        let runtime = TestRuntime::new(TestSchedulerConfig::default());
        let weak_scheduler = Arc::downgrade(runtime.scheduler());
        let background = runtime.driver().background();
        let probe = DropProbe::new();
        spawn(runtime.driver(), probe.share());
        drop(runtime);
        assert_eq!(probe.drops.lock().len(), 1);
        // Dropping a local future there would abort the process.
        std::thread::spawn(move || drop(background)).join().unwrap();
        assert!(weak_scheduler.upgrade().is_none());
    }
}

#[test]
fn work_submitted_after_the_runtime_is_cancelled_without_running() {
    for outer in OuterTask::ALL {
        for use_blocking_threads in [false, true] {
            let runtime = TestRuntime::new(TestSchedulerConfig::default());
            let scheduler = runtime.driver().clone();
            if use_blocking_threads {
                scheduler.allow_blocking_threads();
            }
            drop(runtime);

            let probe = DropProbe::new();
            let task_probe = probe.share();
            let ran = Arc::new(AtomicBool::new(false));
            let flag = ran.clone();
            let _dedicated = outer.spawn_detached(&scheduler, async move {
                flag.store(true, SeqCst);
                drop(task_probe);
            });
            assert_eq!(probe.drops.lock().len(), 1, "{outer:?}");
            assert!(!scheduler.has_pending_tasks(), "{outer:?}");
            scheduler.run();
            assert!(!ran.load(SeqCst), "{outer:?}");
        }
    }
}

#[test]
fn tasks_spawned_by_destructors_during_teardown_never_run() {
    for outer in OuterTask::ALL {
        for use_blocking_threads in [false, true] {
            let runtime = TestRuntime::new(TestSchedulerConfig::default());
            let scheduler = runtime.driver().clone();
            if use_blocking_threads {
                scheduler.allow_blocking_threads();
            }
            let (ran, on_run) = std::sync::mpsc::channel();
            let probe = DropProbe::new();
            let task_probe = probe.share();
            let spawn_on_drop = mem::DropGuard::new(scheduler.clone(), move |scheduler| {
                // Destructors can use the scheduler while it cancels their task.
                let use_on_drop = mem::DropGuard::new(scheduler.background(), |background| {
                    background.spawn(async {}).detach();
                });
                let _dedicated = outer.spawn_detached(&scheduler, async move {
                    ran.send(()).unwrap();
                    drop((task_probe, use_on_drop));
                });
                scheduler.run();
            });
            scheduler
                .foreground()
                .spawn(async move { drop(spawn_on_drop) })
                .detach();
            drop(runtime);
            // Fails once every sender is gone, so this also waits for a worker.
            assert!(on_run.recv().is_err(), "{outer:?}");
            assert_eq!(
                *probe.drops.lock(),
                [DropRecord {
                    thread: std::thread::current().id(),
                    inside_wake: false,
                }],
                "{outer:?}"
            );
            assert!(!scheduler.has_pending_tasks(), "{outer:?}");
        }
    }
}

#[test]
fn teardown_does_not_cancel_a_task_inside_a_destructor_that_wakes_it() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver();
    let probe = DropProbe::new();
    let task_probe = probe.share();
    let (wake, woken) = oneshot::channel::<()>();
    scheduler
        .background()
        .spawn(async move {
            woken.await.ok();
            drop(task_probe);
        })
        .detach();
    scheduler.run();

    let wake_on_drop = mem::DropGuard::new(
        (wake, probe.producer_lock.clone()),
        |(wake, producer_lock)| {
            let _guard = producer_lock.lock();
            wake.send(()).ok();
        },
    );
    scheduler
        .background()
        .spawn(async move { drop(wake_on_drop) })
        .detach();
    drop(runtime);
    assert_eq!(
        *probe.drops.lock(),
        [DropRecord {
            thread: std::thread::current().id(),
            inside_wake: false,
        }]
    );
}

#[test]
fn task_that_drops_the_runtime_is_cancelled_when_it_parks() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let probe = DropProbe::new();
    let (own_probe, other_probe) = (probe.share(), probe.share());
    let sibling_probe = probe.share();
    let (_other_wake, other_woken) = oneshot::channel::<()>();
    let (_sibling_wake, sibling_woken) = oneshot::channel::<()>();
    let foreground = scheduler.foreground();
    foreground
        .spawn(async move {
            sibling_woken.await.ok();
            drop(sibling_probe);
        })
        .detach();
    scheduler
        .background()
        .spawn(async move {
            other_woken.await.ok();
            drop(other_probe);
        })
        .detach();
    scheduler.run();

    let (_wake, woken) = oneshot::channel::<()>();
    let drops = probe.drops.clone();
    foreground
        .spawn(async move {
            drop(runtime);
            assert_eq!(drops.lock().len(), 2);
            woken.await.ok();
            drop(own_probe);
        })
        .detach();
    scheduler.run();
    assert_eq!(probe.drops.lock().len(), 3);
}

#[test]
fn teardown_reclaims_every_parked_task_among_many_finished_ones() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    let probe = DropProbe::new();
    let mut wakes = Vec::new();
    for _ in 0..100 {
        scheduler.background().spawn(async {}).detach();
        let (wake, woken) = oneshot::channel::<()>();
        wakes.push(wake);
        let task_probe = probe.share();
        scheduler
            .background()
            .spawn(async move {
                woken.await.ok();
                drop(task_probe);
            })
            .detach();
        scheduler.run();
    }

    drop(runtime);
    assert_eq!(probe.drops.lock().len(), 100);
}

#[test]
fn panicking_background_task_restores_the_main_thread_context() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let scheduler = runtime.driver().clone();
    scheduler
        .background()
        .spawn(async { panic!("expected task panic") })
        .detach();
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scheduler.run())).unwrap_err();
    assert!(scheduler.is_main_thread());
}

/// Runs dedicated sessions on real threads and supports nothing else.
struct ThreadScheduler {
    clock: Arc<TestClock>,
    /// Receives the body of each dedicated thread to run.
    spawn_thread: Box<dyn Fn(Box<dyn FnOnce() + Send>) + Send + Sync>,
}

impl ThreadScheduler {
    fn background(
        spawn_thread: impl Fn(Box<dyn FnOnce() + Send>) + Send + Sync + 'static,
    ) -> BackgroundExecutor {
        BackgroundExecutor::new(Arc::new(Self {
            clock: Arc::new(TestClock::new()),
            spawn_thread: Box::new(spawn_thread),
        }))
    }

    /// Runs each body on a new thread, which reports when the body returns.
    fn reporting_exits() -> (BackgroundExecutor, std::sync::mpsc::Receiver<()>) {
        let (exited, exits) = std::sync::mpsc::channel();
        let background = Self::background(move |body| {
            let exited = exited.clone();
            std::thread::spawn(move || {
                body();
                exited.send(()).ok();
            });
        });
        (background, exits)
    }
}

impl Scheduler for ThreadScheduler {
    fn is_main_thread(&self) -> bool {
        false
    }

    fn num_cpus(&self) -> usize {
        1
    }

    fn schedule_background_with_priority(&self, _: Runnable<RunnableMeta>, _: Priority) {
        unimplemented!()
    }

    fn schedule_blocking(&self, _: Runnable<RunnableMeta>) {
        unimplemented!()
    }

    fn timer(&self, _: Duration) -> Timer {
        unimplemented!()
    }

    fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }

    fn start_dedicated_session(self: Arc<Self>, options: DedicatedOptions) -> DedicatedExecutor {
        let scheduler = self.clone();
        DedicatedExecutor::start_thread(self, options, move |_, _, body| {
            (scheduler.spawn_thread)(body)
        })
    }
}

/// Only reached when a dedicated thread fails to do what a test waits for.
const THREAD_FAILURE_BOUND: Duration = Duration::from_secs(10);

#[test]
fn dedicated_thread_exits_when_its_work_is_done() {
    let (background, exits) = ThreadScheduler::reporting_exits();

    // The session's only task finishes.
    let (output, outputs) = std::sync::mpsc::channel();
    background
        .spawn_dedicated(move |_| async move { output.send(7).unwrap() })
        .detach();
    assert_eq!(outputs.recv_timeout(THREAD_FAILURE_BOUND), Ok(7));
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();

    // The session's only task is cancelled while it waits.
    let (polled, polls) = std::sync::mpsc::channel();
    let task = background.spawn_dedicated(move |_| async move {
        polled.send(()).unwrap();
        future::pending::<()>().await;
    });
    polls.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
    drop(task);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();

    // The executor of an idle session is dropped, with a thread that never had work.
    let dedicated = background.dedicated().executor();
    drop(dedicated);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
}

#[test]
fn dedicated_thread_runs_work_queued_before_it_starts() {
    let (exited, exits) = std::sync::mpsc::channel();
    let bodies = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let background = ThreadScheduler::background({
        let bodies = bodies.clone();
        move |body| bodies.lock().push(body)
    });
    let start_thread = |body: Box<dyn FnOnce() + Send>| {
        let exited = exited.clone();
        std::thread::spawn(move || {
            body();
            exited.send(()).ok();
        });
    };

    let dedicated = background.dedicated().executor();
    let (output, outputs) = std::sync::mpsc::channel();
    dedicated
        .spawn(async move { output.send(std::thread::current().id()).unwrap() })
        .detach();
    assert!(outputs.try_recv().is_err());
    let body = bodies.lock().pop().unwrap();
    start_thread(body);
    let worker = outputs.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
    assert_ne!(worker, std::thread::current().id());
    // The thread stays for more work until its executor is dropped.
    let (output, outputs) = std::sync::mpsc::channel();
    dedicated
        .spawn(async move { output.send(std::thread::current().id()).unwrap() })
        .detach();
    assert_eq!(outputs.recv_timeout(THREAD_FAILURE_BOUND), Ok(worker));
    assert!(bodies.lock().is_empty());
    assert!(exits.try_recv().is_err());
    drop(dedicated);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();

    // An executor dropped before its thread starts leaves that thread nothing to do.
    drop(background.dedicated().executor());
    let body = bodies.lock().pop().unwrap();
    start_thread(body);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
}

#[test]
fn dedicated_thread_outlives_tasks_whose_destructors_panic() {
    struct PanicOnDrop(&'static str);

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            std::panic::panic_any(self.0);
        }
    }

    // Holds `guard` until the future is dropped, which is after the poll that completes it.
    fn finishes_holding(guard: PanicOnDrop) -> impl Future<Output = ()> {
        future::poll_fn(move |_| {
            let _guard = &guard;
            Poll::Ready(())
        })
    }

    let (background, exits) = ThreadScheduler::reporting_exits();
    let dedicated = background.dedicated().executor();

    let awaited = dedicated.spawn(finishes_holding(PanicOnDrop("awaited")));
    let blocking = parking_session();
    let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        blocking.executor().block_on(awaited)
    }))
    .unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"awaited"));

    dedicated
        .spawn(finishes_holding(PanicOnDrop("detached")))
        .detach();

    // The thread carries on with its other tasks.
    let (output, outputs) = std::sync::mpsc::channel();
    dedicated
        .spawn(async move { output.send(7).unwrap() })
        .detach();
    assert_eq!(outputs.recv_timeout(THREAD_FAILURE_BOUND), Ok(7));
    assert!(exits.try_recv().is_err());
    drop(dedicated);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
}

#[test]
fn dedicated_thread_wakes_for_work_from_other_threads() {
    let (background, exits) = ThreadScheduler::reporting_exits();
    let dedicated = background.dedicated().executor();
    let (output, outputs) = std::sync::mpsc::channel();
    // The thread has nothing queued between rounds, so it parks in most of
    // them and each spawn has to wake it.
    for round in 0..200 {
        let output = output.clone();
        dedicated
            .spawn(async move { output.send(round).unwrap() })
            .detach();
        assert_eq!(outputs.recv_timeout(THREAD_FAILURE_BOUND), Ok(round));
    }
    drop(dedicated);
    exits.recv_timeout(THREAD_FAILURE_BOUND).unwrap();
}

#[test]
fn a_session_that_panics_drops_its_parked_futures_before_late_wakes() {
    let (workers, spawned) = flume::unbounded();
    let background = ThreadScheduler::background(move |body| {
        workers.send(std::thread::spawn(body)).unwrap();
    });
    let (wake, woken) = oneshot::channel::<()>();
    let (notify, dropped) = std::sync::mpsc::channel();
    background
        .spawn_dedicated(move |local| async move {
            let on_drop = mem::DropGuard::new(Rc::new(notify), |notify| {
                notify.send(std::thread::current().id()).unwrap();
            });
            local
                .spawn(async move {
                    woken.await.ok();
                    drop(on_drop);
                })
                .detach();
            local.spawn(async { panic!("expected panic") }).detach();
            future::pending::<()>().await;
        })
        .detach();

    let worker = spawned.recv().unwrap();
    let worker_id = worker.thread().id();
    worker.join().unwrap_err();
    std::thread::spawn(move || wake.send(()).ok())
        .join()
        .unwrap();
    assert_eq!(dropped.try_recv(), Ok(worker_id));
}

/// A session that belongs to a real event loop instead of a [`TestDriver`],
/// so that blocking on its executor parks the thread.
fn parking_session() -> LocalSession {
    let scheduler = Arc::new(ThreadScheduler {
        clock: Arc::new(TestClock::new()),
        spawn_thread: Box::new(|_| unreachable!("blocking starts no thread")),
    });
    LocalSession::new(scheduler, |_| {})
}

#[test]
fn blocking_parks_until_another_thread_wakes_the_future() {
    let session = parking_session();
    let local = session.executor();
    let (parking, on_parking) = std::sync::mpsc::channel();
    let (outer, outer_woken) = oneshot::channel::<i32>();
    let (inner, inner_woken) = oneshot::channel::<i32>();
    let waker = std::thread::spawn(move || {
        on_parking.recv().unwrap();
        outer.send(1).unwrap();
        inner.send(2).unwrap();
    });
    // The nested block parks the same thread, and must not swallow the outer wake.
    let nested = async {
        local.block_on(async {
            parking.send(()).unwrap();
            inner_woken.await
        })
    };
    let outputs = local.block_on(future::join(outer_woken, nested));
    assert_eq!(outputs, (Ok(1), Ok(2)));
    waker.join().unwrap();
}

#[test]
fn blocking_with_a_timeout_returns_the_unfinished_future() {
    let session = parking_session();
    let local = session.executor();
    let (wake, woken) = oneshot::channel::<i32>();
    let timed_out = local.block_with_timeout(Duration::from_millis(1), woken);
    let woken = timed_out.err().unwrap();
    wake.send(42).unwrap();
    let output = local.block_with_timeout(Duration::MAX, woken).ok();
    assert_eq!(output, Some(Ok(42)));
}

#[test]
fn blocking_with_a_timeout_gives_up_on_a_future_that_is_always_awake() {
    let mut polls = 0;
    let busy = future::poll_fn(|cx| {
        polls += 1;
        assert_eq!(polls, 1, "polled again after the timeout");
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    });
    let session = parking_session();
    let output = session.executor().block_with_timeout(Duration::ZERO, busy);
    assert!(output.is_err());
}

#[test]
fn test_sessions_do_not_form_rc_cycle_with_driver() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver_is_dropped = runtime.driver().driver_dropped_probe();
    assert_eq!(runtime.driver().driver_strong_count(), 1);

    let foreground = runtime.driver().foreground();
    let _second_foreground = runtime.driver().foreground();
    let dedicated = runtime.driver().background().dedicated().executor();
    let _parked = dedicated.spawn(future::pending::<()>());
    runtime.driver().run();

    assert_eq!(runtime.driver().driver_strong_count(), 1);
    assert!(!driver_is_dropped());

    drop(dedicated);
    drop(runtime);

    // `foreground` still holds its `SessionState`, yet `DriverState` is freed immediately.
    assert!(driver_is_dropped());
    assert_eq!(foreground.block_on(async { 42 }), 42);
    assert!(
        foreground
            .block_with_timeout(Duration::from_millis(5), future::pending::<()>())
            .is_err()
    );
}

#[test]
fn shared_test_sessions_run_until_their_holder_closes_them() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver();
    let session = driver.foreground_session();
    driver.run();
    // Creating a session discards the finished ones. An idle one isn't finished
    // while its holder can still create executors for it.
    let sibling = driver.foreground();
    let ran = session.executor().spawn(async {});
    driver.run();
    assert_eq!(ran.now_or_never(), Some(()));

    let parked = session.executor().spawn(future::pending::<()>()).fallible();
    let (wake, woken) = oneshot::channel::<()>();
    let sibling_task = sibling.spawn(woken);
    driver.run();
    session.close();
    assert_eq!(parked.now_or_never(), Some(None));
    wake.send(()).unwrap();
    driver.run();
    assert_eq!(sibling_task.now_or_never(), Some(Ok(())));

    let _next = driver.foreground();
    assert_eq!(driver.live_session_count(), 2, "the closed session is gone");
}

#[test]
fn timer_runnable_tracks_caller_and_completes_on_run_or_drop() {
    let before = Instant::now();
    let line = line!() + 1;
    let (mut timer, runnable) = Timer::runnable();
    let after = Instant::now();

    assert_eq!(runnable.metadata().location().file(), file!());
    assert_eq!(runnable.metadata().location().line(), line);
    let spawned = runnable.metadata().spawned().instant();
    assert!(spawned >= before && spawned <= after);
    assert_eq!(SpawnTime::new(spawned).instant(), spawned);

    assert!((&mut timer).now_or_never().is_none());
    runnable.run();
    assert_eq!(timer.now_or_never(), Some(()));

    let (mut dropped_timer, runnable) = Timer::runnable();
    assert!((&mut dropped_timer).now_or_never().is_none());
    drop(runnable);
    assert_eq!(dropped_timer.now_or_never(), Some(()));
}

#[test]
fn teardown_cancels_sibling_session_work_awaited_from_destructor() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver().clone();
    let first = driver.foreground();
    let second = driver.foreground();
    let second_for_drop = second.clone();
    let completed_drop = Arc::new(AtomicBool::new(false));
    let completed_flag = completed_drop.clone();

    let on_drop = mem::DropGuard::new(
        (driver.clone(), second_for_drop),
        move |(driver, second)| {
            let task = second.spawn(async { 99 });
            assert_eq!(driver.block_on(task.fallible()), None);
            completed_flag.store(true, SeqCst);
        },
    );
    let (_wake_tx, wake_rx) = oneshot::channel::<()>();
    first
        .spawn(async move {
            let _on_drop = on_drop;
            wake_rx.await.ok();
        })
        .detach();
    driver.run();

    drop(runtime);
    assert!(completed_drop.load(SeqCst));
    drop(second);
}

#[test]
fn teardown_inside_a_turn_cancels_that_session_work_awaited_from_destructor() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver().clone();
    let first = driver.foreground();
    let second = driver.foreground();
    let completed_drop = Arc::new(AtomicBool::new(false));
    let completed_flag = completed_drop.clone();

    // Dropped while the second session is in the turn that drops the runtime,
    // so that session can't be closed by dropping it.
    let on_drop = mem::DropGuard::new((driver.clone(), second.clone()), move |(driver, second)| {
        let task = second.spawn(async { 99 });
        assert_eq!(driver.block_on(task.fallible()), None);
        completed_flag.store(true, SeqCst);
    });
    let (_wake_tx, wake_rx) = oneshot::channel::<()>();
    first
        .spawn(async move {
            let _on_drop = on_drop;
            wake_rx.await.ok();
        })
        .detach();
    driver.run();

    second.spawn(async move { drop(runtime) }).detach();
    driver.run();
    assert!(completed_drop.load(SeqCst));
}

#[test]
fn panicking_block_on_unblocks_session_for_subsequent_turns() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver().clone();
    let foreground = driver.foreground();

    driver
        .background()
        .spawn(async { panic!("expected panic inside block_on") })
        .detach();
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        foreground.block_on(future::pending::<()>());
    }));
    assert!(unwind.is_err());

    let mut resumed = foreground.spawn(async { 123 });
    driver.run();
    assert_eq!((&mut resumed).now_or_never(), Some(123));
}

#[test]
fn unstarted_dedicated_sessions_do_not_retain_the_test_scheduler() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    assert_eq!(Arc::strong_count(runtime.scheduler()), 1);

    let dedicated = runtime.driver().background().dedicated().executor();
    assert_eq!(
        Arc::strong_count(runtime.scheduler()),
        1,
        "unstarted dedicated session must not form an Arc cycle with TestScheduler"
    );

    let task = dedicated.spawn(async { 42 });
    runtime.driver().run();
    assert_eq!(task.now_or_never(), Some(42));
}

#[test]
#[should_panic(expected = "Your test is not deterministic")]
fn once_detects_nondeterministic_activity_on_finish() {
    TestRuntime::once(async |driver| {
        let send = driver.foreground().to_send();
        std::thread::spawn(move || {
            send.spawn(async {}).detach();
        })
        .join()
        .unwrap();
    });
}

#[test]
fn config_allow_parking_permits_external_thread_wakes_on_finish() {
    let runtime = TestRuntime::new(TestSchedulerConfig {
        allow_parking: true,
        ..Default::default()
    });
    let send = runtime.driver().foreground().to_send();
    std::thread::spawn(move || {
        send.spawn(async {}).detach();
    })
    .join()
    .unwrap();
    runtime.finish();
}

#[cfg(not(target_family = "wasm"))]
#[test]
fn prepare_timed_park_guard_is_acquired_once_and_held_across_reparks() {
    use std::sync::atomic::AtomicUsize;

    struct ParkGuardScheduler {
        clock: Arc<TestClock>,
        acquires: AtomicUsize,
        releases: Arc<AtomicUsize>,
        on_acquire: std::sync::mpsc::Sender<()>,
    }

    impl Scheduler for ParkGuardScheduler {
        fn is_main_thread(&self) -> bool {
            true
        }

        fn num_cpus(&self) -> usize {
            1
        }

        fn prepare_timed_park(&self) -> Option<ParkGuard> {
            self.acquires.fetch_add(1, SeqCst);
            let _ = self.on_acquire.send(());
            let releases = self.releases.clone();
            Some(ParkGuard::new(mem::DropGuard::new(releases, |releases| {
                releases.fetch_add(1, SeqCst);
            })))
        }

        fn schedule_background_with_priority(&self, _: Runnable<RunnableMeta>, _: Priority) {
            unimplemented!()
        }

        fn schedule_blocking(&self, _: Runnable<RunnableMeta>) {
            unimplemented!()
        }

        fn timer(&self, _: Duration) -> Timer {
            unimplemented!()
        }

        fn clock(&self) -> Arc<dyn Clock> {
            self.clock.clone()
        }

        fn start_dedicated_session(self: Arc<Self>, _: DedicatedOptions) -> DedicatedExecutor {
            unimplemented!()
        }
    }

    let (acquired_tx, acquired_rx) = std::sync::mpsc::channel();
    let releases = Arc::new(AtomicUsize::new(0));
    let scheduler = Arc::new(ParkGuardScheduler {
        clock: Arc::new(TestClock::new()),
        acquires: AtomicUsize::new(0),
        releases: releases.clone(),
        on_acquire: acquired_tx,
    });
    let session = LocalSession::new(scheduler.clone(), |_| {});
    let local = session.executor();

    assert_eq!(
        local
            .block_with_timeout(Duration::from_secs(1), async { 1 })
            .ok(),
        Some(1)
    );
    assert_eq!(scheduler.acquires.load(SeqCst), 0);
    assert_eq!(releases.load(SeqCst), 0);

    // Untimed `block_on` must not acquire a timed-park guard even when parking.
    let (untimed_waker_tx, untimed_waker_rx) = std::sync::mpsc::channel::<std::task::Waker>();
    let untimed_waker_thread = std::thread::spawn(move || {
        let waker = untimed_waker_rx.recv().unwrap();
        waker.wake();
    });
    let mut untimed_polls = 0usize;
    let untimed_result = local.block_on(future::poll_fn(|cx| {
        untimed_polls += 1;
        if untimed_polls == 1 {
            untimed_waker_tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        } else {
            Poll::Ready(2)
        }
    }));
    untimed_waker_thread.join().unwrap();
    assert_eq!(untimed_result, 2);
    assert_eq!(scheduler.acquires.load(SeqCst), 0);
    assert_eq!(releases.load(SeqCst), 0);

    // Timed `block_with_timeout` acquires the guard once on the first park,
    // keeps it alive across subsequent polls, and drops it upon returning.
    let (waker_tx, waker_rx) = std::sync::mpsc::channel::<std::task::Waker>();
    let waker_thread = std::thread::spawn(move || {
        let first_waker = waker_rx.recv().unwrap();
        acquired_rx.recv().unwrap();
        first_waker.wake();
        let second_waker = waker_rx.recv().unwrap();
        second_waker.wake();
    });
    let mut timed_polls = 0usize;
    let timed_result = local
        .block_with_timeout(
            Duration::from_secs(5),
            future::poll_fn(|cx| {
                timed_polls += 1;
                match timed_polls {
                    1 => {
                        waker_tx.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    }
                    2 => {
                        assert_eq!(scheduler.acquires.load(SeqCst), 1);
                        assert_eq!(releases.load(SeqCst), 0);
                        waker_tx.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    }
                    _ => {
                        assert_eq!(scheduler.acquires.load(SeqCst), 1);
                        assert_eq!(releases.load(SeqCst), 0);
                        Poll::Ready(3)
                    }
                }
            }),
        )
        .ok();
    waker_thread.join().unwrap();
    assert_eq!(timed_result, Some(3));
    assert_eq!(scheduler.acquires.load(SeqCst), 1);
    assert_eq!(releases.load(SeqCst), 1);
}

#[test]
fn local_executor_background_and_utc_now_share_scheduler() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver();
    let local = driver.foreground();
    let background = local.background();

    assert!(Arc::ptr_eq(local.scheduler(), background.scheduler()));
    assert_eq!(local.utc_now(), background.utc_now());

    driver.clock().set_utc_now(crate::SystemTime::UNIX_EPOCH);
    driver.advance_clock(Duration::from_secs(42));
    assert_eq!(
        local.utc_now(),
        crate::SystemTime::UNIX_EPOCH + Duration::from_secs(42)
    );

    let task = background.spawn(async { 99 });
    driver.run();
    assert_eq!(task.now_or_never(), Some(99));
}

#[test]
fn fallible_task_is_ready_tracks_completion_and_cancellation() {
    let runtime = TestRuntime::new(TestSchedulerConfig::default());
    let driver = runtime.driver();
    let local = driver.foreground();
    let background = driver.background();

    let ready = FallibleTask::ready(1);
    assert!(ready.is_ready());
    assert_eq!(ready.now_or_never(), Some(Some(1)));

    let (bg_tx, bg_rx) = oneshot::channel::<i32>();
    let bg_task = background
        .spawn(async move { bg_rx.await.unwrap() })
        .fallible();
    assert!(!bg_task.is_ready());
    driver.run();
    assert!(!bg_task.is_ready());
    bg_tx.send(2).unwrap();
    driver.run();
    assert!(bg_task.is_ready());
    assert_eq!(bg_task.now_or_never(), Some(Some(2)));

    let (local_tx, local_rx) = oneshot::channel::<i32>();
    let local_task = local
        .spawn(async move { local_rx.await.unwrap() })
        .fallible();
    assert!(!local_task.is_ready());
    driver.run();
    assert!(!local_task.is_ready());
    local_tx.send(3).unwrap();
    driver.run();
    assert!(local_task.is_ready());
    assert_eq!(local_task.now_or_never(), Some(Some(3)));

    let dedicated = background.dedicated().executor();
    let cancelled = dedicated
        .spawn(async {
            future::pending::<()>().await;
            4
        })
        .fallible();
    driver.run();
    assert!(!cancelled.is_ready());
    drop(dedicated);
    driver.run();
    assert!(cancelled.is_ready());
    assert_eq!(cancelled.now_or_never(), Some(None));
}
