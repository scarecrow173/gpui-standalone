mod model;

use super::*;
use crate::{Clock, DedicatedExecutor, FallibleTask, Task, TestRuntime};
use futures::{FutureExt, channel::oneshot};
use static_assertions::{assert_impl_all, assert_not_impl_any};
use std::{
    cell::RefCell,
    panic::{self, AssertUnwindSafe},
    task::Poll,
    time::Duration,
};

// This is what keeps local futures on their thread.
assert_not_impl_any!(LocalSession: Send, Sync);
assert_not_impl_any!(LocalSession<Coalesced>: Send, Sync);
assert_not_impl_any!(SessionState: Send, Sync);
assert_not_impl_any!(LocalExecutor: Send, Sync);
assert_impl_all!(SessionSeed: Send);
assert_impl_all!(SessionSeed<Coalesced>: Send);
assert_impl_all!(DedicatedExecutor: Send, Sync);
assert_impl_all!(Task<i32>: Send, Sync, Unpin, panic::UnwindSafe, panic::RefUnwindSafe);
assert_not_impl_any!(Task<Rc<i32>>: Send, Sync);
assert_impl_all!(Task<Rc<i32>>: panic::UnwindSafe, panic::RefUnwindSafe);
assert_impl_all!(Task<RefCell<i32>>: panic::UnwindSafe);
assert_not_impl_any!(Task<RefCell<i32>>: panic::RefUnwindSafe);
assert_not_impl_any!(Task<&'static RefCell<i32>>: panic::UnwindSafe, panic::RefUnwindSafe);
assert_impl_all!(FallibleTask<i32>: Send, Sync, Unpin, panic::UnwindSafe, panic::RefUnwindSafe);
assert_not_impl_any!(FallibleTask<Rc<i32>>: Send, Sync);
assert_impl_all!(FallibleTask<Rc<i32>>: panic::UnwindSafe, panic::RefUnwindSafe);
assert_impl_all!(FallibleTask<RefCell<i32>>: panic::UnwindSafe);
assert_not_impl_any!(FallibleTask<RefCell<i32>>: panic::RefUnwindSafe);
assert_not_impl_any!(FallibleTask<&'static RefCell<i32>>: panic::UnwindSafe, panic::RefUnwindSafe);

fn scheduler() -> Arc<dyn Scheduler> {
    TestRuntime::new(Default::default()).scheduler().clone()
}

fn dedicated_session() -> (DedicatedExecutor, LocalSession) {
    let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler(), |_| {});
    (dedicated, seed.start())
}

#[test]
fn finished_and_cancelled_tasks_leave_the_session() {
    let (dedicated, session) = dedicated_session();
    let cancelled = dedicated.spawn(std::future::pending::<()>());
    dedicated.spawn(async {}).detach();
    let _parked = dedicated.spawn(std::future::pending::<()>());
    for expected in [1, 1, 2] {
        session.turn();
        assert_eq!(session.0.tasks.get().len, expected);
    }
    drop(cancelled);
    session.turn();
    assert_eq!(session.0.tasks.get().len, 1);
}

#[test]
fn wake_handled_by_a_nested_turn_polls_the_task_again() {
    let session = Rc::new(LocalSession::new(scheduler(), |_| {}));
    let nested = Rc::downgrade(&session);
    let mut polls = 0;
    let task = session.executor().spawn(std::future::poll_fn(move |cx| {
        polls += 1;
        if polls == 2 {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        nested.upgrade().unwrap().turn();
        Poll::Pending
    }));
    session.turn();
    assert!(!task.is_ready());
    session.turn();
    assert!(task.is_ready());
}

#[test]
fn session_finishes_with_its_last_handle_and_executor() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::with_host(
        SessionId::next(),
        scheduler(),
        Box::new(ThreadHost),
        Lifetime::Work,
        move |dispatch| {
            notify.send(dispatch).ok();
        },
    );
    assert!(session.is_finished());
    let executor = session.executor();
    let handle = executor.to_send();
    let second_handle = handle.clone();
    drop(handle);
    assert!(turns.is_empty());
    // The thread may be asleep, so it needs a turn to notice.
    drop(second_handle);
    assert_eq!(turns.len(), 1);
    assert!(!session.is_finished());
    drop(executor);
    assert!(session.is_finished());
}

#[test]
fn owned_session_is_not_notified_when_its_last_handle_drops() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |dispatch| {
        notify.send(dispatch).ok();
    });
    let wakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let coalesced = LocalSession::with_wake(scheduler(), {
        let wakes = wakes.clone();
        move || {
            wakes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    });

    drop(session.executor().to_send());
    drop(coalesced.executor().to_send());
    assert!(turns.is_empty());
    assert_eq!(wakes.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(!session.is_closed());

    // The sessions still take work afterwards.
    session.executor().to_send().spawn(async {}).detach();
    coalesced.executor().to_send().spawn(async {}).detach();
    assert_eq!(turns.len(), 1);
    assert_eq!(wakes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(session.turn());
    assert!(coalesced.turn());
}

#[test]
fn seeded_session_closes_with_its_last_source_of_work() {
    let start = || {
        let (notify, turns) = flume::unbounded();
        let (handle, seed) = SessionSeed::new(SessionId::next(), scheduler(), move |_| {
            notify.send(()).ok();
        });
        (handle, seed.start(), turns)
    };

    // The task outlives the handle.
    let (handle, session, turns) = start();
    handle.spawn(PanicTarget::Session, |_| async {}).detach();
    drop(handle);
    assert!(!turns.is_disconnected());
    session.turn();
    assert!(turns.is_disconnected());

    // The handle outlives the task.
    let (handle, session, turns) = start();
    handle.spawn(PanicTarget::Session, |_| async {}).detach();
    session.turn();
    assert!(!turns.is_disconnected());
    drop(handle);
    session.turn();
    assert!(turns.is_disconnected());
}

#[test]
fn owned_session_stays_open_without_work() {
    let session = LocalSession::new(scheduler(), |_| {});
    for _ in 0..2 {
        let task = session.executor().spawn(async { 42 });
        session.turn();
        assert_eq!(task.now_or_never(), Some(42));
        session.turn();
    }
}

#[test]
fn task_that_finishes_after_cancelling_its_session_has_no_output() {
    let (dedicated, session) = dedicated_session();
    let (sender, receiver) = oneshot::channel::<DedicatedExecutor>();
    let task = dedicated.spawn(async move {
        drop(receiver.await.unwrap());
        42
    });
    sender.send(dedicated).ok().unwrap();
    session.turn();
    assert_eq!(task.fallible().now_or_never(), Some(None));
}

#[test]
fn panicking_task_leaves_the_session() {
    let session = LocalSession::new(scheduler(), |_| {});
    let task = session.executor().spawn(async { panic!("expected panic") });
    panic::catch_unwind(AssertUnwindSafe(|| session.turn())).unwrap_err();
    assert!(session.0.tasks.get().is_empty());
    assert!(task.is_ready());
}

#[test]
fn turns_match_the_policy_of_their_notification() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |dispatch| {
        notify.send(dispatch).ok();
    });
    let executor = session.executor();
    let hour = Some(Duration::from_secs(60 * 60));
    let day = Some(Duration::from_secs(24 * 60 * 60));
    let (wake, woken) = oneshot::channel::<()>();
    let whenever = executor.spawn_when_idle(None, async {});
    let in_a_day = executor.spawn_when_idle(day, async {});
    let in_an_hour = executor.spawn_when_idle(hour, async { woken.await.unwrap() });
    let normal = executor.spawn(async {});
    let requested = |timeout| LocalDispatch::WhenIdle { timeout };
    assert_eq!(
        turns.drain().collect::<Vec<_>>(),
        [
            requested(None),
            requested(day),
            requested(hour),
            LocalDispatch::Normal
        ]
    );

    assert!(session.turn_kind(TurnKind::Normal));
    assert!(normal.is_ready());
    assert!(!session.turn_kind(TurnKind::Normal));

    // Idle turns take idle work in the order it was queued while no timeout
    // has run out, and a task that parks wakes as idle work.
    assert!(session.turn_kind(TurnKind::Idle));
    assert!(whenever.is_ready() && !in_a_day.is_ready() && !in_an_hour.is_ready());
    assert!(session.turn_kind(TurnKind::Idle));
    assert!(in_a_day.is_ready() && !in_an_hour.is_ready());
    assert!(session.turn_kind(TurnKind::Idle));
    assert!(!in_an_hour.is_ready());
    assert!(!session.turn_kind(TurnKind::Idle));
    wake.send(()).unwrap();
    assert_eq!(turns.try_recv(), Ok(requested(hour)));

    // Threads without idle time keep the submission order.
    let normal = executor.spawn(async {});
    assert!(session.turn());
    assert!(in_an_hour.is_ready() && !normal.is_ready());
    assert!(session.turn());
    assert!(normal.is_ready());
    assert!(!session.turn());
}

#[test]
fn closing_during_turn_with_hook_drops_the_task_without_polling() {
    let session = LocalSession::new(scheduler(), |_| {});
    let sender = session.executor().to_send();
    let task = sender.spawn(std::future::pending::<()>());
    assert!(session.turn_with(|_| {
        session.close();
    }));
    assert!(session.0.tasks.get().is_empty());
    assert_eq!(task.fallible().now_or_never(), Some(None));
}

#[test]
fn turn_with_wraps_polls_with_metadata_and_drops_guard_on_unwind() {
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();
    let events = Rc::new(RefCell::new(Vec::new()));

    // Empty session never invokes `around`.
    let hook_called = Cell::new(false);
    assert!(!session.turn_with(|_| hook_called.set(true)));
    assert!(!hook_called.get());

    // Normal poll: `around` runs before the poll, and its guard drops after.
    let events_for_task = events.clone();
    let line = line!();
    executor
        .spawn(async move {
            events_for_task.borrow_mut().push("poll");
        })
        .detach();
    let ran = session.turn_with(|meta| {
        assert_eq!(meta.location().file(), file!());
        assert_eq!(meta.location().line(), line + 2);
        events.borrow_mut().push("enter");
        let events = events.clone();
        DropGuard::new((), move |()| events.borrow_mut().push("exit"))
    });
    assert!(ran);
    assert_eq!(*events.borrow(), ["enter", "poll", "exit"]);
    events.borrow_mut().clear();

    // Panicking poll: guard still drops on unwind.
    let events_for_panic = events.clone();
    executor
        .spawn_when_idle(None, async move {
            events_for_panic.borrow_mut().push("panic");
            panic!("turn_with unwind");
        })
        .detach();
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        session.turn_kind_with(TurnKind::Idle, |_| {
            events.borrow_mut().push("enter-idle");
            let events = events.clone();
            DropGuard::new((), move |()| events.borrow_mut().push("exit-idle"))
        })
    }));
    assert!(result.is_err());
    assert_eq!(*events.borrow(), ["enter-idle", "panic", "exit-idle"]);
}

#[test]
fn task_stays_queued_when_the_turn_with_hook_panics() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |dispatch| {
        notify.send(dispatch).ok();
    });
    let coalesced = LocalSession::with_wake(scheduler(), || {});

    // A local task that was already polled, and one whose factory has yet to run.
    let (wake_tx, wake_rx) = oneshot::channel::<()>();
    let local = session.executor().spawn(async move {
        wake_rx.await.ok();
        "local"
    });
    assert!(session.turn());
    wake_tx.send(()).unwrap();
    let remote = session.executor().to_send().spawn(async { "remote" });
    let idle = coalesced.executor().spawn_when_idle(None, async { "idle" });
    assert_eq!(turns.drain().count(), 3);

    for _ in 0..2 {
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            session.turn_with(|_| panic!("hook panicked"))
        }));
        assert!(result.is_err());
    }
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        coalesced.turn_with(|_| panic!("hook panicked"))
    }));
    assert!(result.is_err());

    // Each task is queued again, with a turn requested for it.
    assert_eq!(turns.drain().count(), 2);
    assert_eq!(session.pending_turns(), 2);
    assert_eq!(coalesced.pending_turns(), 1);
    while session.turn() {}
    assert!(coalesced.turn());
    assert_eq!(local.now_or_never(), Some("local"));
    assert_eq!(remote.now_or_never(), Some("remote"));
    assert_eq!(idle.now_or_never(), Some("idle"));
}

#[test]
fn turns_know_where_their_task_was_spawned() {
    let (dedicated, session) = dedicated_session();
    let executor = session.executor();
    let sender = executor.to_send();
    let line = line!();
    executor.spawn(async {}).detach();
    executor.spawn_when_idle(None, async {}).detach();
    sender.spawn(async {}).detach();
    dedicated.spawn(async {}).detach();
    for offset in 1..=4 {
        assert!(session.turn_with(|meta| {
            assert_eq!(meta.location().file(), file!());
            assert_eq!(meta.location().line(), line + offset);
        }));
    }
    assert!(!session.turn());
}

#[test]
fn simulated_sessions_end_with_their_work() {
    TestRuntime::once(async |driver| {
        for ix in 0..3 {
            let task = driver
                .background()
                .spawn_dedicated(async move |local| local.spawn(async move { ix }).await);
            assert_eq!(task.await, ix);
            assert_eq!(driver.foreground().spawn(async move { ix }).await, ix);
        }
        driver.run();
        let _executor = driver.foreground();
        assert_eq!(driver.live_session_count(), 1);
    });
}

#[test]
fn cancelling_before_first_turn_skips_the_factory() {
    let called = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let (handle, seed) = SessionSeed::new(SessionId::next(), scheduler(), |_| {});
    let called_flag = called.clone();
    let task = handle.spawn(PanicTarget::Awaiter, move |_| {
        called_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        async { 42 }
    });
    drop(handle);
    let session = seed.start();
    drop(task);
    session.turn();
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    assert!(session.0.tasks.get().is_empty());

    let (handle, seed) = SessionSeed::new(SessionId::next(), scheduler(), |_| {});
    let called_flag = called.clone();
    let mut task = handle.spawn(PanicTarget::Awaiter, move |_| {
        called_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        async { 42 }
    });
    drop(handle);
    drop(seed);
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        std::future::poll_fn(|cx| task.poll_output(cx)).now_or_never(),
        Some(Err(Cancelled::AwaitPanics))
    );
}

#[test]
fn factory_panic_reaches_the_awaiter_without_stopping_the_session() {
    let (notify, turns) = flume::unbounded();
    let (handle, seed) = SessionSeed::new(SessionId::next(), scheduler(), move |_| {
        notify.send(()).ok();
    });
    let session = seed.start();

    let mut failed = handle.spawn(PanicTarget::Awaiter, |_| -> std::future::Ready<i32> {
        panic!("factory boom")
    });
    let mut succeeded = handle.spawn(PanicTarget::Awaiter, |_| async { 42 });
    drop(handle);

    for () in turns.drain() {
        session.turn();
    }
    assert_eq!(
        std::future::poll_fn(|cx| succeeded.poll_output(cx)).now_or_never(),
        Some(Ok(42))
    );
    let err = panic::catch_unwind(AssertUnwindSafe(|| {
        std::future::poll_fn(|cx| failed.poll_output(cx)).now_or_never()
    }))
    .unwrap_err();
    assert_eq!(err.downcast_ref::<&str>(), Some(&"factory boom"));
}

/// Panics when dropped, with `self.0` as the payload.
struct PanicOnDrop(&'static str);

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic::panic_any(self.0);
    }
}

#[test]
fn destructor_panics_of_awaiter_tasks_do_not_stop_the_session() {
    /// Holds `guard` until the future is dropped, unlike a local of an `async` block, which is
    /// dropped by the poll that completes it.
    fn holding<T: Clone>(guard: PanicOnDrop, poll: Poll<T>) -> impl Future<Output = T> + use<T> {
        std::future::poll_fn(move |_| {
            let _guard = &guard;
            poll.clone()
        })
    }

    let (dedicated, session) = dedicated_session();
    let still_runs = || {
        let task = dedicated.spawn(async { 7 });
        while session.turn() {}
        assert_eq!(task.now_or_never(), Some(7));
    };

    // The panic of a future that is dropped after it finished goes to the awaiter.
    let finished = dedicated.spawn(holding(PanicOnDrop("finished"), Poll::Ready(1)));
    while session.turn() {}
    let payload = panic::catch_unwind(AssertUnwindSafe(|| finished.now_or_never())).unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"finished"));
    still_runs();

    // Without an awaiter it goes no further.
    dedicated
        .spawn(holding(PanicOnDrop("detached"), Poll::Ready(1)))
        .detach();
    still_runs();

    // Nor does the panic of an output that nobody takes.
    dedicated
        .spawn(async { PanicOnDrop("detached output") })
        .detach();
    still_runs();

    // A task cancelled while it is parked.
    let parked = dedicated.spawn(holding(PanicOnDrop("parked"), Poll::<()>::Pending));
    while session.turn() {}
    drop(parked);
    still_runs();

    // A task cancelled before its first turn.
    drop(dedicated.spawn(holding(PanicOnDrop("unstarted"), Poll::<()>::Pending)));
    still_runs();

    // Tasks the session cancels when it closes.
    let closed = dedicated
        .spawn(holding(PanicOnDrop("closed"), Poll::<()>::Pending))
        .fallible();
    while session.turn() {}
    drop(dedicated);
    while session.turn() {}
    assert!(session.is_closed());
    assert_eq!(closed.now_or_never(), Some(None));
}

#[test]
fn destructor_panics_of_session_tasks_unwind_the_turn() {
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();
    let guard = PanicOnDrop("session task");
    let task = executor.spawn(std::future::poll_fn(move |_| {
        let _guard = &guard;
        Poll::Ready(1)
    }));
    let payload = panic::catch_unwind(AssertUnwindSafe(|| session.turn())).unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"session task"));
    drop(task);
    assert!(session.0.tasks.get().is_empty());
}

#[test]
fn non_send_outputs_drop_on_the_session_thread_across_every_exit() {
    struct ThreadBoundOutput {
        owner: std::thread::ThreadId,
        dropped_on: Arc<parking_lot::Mutex<Vec<std::thread::ThreadId>>>,
    }

    impl Drop for ThreadBoundOutput {
        fn drop(&mut self) {
            self.dropped_on.lock().push(std::thread::current().id());
        }
    }

    let owner = std::thread::current().id();
    let dropped_on = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();

    let make_task = || {
        let dropped_on = dropped_on.clone();
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();
        let mut parked_once = false;
        let task = executor.spawn(std::future::poll_fn(move |cx| {
            if !parked_once {
                parked_once = true;
                waker_tx.send(cx.waker().clone()).unwrap();
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Rc::new(ThreadBoundOutput {
                owner,
                dropped_on: dropped_on.clone(),
            }))
        }));
        session.turn();
        let stale_waker = waker_rx.recv().unwrap();
        (task, stale_waker)
    };

    // 1. Completed and awaited, then stale waker dropped on another thread.
    let (task, stale_waker) = make_task();
    session.turn();
    let out = task.now_or_never().unwrap();
    assert_eq!(out.owner, owner);
    drop(out);
    std::thread::spawn(move || drop(stale_waker))
        .join()
        .unwrap();

    // 2. Completed, then Task dropped without awaiting before stale waker drops off-thread.
    let (task, stale_waker) = make_task();
    session.turn();
    assert!(task.is_ready());
    drop(task);
    std::thread::spawn(move || drop(stale_waker))
        .join()
        .unwrap();

    // 3. Completed, then Task detached before stale waker drops off-thread.
    let (task, stale_waker) = make_task();
    session.turn();
    assert!(task.is_ready());
    task.detach();
    std::thread::spawn(move || drop(stale_waker))
        .join()
        .unwrap();

    // 4. Task detached before completion, then completed, then stale waker drops off-thread.
    let (task, stale_waker) = make_task();
    task.detach();
    session.turn();
    std::thread::spawn(move || drop(stale_waker))
        .join()
        .unwrap();

    let recorded = std::mem::take(&mut *dropped_on.lock());
    assert_eq!(recorded, [owner, owner, owner, owner]);
}

#[test]
fn detaching_a_parked_wakerless_task_reclaims_its_future() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |_| {
        notify.send(()).ok();
    });
    let resource = Rc::new(());
    let weak = Rc::downgrade(&resource);
    let task = session.executor().spawn(async move {
        let _keep = resource;
        std::future::pending::<()>().await;
    });
    assert_eq!(turns.drain().count(), 1);
    session.turn();
    assert!(weak.upgrade().is_some());
    assert_eq!(session.0.tasks.get().len, 1);

    task.detach();
    assert_eq!(turns.drain().count(), 1);
    session.turn();
    assert!(weak.upgrade().is_none());
    assert!(session.0.tasks.get().is_empty());
}

#[test]
fn self_cancelling_task_with_nested_turn_cleans_up_after_outer_poll() {
    for finish_poll in [false, true] {
        let session = Rc::new(LocalSession::new(scheduler(), |_| {}));
        let executor = session.executor();
        let self_handle: Rc<RefCell<Option<Task<i32>>>> = Rc::new(RefCell::new(None));
        let dropped = Rc::new(Cell::new(false));
        let dropped_for_guard = dropped.clone();
        let guard = DropGuard::new((), move |()| dropped_for_guard.set(true));

        let nested_session = Rc::downgrade(&session);
        let slot = self_handle.clone();
        let dropped_in_poll = dropped.clone();
        let task = executor.spawn(std::future::poll_fn(move |cx| {
            let _guard = &guard;
            let dropped_on_stack = dropped_in_poll.clone();
            drop(slot.borrow_mut().take().unwrap());
            cx.waker().wake_by_ref();
            nested_session.upgrade().unwrap().turn();
            assert!(
                !dropped_on_stack.get(),
                "active future must not be dropped during a nested turn"
            );
            if finish_poll {
                Poll::Ready(99)
            } else {
                Poll::Pending
            }
        }));
        *self_handle.borrow_mut() = Some(task);

        session.turn();
        assert!(dropped.get());
        assert!(session.0.tasks.get().is_empty());
        session.turn();
        assert!(session.0.tasks.get().is_empty());
    }
}

#[test]
fn reentrant_close_and_spawn_inside_destructor_drains_cleanly() {
    let session = Rc::new(LocalSession::new(scheduler(), |_| {}));
    let executor = session.executor();
    let nested_polled = Rc::new(Cell::new(false));
    let nested_dropped = Rc::new(Cell::new(false));

    let session_for_drop = Rc::downgrade(&session);
    let executor_for_drop = executor.clone();
    let polled_flag = nested_polled.clone();
    let dropped_flag = nested_dropped.clone();
    let on_drop = DropGuard::new((), move |()| {
        if let Some(session) = session_for_drop.upgrade() {
            session.close();
        }
        let guard = DropGuard::new((), move |()| dropped_flag.set(true));
        executor_for_drop
            .spawn(async move {
                let _guard = guard;
                polled_flag.set(true);
            })
            .detach();
    });

    let (_tx, rx) = oneshot::channel::<()>();
    let task = executor.spawn(async move {
        let _on_drop = on_drop;
        rx.await.ok();
    });
    session.turn();
    session.close();

    assert!(nested_dropped.get());
    assert!(!nested_polled.get());
    assert_eq!(task.fallible().now_or_never(), Some(None));
    assert!(session.0.tasks.get().is_empty());
}

#[test]
fn concurrent_off_thread_wakes_cancellations_and_spawns() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |_| {
        notify.send(()).ok();
    });
    let executor = session.executor();
    let sender = executor.to_send();
    let owner_thread = std::thread::current().id();

    let iterations = if cfg!(miri) { 6 } else { 200 };
    let (waker_tx, waker_rx) = flume::unbounded::<std::task::Waker>();
    let mut local_tasks = Vec::new();
    for ix in 0..iterations {
        let mut waker_tx = Some(waker_tx.clone());
        let local_only = Rc::new(ix);
        let task = executor.spawn(std::future::poll_fn(move |cx| {
            assert_eq!(std::thread::current().id(), owner_thread);
            if let Some(waker_tx) = waker_tx.take() {
                waker_tx.send(cx.waker().clone()).unwrap();
                Poll::Pending
            } else {
                Poll::Ready(*local_only)
            }
        }));
        local_tasks.push(task);
    }
    drop(waker_tx);

    let worker_a = std::thread::spawn(move || {
        for (ix, waker) in waker_rx.iter().enumerate() {
            if ix % 3 == 0 {
                waker.wake_by_ref();
                drop(waker);
            } else if ix % 3 == 1 {
                let cloned = waker.clone();
                waker.wake();
                drop(cloned);
            } else {
                waker.wake();
            }
        }
    });

    let worker_b = std::thread::spawn(move || {
        let mut remote = Vec::new();
        for ix in 0..iterations {
            let task = sender.spawn(async move { ix * 2 });
            if ix % 2 == 0 {
                drop(task);
            } else {
                remote.push((ix, task));
            }
        }
        remote
    });

    let mut completed_local = Vec::new();
    for (ix, task) in local_tasks.into_iter().enumerate() {
        if ix % 4 == 0 {
            drop(task);
        } else {
            completed_local.push((ix, task));
        }
    }

    let remote_tasks = worker_b.join().unwrap();
    // Pump until initial polls send all wakers so `worker_a` can finish.
    while !worker_a.is_finished() {
        if turns.try_recv().is_ok() {
            session.turn();
        } else {
            std::thread::yield_now();
        }
    }
    worker_a.join().unwrap();

    while turns.try_recv().is_ok() {
        session.turn();
    }

    for (ix, task) in completed_local {
        assert_eq!(task.now_or_never(), Some(ix));
    }
    for (ix, task) in remote_tasks {
        assert_eq!(task.now_or_never(), Some(ix * 2));
    }
    session.close();
    assert!(session.0.tasks.get().is_empty());
}

/// How [`race_session_end`] ends its session.
#[derive(Clone, Copy, Debug)]
enum SessionEnd {
    Drop,
    Close,
    TurnsThenClose,
}

/// Ends a session on its thread while other threads wake, cancel and spawn its
/// tasks, then checks that every future was dropped, the local ones on the
/// session's thread, and that every awaiter got an answer.
fn race_session_end<M: NotifyMode>(session: LocalSession<M>, end: SessionEnd) {
    use std::{
        sync::{
            Barrier,
            atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        },
        thread::ThreadId,
    };

    const LOCAL_TASKS: usize = 6;
    const REMOTE_TASKS: usize = 6;

    #[derive(Default)]
    struct LocalDrops {
        count: AtomicUsize,
        off_thread: AtomicBool,
    }

    struct LocalOnly {
        owner: ThreadId,
        drops: Arc<LocalDrops>,
        _not_send: PhantomData<Rc<()>>,
    }

    impl Drop for LocalOnly {
        fn drop(&mut self) {
            if std::thread::current().id() != self.owner {
                self.drops.off_thread.store(true, SeqCst);
            }
            self.drops.count.fetch_add(1, SeqCst);
        }
    }

    struct CountDrop(Arc<AtomicUsize>);

    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    let executor = session.executor();
    let sender = executor.to_send();
    let local_drops = Arc::new(LocalDrops::default());
    let (waker_tx, waker_rx) = std::sync::mpsc::channel();
    let mut kept = Vec::new();
    let mut cancelled = Vec::new();
    for ix in 0..LOCAL_TASKS {
        let guard = LocalOnly {
            owner: std::thread::current().id(),
            drops: local_drops.clone(),
            _not_send: PhantomData,
        };
        let waker_tx = waker_tx.clone();
        let mut parked = false;
        let task = executor.spawn(std::future::poll_fn(move |cx| {
            let _guard = &guard;
            if parked {
                return Poll::Ready(ix);
            }
            parked = true;
            waker_tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        }));
        if ix % 2 == 0 {
            kept.push((ix, task.fallible()));
        } else {
            cancelled.push(task);
        }
    }
    drop(executor);
    while session.turn() {}
    let wakers = waker_rx.try_iter().collect::<Vec<_>>();
    assert_eq!(wakers.len(), LOCAL_TASKS);

    let start = Arc::new(Barrier::new(4));
    let waking = std::thread::spawn({
        let start = start.clone();
        move || {
            start.wait();
            for (ix, waker) in wakers.into_iter().enumerate() {
                if ix % 3 == 0 {
                    waker.wake_by_ref();
                } else {
                    waker.wake();
                }
            }
        }
    });
    let cancelling = std::thread::spawn({
        let start = start.clone();
        move || {
            start.wait();
            drop(cancelled);
        }
    });
    let remote_drops = Arc::new(AtomicUsize::new(0));
    let spawning = std::thread::spawn({
        let start = start.clone();
        let remote_drops = remote_drops.clone();
        move || {
            start.wait();
            (0..REMOTE_TASKS)
                .map(|ix| {
                    let guard = CountDrop(remote_drops.clone());
                    let task = sender.spawn(async move {
                        let _guard = guard;
                        ix
                    });
                    (ix, task.fallible())
                })
                .collect::<Vec<_>>()
        }
    });

    start.wait();
    let session = match end {
        SessionEnd::Drop => {
            drop(session);
            None
        }
        SessionEnd::Close => {
            session.close();
            Some(session)
        }
        SessionEnd::TurnsThenClose => {
            for _ in 0..LOCAL_TASKS {
                session.turn();
            }
            session.close();
            Some(session)
        }
    };
    waking.join().unwrap();
    cancelling.join().unwrap();
    let remote = spawning.join().unwrap();
    if let Some(session) = session {
        assert!(session.0.tasks.get().is_empty());
        assert_eq!(session.pending_turns(), 0);
    }

    assert!(
        !local_drops.off_thread.load(SeqCst),
        "a local future was dropped off the session's thread"
    );
    assert_eq!(local_drops.count.load(SeqCst), LOCAL_TASKS);
    assert_eq!(remote_drops.load(SeqCst), REMOTE_TASKS);
    for (ix, task) in kept.into_iter().chain(remote) {
        // Either the task finished before the session ended or it was cancelled.
        let output = task.now_or_never().expect("the awaiter was left waiting");
        assert!(output.is_none_or(|output| output == ix));
    }
}

#[test]
fn ending_a_session_races_off_thread_wakes_cancellations_and_spawns() {
    let rounds = if cfg!(miri) { 2 } else { 100 };
    for _ in 0..rounds {
        for end in [
            SessionEnd::Drop,
            SessionEnd::Close,
            SessionEnd::TurnsThenClose,
        ] {
            race_session_end(LocalSession::new(scheduler(), |_| {}), end);
            race_session_end(LocalSession::with_wake(scheduler(), || {}), end);
        }
    }
}

/// When the thread of a coalesced session stops taking turns.
#[derive(Clone, Copy, Debug)]
enum Yield {
    /// Once nothing is queued, as a dedicated thread does.
    WhenEmpty,
    /// After this many turns, as an event loop with a slice budget does.
    AfterTurns(usize),
}

/// Drives a coalesced session that only takes turns after a wake, while
/// other threads submit a round of work the moment the previous round has run.
/// That is when the session's thread finds its queue empty and rearms.
fn submit_concurrently_to_coalesced_session(yields: Yield) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    const SUBMITTERS: usize = 2;
    // Only reached when a wake is lost.
    const FAILURE_BOUND: Duration = Duration::from_secs(10);
    let rounds = if cfg!(miri) { 20 } else { 500 };

    let wakes = Arc::new(AtomicUsize::new(0));
    let (wake, woken) = std::sync::mpsc::channel();
    let session = LocalSession::with_wake(scheduler(), {
        let wakes = wakes.clone();
        move || {
            wakes.fetch_add(1, SeqCst);
            wake.send(()).ok();
        }
    });
    let executor = session.executor();
    let ran = Arc::new(AtomicUsize::new(0));
    // Lets the submitters go when this thread gives up on them.
    let stop = DropGuard::new(Arc::new(AtomicBool::new(false)), |stop| {
        stop.store(true, SeqCst)
    });
    let submitters = (0..SUBMITTERS)
        .map(|_| {
            let sender = executor.to_send();
            let (request, requests) = flume::unbounded::<()>();
            // Sending a request wakes this task from the submitter's thread.
            executor
                .spawn({
                    let ran = ran.clone();
                    async move {
                        while requests.recv_async().await.is_ok() {
                            ran.fetch_add(1, SeqCst);
                        }
                    }
                })
                .detach();
            let ran = ran.clone();
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                for round in 0..rounds {
                    // No submission of a later round can make up for a lost wake,
                    // as every submitter waits for the whole round to run.
                    while ran.load(SeqCst) < round * SUBMITTERS {
                        if stop.load(SeqCst) {
                            return;
                        }
                        std::thread::yield_now();
                    }
                    if round % 2 == 0 {
                        let ran = ran.clone();
                        sender
                            .spawn(async move {
                                ran.fetch_add(1, SeqCst);
                            })
                            .detach();
                    } else {
                        request.send(()).unwrap();
                    }
                }
                // Dropping `request` any earlier would queue its task once more.
                while ran.load(SeqCst) < rounds * SUBMITTERS && !stop.load(SeqCst) {
                    std::thread::yield_now();
                }
            })
        })
        .collect::<Vec<_>>();

    let mut armed = 1;
    let finished = || ran.load(SeqCst) == rounds * SUBMITTERS;
    while !finished() {
        match yields {
            Yield::WhenEmpty => {
                while session.turn() {}
                match session.rearm_wake() {
                    WakeStatus::MoreWork => continue,
                    WakeStatus::Rearmed => armed += 1,
                }
            }
            Yield::AfterTurns(turns) => {
                for _ in 0..turns {
                    if !session.turn() {
                        break;
                    }
                }
                session.rearm_or_wake();
            }
        }
        if !finished() {
            woken
                .recv_timeout(FAILURE_BOUND)
                .expect("the session's thread was not woken for queued work");
        }
    }
    match yields {
        // Work only sends a wake to a session that is armed.
        Yield::WhenEmpty => assert!(wakes.load(SeqCst) <= armed),
        Yield::AfterTurns(_) => {}
    }
    for submitter in submitters {
        submitter.join().unwrap();
    }
}

#[test]
fn coalesced_session_is_woken_for_work_from_concurrent_submitters() {
    submit_concurrently_to_coalesced_session(Yield::WhenEmpty);
    submit_concurrently_to_coalesced_session(Yield::AfterTurns(1));
    submit_concurrently_to_coalesced_session(Yield::AfterTurns(3));
}

#[test]
fn awaiter_registration_refresh_cleanup_and_concurrent_completion() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::task::{Context, Wake, Waker};

    struct CountingWaker {
        wakes: AtomicUsize,
    }

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.wakes.fetch_add(1, SeqCst);
        }
    }

    fn tracked_waker() -> (Arc<CountingWaker>, Waker) {
        let state = Arc::new(CountingWaker {
            wakes: AtomicUsize::new(0),
        });
        let waker = Waker::from(state.clone());
        (state, waker)
    }

    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();

    // 1. Refreshing awaiter replaces and drops the first waker and wakes only the second.
    let (tx, rx) = oneshot::channel::<i32>();
    let mut task = executor.spawn(async move { rx.await.unwrap() });
    let (first_state, first_waker) = tracked_waker();
    assert_eq!(
        task.poll_unpin(&mut Context::from_waker(&first_waker)),
        Poll::Pending
    );
    drop(first_waker);
    assert_eq!(Arc::strong_count(&first_state), 2);

    let (second_state, second_waker) = tracked_waker();
    assert_eq!(
        task.poll_unpin(&mut Context::from_waker(&second_waker)),
        Poll::Pending
    );
    assert_eq!(
        Arc::strong_count(&first_state),
        1,
        "replaced awaiter waker must drop immediately"
    );
    session.turn();
    tx.send(7).unwrap();
    session.turn();
    assert_eq!(first_state.wakes.load(SeqCst), 0);
    assert_eq!(second_state.wakes.load(SeqCst), 1);
    assert_eq!(
        task.poll_unpin(&mut Context::from_waker(&second_waker)),
        Poll::Ready(7)
    );
    drop(second_waker);
    assert_eq!(Arc::strong_count(&second_state), 1);

    // 2. Dropping or detaching a polled pending task drops its registered awaiter immediately.
    let mut cancelled = executor.spawn(std::future::pending::<i32>());
    let (cancel_state, cancel_waker) = tracked_waker();
    assert_eq!(
        cancelled.poll_unpin(&mut Context::from_waker(&cancel_waker)),
        Poll::Pending
    );
    drop(cancel_waker);
    assert_eq!(Arc::strong_count(&cancel_state), 2);
    drop(cancelled);
    assert_eq!(Arc::strong_count(&cancel_state), 1);

    let (_keep_tx, keep_rx) = oneshot::channel::<()>();
    let mut detached = executor.spawn(async move {
        keep_rx.await.ok();
    });
    let (detach_state, detach_waker) = tracked_waker();
    assert_eq!(
        detached.poll_unpin(&mut Context::from_waker(&detach_waker)),
        Poll::Pending
    );
    drop(detach_waker);
    assert_eq!(Arc::strong_count(&detach_state), 2);
    detached.detach();
    assert_eq!(Arc::strong_count(&detach_state), 1);
    session.turn();

    // 3. Concurrent off-thread `poll` registration vs session completion.
    let iterations = if cfg!(miri) { 8 } else { 200 };
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |_| {
        notify.send(()).ok();
    });
    let executor = session.executor();
    let mut gates = Vec::with_capacity(iterations);
    let mut tasks = Vec::with_capacity(iterations);
    for ix in 0..iterations {
        let (tx, rx) = oneshot::channel::<usize>();
        gates.push((ix, tx));
        tasks.push((ix, executor.spawn(async move { rx.await.unwrap() })));
    }

    let waiter = std::thread::spawn(move || {
        let mut tracked = Vec::with_capacity(tasks.len());
        for (ix, mut task) in tasks {
            let (state_a, waker_a) = tracked_waker();
            let (state_b, waker_b) = tracked_waker();
            let value = loop {
                if let Poll::Ready(val) = task.poll_unpin(&mut Context::from_waker(&waker_a)) {
                    break val;
                }
                if let Poll::Ready(val) = task.poll_unpin(&mut Context::from_waker(&waker_b)) {
                    break val;
                }
                std::thread::yield_now();
            };
            assert_eq!(value, ix);
            drop((waker_a, waker_b));
            tracked.push((state_a, state_b));
        }
        tracked
    });

    for (ix, tx) in gates {
        tx.send(ix).unwrap();
        while turns.try_recv().is_ok() {
            session.turn();
        }
    }
    while !waiter.is_finished() {
        if turns.try_recv().is_ok() {
            session.turn();
        } else {
            std::thread::yield_now();
        }
    }
    let tracked = waiter.join().unwrap();
    for (state_a, state_b) in tracked {
        assert_eq!(Arc::strong_count(&state_a), 1);
        assert_eq!(Arc::strong_count(&state_b), 1);
    }
    session.close();
    assert!(session.0.tasks.get().is_empty());
}

#[test]
fn notify_panics_do_not_leak_or_corrupt_tasks() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

    let fail_notify = Arc::new(AtomicBool::new(false));
    let fail_flag = fail_notify.clone();
    let session = LocalSession::new(scheduler(), move |_| {
        if fail_flag.load(SeqCst) {
            panic!("notify panicked");
        }
    });
    let executor = session.executor();
    let sender = executor.to_send();

    // 1. `notify` panics during `spawn_local` and `spawn_remote`.
    let local_res = Arc::new(());
    let local_clone = local_res.clone();
    fail_notify.store(true, SeqCst);
    let err = panic::catch_unwind(AssertUnwindSafe(|| {
        executor.spawn(async move {
            let _keep = local_clone;
            42
        })
    }));
    assert!(err.is_err());
    fail_notify.store(false, SeqCst);
    session.turn();
    assert_eq!(Arc::strong_count(&local_res), 1);

    let remote_res = Arc::new(());
    let remote_clone = remote_res.clone();
    fail_notify.store(true, SeqCst);
    let err = panic::catch_unwind(AssertUnwindSafe(|| {
        sender.spawn(async move {
            let _keep = remote_clone;
            42
        })
    }));
    assert!(err.is_err());
    fail_notify.store(false, SeqCst);
    session.turn();
    assert_eq!(Arc::strong_count(&remote_res), 1);

    // 2. `notify` panics during `detach` of a parked wakerless task.
    let detach_res = Arc::new(());
    let detach_clone = detach_res.clone();
    let task = executor.spawn(async move {
        let _keep = detach_clone;
        std::future::pending::<()>().await;
    });
    session.turn();
    fail_notify.store(true, SeqCst);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| task.detach())).is_err());
    fail_notify.store(false, SeqCst);
    assert_eq!(Arc::strong_count(&detach_res), 2);
    session.turn();
    assert_eq!(Arc::strong_count(&detach_res), 1);

    // 3. `notify` panics during `drop(task)` of a parked task.
    let cancel_res = Arc::new(());
    let cancel_clone = cancel_res.clone();
    let task = executor.spawn(async move {
        let _keep = cancel_clone;
        std::future::pending::<()>().await;
    });
    session.turn();
    fail_notify.store(true, SeqCst);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| drop(task))).is_err());
    fail_notify.store(false, SeqCst);
    assert_eq!(Arc::strong_count(&cancel_res), 2);
    session.turn();
    assert_eq!(Arc::strong_count(&cancel_res), 1);

    // 4. `notify` panics during `waker.wake_by_ref()` and `waker.wake()`.
    let wake_res = Arc::new(());
    let wake_clone = wake_res.clone();
    let (waker_tx, waker_rx) = std::sync::mpsc::channel();
    let mut waker_tx = Some(waker_tx);
    let task = executor.spawn(std::future::poll_fn(move |cx| {
        let _keep = &wake_clone;
        if let Some(tx) = waker_tx.take() {
            tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        } else {
            Poll::Ready(99)
        }
    }));
    session.turn();
    let waker = waker_rx.recv().unwrap();

    fail_notify.store(true, SeqCst);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())).is_err());
    fail_notify.store(false, SeqCst);

    session.turn();
    assert_eq!(task.now_or_never(), Some(99));

    // Second task to test `waker.wake()` panic specifically when unqueued.
    let (waker_tx2, waker_rx2) = std::sync::mpsc::channel();
    let mut waker_tx2 = Some(waker_tx2);
    let task2 = executor.spawn(std::future::poll_fn(move |cx| {
        if let Some(tx) = waker_tx2.take() {
            tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        } else {
            Poll::Ready(7)
        }
    }));
    session.turn();
    let waker2 = waker_rx2.recv().unwrap();
    fail_notify.store(true, SeqCst);
    assert!(panic::catch_unwind(AssertUnwindSafe(|| waker2.wake())).is_err());
    fail_notify.store(false, SeqCst);
    session.turn();
    assert_eq!(task2.now_or_never(), Some(7));
    drop((waker, executor, sender));
    assert_eq!(Arc::strong_count(&wake_res), 1);
    assert!(session.0.tasks.get().is_empty());
    assert_eq!(
        Arc::strong_count(&session.0.inbox),
        1,
        "panicking notify must not leak any TaskCell allocation"
    );
}

#[test]
fn coalesced_wake_synchronizes_memory_with_next_poll() {
    use std::cell::UnsafeCell;
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

    struct SharedSlot(UnsafeCell<usize>);
    // SAFETY: Synchronized solely via `Waker::wake_by_ref` / `Waker::wake` happens-before `Future::poll`.
    unsafe impl Sync for SharedSlot {}

    for by_value in [false, true] {
        let session = LocalSession::new(scheduler(), |_| {});
        let executor = session.executor();
        let slot = Arc::new(SharedSlot(UnsafeCell::new(0)));
        let slot_for_task = slot.clone();
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();
        let mut first = true;

        let task = executor.spawn(std::future::poll_fn(move |cx| {
            if first {
                first = false;
                waker_tx.send(cx.waker().clone()).unwrap();
                Poll::Pending
            } else {
                // SAFETY: Producer wrote before waking; the wake must synchronize-with this poll
                // even when `QUEUED` was already set by an earlier wake.
                let observed = unsafe { *slot_for_task.0.get() };
                Poll::Ready(observed)
            }
        }));

        session.turn();
        let waker = Arc::new(waker_rx.recv().unwrap());
        // Queue the task once BEFORE the producer writes to `slot`.
        waker.wake_by_ref();

        let slot_for_producer = slot;
        let woke = Arc::new(AtomicBool::new(false));
        let woke_for_producer = woke.clone();
        let waker_for_producer = if by_value {
            Err((*waker).clone())
        } else {
            Ok(waker.clone())
        };
        let producer = std::thread::spawn(move || {
            // SAFETY: Exclusive write prior to waking.
            unsafe { *slot_for_producer.0.get() = 1234 };
            match &waker_for_producer {
                Ok(shared) => shared.wake_by_ref(),
                Err(_) => {}
            }
            if let Err(owned) = waker_for_producer {
                owned.wake();
            }
            // `Relaxed` intentionally creates NO happens-before edge; only the wake can!
            woke_for_producer.store(true, Relaxed);
            // Keep `waker_for_producer` (`Ok(shared)`) alive until main thread finishes `turn()`
            // so `Arc::drop` / `Waker::drop` cannot mask a missing `Release` in `wake_by_ref`.
            while woke_for_producer.load(Relaxed) {
                std::thread::yield_now();
            }
        });

        while !woke.load(Relaxed) {
            std::thread::yield_now();
        }
        session.turn();
        woke.store(false, Relaxed);
        producer.join().unwrap();
        drop(waker);
        assert_eq!(task.now_or_never(), Some(1234));
    }
}

#[test]
fn waker_identity_and_stale_clones_after_completion_or_close() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    let notifications = Arc::new(AtomicUsize::new(0));
    let notify_count = notifications.clone();
    let session = LocalSession::new(scheduler(), move |_| {
        notify_count.fetch_add(1, SeqCst);
    });
    let executor = session.executor();

    // 1. Waker `will_wake` identity across clones and across polls.
    let (waker_tx, waker_rx) = std::sync::mpsc::channel();
    let mut previous_waker: Option<std::task::Waker> = None;
    let task = executor.spawn(std::future::poll_fn(move |cx| {
        let cloned = cx.waker().clone();
        assert!(cx.waker().will_wake(&cloned));
        assert!(cloned.will_wake(cx.waker()));
        if let Some(prev) = previous_waker.take() {
            assert!(cx.waker().will_wake(&prev));
            assert!(prev.will_wake(cx.waker()));
            waker_tx.send((prev, cloned)).unwrap();
            Poll::Ready(55)
        } else {
            previous_waker = Some(cloned.clone());
            waker_tx.send((cloned, cx.waker().clone())).unwrap();
            Poll::Pending
        }
    }));
    assert_eq!(notifications.load(SeqCst), 1);
    session.turn();
    let (w1, w2) = waker_rx.recv().unwrap();
    assert!(w1.will_wake(&w2));

    let w3 = w1.clone();
    let w4 = w3.clone();
    w4.wake();
    assert_eq!(notifications.load(SeqCst), 2);
    session.turn();
    assert_eq!(task.now_or_never(), Some(55));
    let (w5, w6) = waker_rx.recv().unwrap();

    // Waking or dropping stale wakers on a completed task never notifies again.
    let before = notifications.load(SeqCst);
    w1.wake_by_ref();
    w2.wake();
    w3.wake();
    drop((w1, w5, w6));
    assert_eq!(notifications.load(SeqCst), before);

    // 2. Detaching while external wakers exist keeps the future alive until the LAST waker drops.
    let future_res = Arc::new(());
    let future_clone = future_res.clone();
    let (park_tx, park_rx) = std::sync::mpsc::channel();
    let mut parked = false;
    let detached = executor.spawn(std::future::poll_fn(move |cx| {
        let _keep = &future_clone;
        if !parked {
            parked = true;
            park_tx.send(cx.waker().clone()).unwrap();
        }
        Poll::<()>::Pending
    }));
    session.turn();
    let hold_a = park_rx.recv().unwrap();
    let hold_b = hold_a.clone();

    let before = notifications.load(SeqCst);
    detached.detach();
    assert_eq!(notifications.load(SeqCst), before);
    assert_eq!(Arc::strong_count(&future_res), 2);
    assert_eq!(session.0.tasks.get().len, 1);

    drop(hold_a);
    assert_eq!(notifications.load(SeqCst), before);
    assert_eq!(Arc::strong_count(&future_res), 2);

    // Dropping the final waker off-thread schedules cleanup on the session thread.
    std::thread::spawn(move || drop(hold_b)).join().unwrap();
    assert_eq!(notifications.load(SeqCst), before + 1);
    assert_eq!(Arc::strong_count(&future_res), 2);
    session.turn();
    assert_eq!(Arc::strong_count(&future_res), 1);
    assert!(session.0.tasks.get().is_empty());

    // 3. Waking a stale waker after a queued turn was dropped by `session.close()` is a no-op.
    let (close_tx, close_rx) = std::sync::mpsc::channel();
    let mut sent = false;
    let closed_task = executor.spawn(std::future::poll_fn(move |cx| {
        if !sent {
            sent = true;
            close_tx.send(cx.waker().clone()).unwrap();
        }
        Poll::<()>::Pending
    }));
    session.turn();
    let stale_after_close = close_rx.recv().unwrap();
    closed_task.detach();
    stale_after_close.wake_by_ref();
    session.close();
    let after_close = notifications.load(SeqCst);
    stale_after_close.wake_by_ref();
    stale_after_close.wake();
    assert_eq!(notifications.load(SeqCst), after_close);
}

#[test]
fn task_and_fallible_task_lifecycle_permutations_and_repoll() {
    use std::marker::PhantomPinned;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::task::{Context, Waker};

    #[derive(Default)]
    struct Counts {
        polls: AtomicUsize,
        future_drops: AtomicUsize,
        output_drops: AtomicUsize,
    }

    struct TrackedOutput(Arc<Counts>);
    impl Drop for TrackedOutput {
        fn drop(&mut self) {
            self.0.output_drops.fetch_add(1, SeqCst);
        }
    }

    struct PinnedPending {
        counts: Arc<Counts>,
        _pin: PhantomPinned,
    }

    impl Future for PinnedPending {
        type Output = TrackedOutput;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.counts.polls.fetch_add(1, SeqCst);
            Poll::Pending
        }
    }

    impl Drop for PinnedPending {
        fn drop(&mut self) {
            self.counts.future_drops.fetch_add(1, SeqCst);
        }
    }

    // 1. `detached.rs` 2x2 matrix: poll_before_detach x run_cleanup_vs_close.
    let waker = Waker::noop();
    for poll_before_detach in [false, true] {
        for run_cleanup in [false, true] {
            let counts = Arc::new(Counts::default());
            let (notify, turns) = flume::unbounded();
            let session = LocalSession::new(scheduler(), move |_| {
                notify.send(()).ok();
            });
            let mut task = session.executor().spawn(PinnedPending {
                counts: counts.clone(),
                _pin: PhantomPinned,
            });
            assert_eq!(turns.drain().count(), 1);

            if poll_before_detach {
                assert!(
                    task.poll_unpin(&mut Context::from_waker(&waker))
                        .is_pending()
                );
            }
            task.detach();
            assert_eq!(turns.len(), 0);

            // First turn polls the future once, sees no remaining wakers/awaiter, and drops it immediately.
            if run_cleanup {
                session.turn();
            } else {
                session.close();
            }
            let expected_polls = usize::from(run_cleanup);
            assert_eq!(counts.polls.load(SeqCst), expected_polls);
            assert_eq!(counts.future_drops.load(SeqCst), 1);
            assert_eq!(counts.output_drops.load(SeqCst), 0);
            assert!(turns.is_empty());
        }
    }

    // 2. Polling `Task` and `FallibleTask` twice after completion (`join_twice`), plus detach/drop permutations.
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();

    let counts = Arc::new(Counts::default());
    let counts_for_fut = counts.clone();
    let mut task = executor.spawn(async move {
        counts_for_fut.polls.fetch_add(1, SeqCst);
        TrackedOutput(counts_for_fut)
    });
    assert!(
        task.poll_unpin(&mut Context::from_waker(&waker))
            .is_pending()
    );
    session.turn();
    let Poll::Ready(out) = task.poll_unpin(&mut Context::from_waker(&waker)) else {
        panic!("completed task must return Ready");
    };
    assert_eq!(counts.output_drops.load(SeqCst), 0);
    drop(out);
    assert_eq!(counts.output_drops.load(SeqCst), 1);
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = task.poll_unpin(&mut Context::from_waker(&waker));
        }))
        .is_err()
    );
    task.detach();
    assert_eq!(counts.output_drops.load(SeqCst), 1);

    let counts = Arc::new(Counts::default());
    let counts_for_fut = counts.clone();
    let mut fallible = executor
        .spawn(async move {
            counts_for_fut.polls.fetch_add(1, SeqCst);
            TrackedOutput(counts_for_fut)
        })
        .fallible();
    session.turn();
    let Poll::Ready(Some(out)) = fallible.poll_unpin(&mut Context::from_waker(&waker)) else {
        panic!("completed fallible task must return Some");
    };
    drop(out);
    assert!(
        fallible
            .poll_unpin(&mut Context::from_waker(&waker))
            .map(|opt| opt.is_none())
            == Poll::Ready(true)
    );
    fallible.detach();
    assert_eq!(counts.output_drops.load(SeqCst), 1);

    // 3. Re-entrant `Inbox` calls inside `notify` do not deadlock.
    let slot: Arc<parking_lot::Mutex<Option<crate::SendLocalExecutor>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let slot_for_notify = slot.clone();
    let reentrant_spawned = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let spawned_flag = reentrant_spawned.clone();
    let session = LocalSession::new(scheduler(), move |_| {
        let sender = slot_for_notify.lock().take();
        if let Some(sender) = sender {
            let spawned_flag = spawned_flag.clone();
            sender
                .spawn(async move {
                    spawned_flag.store(true, SeqCst);
                })
                .detach();
        }
    });
    let executor = session.executor();
    *slot.lock() = Some(executor.to_send());
    let root = executor.spawn(async { 11 });
    session.turn();
    session.turn();
    assert_eq!(root.now_or_never(), Some(11));
    assert!(reentrant_spawned.load(SeqCst));
}

#[test]
fn barrier_synchronized_races_during_active_poll_and_panic() {
    use std::pin::Pin;
    use std::sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    use std::task::{Context, Wake, Waker};

    struct ChannelWake(flume::Sender<()>);
    impl Wake for ChannelWake {
        fn wake(self: Arc<Self>) {
            self.0.send(()).ok();
        }
    }

    // 1. `cancel_waits_for_panicking_future_to_drop` (async-task #119 / #121):
    // While a panicking future's `Drop` is running, `is_ready()` must remain `false`
    // and `FallibleTask::poll` must stay `Poll::Pending` until `Drop` completes.
    struct PanickingWithSlowDrop {
        barrier: Arc<Barrier>,
    }

    impl Future for PanickingWithSlowDrop {
        type Output = i32;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<i32> {
            self.barrier.wait(); // (1) entered poll
            self.barrier.wait(); // (2) proceed to panic
            panic!("poll boom");
        }
    }

    impl Drop for PanickingWithSlowDrop {
        fn drop(&mut self) {
            self.barrier.wait(); // (3) entered Future::drop
            self.barrier.wait(); // (4) allow Future::drop to finish
        }
    }

    let barrier = Arc::new(Barrier::new(2));
    let (notify, turns) = flume::unbounded();
    let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler(), move |_| {
        notify.send(()).ok();
    });
    let mut task = dedicated.spawn(PanickingWithSlowDrop {
        barrier: barrier.clone(),
    });
    let worker = std::thread::spawn(move || {
        let session = seed.start();
        let _ = turns.recv();
        session.turn();
        session.close();
    });

    barrier.wait(); // (1) in poll
    assert!(!task.is_ready());
    let (wake_tx, wake_rx) = flume::unbounded();
    let await_waker = Waker::from(Arc::new(ChannelWake(wake_tx)));
    assert!(
        task.poll_unpin(&mut Context::from_waker(&await_waker))
            .is_pending()
    );
    barrier.wait(); // (2) trigger panic -> enters `complete_on_session` -> `drop(old_stage)`
    barrier.wait(); // (3) now paused mid-`Future::drop`!

    assert!(
        !task.is_ready(),
        "is_ready must remain false until Future::drop finishes"
    );
    let mut fallible = task.fallible();
    assert!(
        fallible
            .poll_unpin(&mut Context::from_waker(&await_waker))
            .is_pending()
    );
    assert!(wake_rx.is_empty());

    barrier.wait(); // (4) let `Future::drop` finish
    worker.join().unwrap();
    drop(dedicated);
    assert!(wake_rx.try_recv().is_ok());
    let err = panic::catch_unwind(AssertUnwindSafe(|| {
        fallible.poll_unpin(&mut Context::from_waker(&await_waker))
    }))
    .unwrap_err();
    assert_eq!(err.downcast_ref::<&str>(), Some(&"poll boom"));

    // 2. Concurrent off-thread `drop(task)`, `task.detach()`, and `waker.wake()` mid-poll
    // across `Poll::Pending`, `Poll::Ready(Out)`, and `panic!`.
    #[derive(Clone, Copy)]
    enum Outcome {
        PendingThenReady,
        Ready,
        Panic,
    }

    #[derive(Clone, Copy)]
    enum Action {
        Cancel,
        Detach,
        WakeAndCancel,
        CancelAndWake,
        WakeDuringPending,
        WakeByValueDuringPending,
        TryJoin,
    }

    for (outcome, action) in [
        (Outcome::PendingThenReady, Action::WakeDuringPending),
        (Outcome::PendingThenReady, Action::WakeByValueDuringPending),
        (Outcome::PendingThenReady, Action::Cancel),
        (Outcome::PendingThenReady, Action::WakeAndCancel),
        (Outcome::PendingThenReady, Action::CancelAndWake),
        (Outcome::Ready, Action::Cancel),
        (Outcome::Ready, Action::Detach),
        (Outcome::Ready, Action::WakeAndCancel),
        (Outcome::Ready, Action::CancelAndWake),
        (Outcome::Ready, Action::TryJoin),
        (Outcome::Panic, Action::Cancel),
        (Outcome::Panic, Action::Detach),
        (Outcome::Panic, Action::WakeAndCancel),
        (Outcome::Panic, Action::CancelAndWake),
        (Outcome::Panic, Action::TryJoin),
    ] {
        let barrier = Arc::new(Barrier::new(2));
        let future_drops = Arc::new(AtomicUsize::new(0));
        let output_drops = Arc::new(AtomicUsize::new(0));
        let polls = Arc::new(AtomicUsize::new(0));
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();

        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, SeqCst);
            }
        }

        let fut_drop_guard = DropCounter(future_drops.clone());
        let out_drops_for_fut = output_drops.clone();
        let polls_for_fut = polls.clone();
        let barrier_for_fut = barrier.clone();
        let mut first_poll = true;

        let (notify, turns) = flume::unbounded();
        let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler(), move |_| {
            notify.send(()).ok();
        });
        let mut task = dedicated.spawn(std::future::poll_fn(move |cx| {
            let _fut_guard = &fut_drop_guard;
            let poll_ix = polls_for_fut.fetch_add(1, SeqCst);
            if first_poll {
                first_poll = false;
                waker_tx.send(cx.waker().clone()).unwrap();
                barrier_for_fut.wait(); // (A) mid-poll
                barrier_for_fut.wait(); // (B) resume after off-thread action
            }
            match outcome {
                Outcome::PendingThenReady if poll_ix == 0 => Poll::Pending,
                Outcome::PendingThenReady | Outcome::Ready => {
                    Poll::Ready(DropCounter(out_drops_for_fut.clone()))
                }
                Outcome::Panic => panic!("mid-poll panic"),
            }
        }));

        let worker = std::thread::spawn(move || {
            let session = seed.start();
            while turns.try_recv().is_ok() {
                session.turn();
            }
            // Wait for at least the first turn if `try_recv` raced before initial push finished.
            if polls.load(SeqCst) == 0
                && let Ok(()) = turns.recv()
            {
                session.turn();
            }
            while turns.try_recv().is_ok() {
                session.turn();
            }
            session.close();
            polls.load(SeqCst)
        });

        let waker = waker_rx.recv().unwrap();
        barrier.wait(); // (A) future is mid-poll on `worker`

        match action {
            Action::Cancel => {
                drop(task);
                drop(waker);
                assert_eq!(future_drops.load(SeqCst), 0);
                barrier.wait(); // (B)
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 1);
                assert_eq!(future_drops.load(SeqCst), 1);
                let expected_out = match outcome {
                    Outcome::Ready => 1,
                    Outcome::PendingThenReady | Outcome::Panic => 0,
                };
                assert_eq!(output_drops.load(SeqCst), expected_out);
            }
            Action::Detach => {
                task.detach();
                drop(waker);
                assert_eq!(future_drops.load(SeqCst), 0);
                barrier.wait(); // (B)
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 1);
                assert_eq!(future_drops.load(SeqCst), 1);
                let expected_out = match outcome {
                    Outcome::Ready => 1,
                    Outcome::PendingThenReady | Outcome::Panic => 0,
                };
                assert_eq!(output_drops.load(SeqCst), expected_out);
            }
            Action::WakeAndCancel => {
                waker.wake();
                drop(task);
                assert_eq!(future_drops.load(SeqCst), 0);
                barrier.wait(); // (B)
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 1);
                assert_eq!(future_drops.load(SeqCst), 1);
                let expected_out = match outcome {
                    Outcome::Ready => 1,
                    Outcome::PendingThenReady | Outcome::Panic => 0,
                };
                assert_eq!(output_drops.load(SeqCst), expected_out);
            }
            Action::CancelAndWake => {
                drop(task);
                waker.wake();
                assert_eq!(future_drops.load(SeqCst), 0);
                barrier.wait(); // (B)
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 1);
                assert_eq!(future_drops.load(SeqCst), 1);
                let expected_out = match outcome {
                    Outcome::Ready => 1,
                    Outcome::PendingThenReady | Outcome::Panic => 0,
                };
                assert_eq!(output_drops.load(SeqCst), expected_out);
            }
            Action::WakeDuringPending => {
                waker.wake_by_ref();
                drop(waker);
                barrier.wait(); // (B)
                let out = futures::executor::block_on(task);
                drop(out);
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 2);
                assert_eq!(future_drops.load(SeqCst), 1);
                assert_eq!(output_drops.load(SeqCst), 1);
            }
            Action::WakeByValueDuringPending => {
                waker.wake();
                barrier.wait(); // (B)
                let out = futures::executor::block_on(task);
                drop(out);
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 2);
                assert_eq!(future_drops.load(SeqCst), 1);
                assert_eq!(output_drops.load(SeqCst), 1);
            }
            Action::TryJoin => {
                let (wake_tx, wake_rx) = flume::unbounded();
                let await_waker = Waker::from(Arc::new(ChannelWake(wake_tx)));
                assert!(
                    task.poll_unpin(&mut Context::from_waker(&await_waker))
                        .is_pending()
                );
                assert!(wake_rx.is_empty());
                drop(waker);
                barrier.wait(); // (B)
                let total_polls = worker.join().unwrap();
                assert_eq!(total_polls, 1);
                assert!(wake_rx.try_recv().is_ok());
                match outcome {
                    Outcome::Ready => {
                        let out = futures::executor::block_on(task);
                        assert_eq!(output_drops.load(SeqCst), 0);
                        drop(out);
                        assert_eq!(output_drops.load(SeqCst), 1);
                    }
                    Outcome::Panic => {
                        let err = panic::catch_unwind(|| futures::executor::block_on(task));
                        assert!(err.is_err());
                        assert_eq!(output_drops.load(SeqCst), 0);
                    }
                    Outcome::PendingThenReady => {
                        unreachable!("TryJoin only paired with Ready/Panic")
                    }
                }
                assert_eq!(future_drops.load(SeqCst), 1);
            }
        }
        drop(dedicated);
    }
}

#[test]
fn destructor_and_awaiter_waker_panics_clean_up_without_leaking() {
    use std::pin::Pin;
    use std::task::{Context, RawWaker, RawWakerVTable, Waker};

    struct PanicOnDrop {
        _resource: Arc<()>,
        should_panic: bool,
    }
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            if self.should_panic {
                panic!("destructor boom");
            }
        }
    }

    // 1. Future whose `Drop` panics on completion, cancellation, and `session.close()`,
    // plus self-waking inside `Future::drop`.
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();

    // 1a. Future::drop panics after Poll::Ready; also calls `waker.wake_by_ref()` inside Drop.
    let res = Arc::new(());
    let stored_waker: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
    let waker_in_drop = stored_waker.clone();
    let on_drop = DropGuard::new((res.clone(), waker_in_drop), |(res, waker_slot)| {
        if let Some(waker) = waker_slot.borrow_mut().take() {
            waker.wake_by_ref();
            waker.wake();
        }
        drop(res);
        panic!("future drop boom");
    });
    let task = executor.spawn(std::future::poll_fn(move |cx| {
        let _on_drop = &on_drop;
        *stored_waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Ready(123)
    }));
    assert!(panic::catch_unwind(AssertUnwindSafe(|| session.turn())).is_err());
    assert!(task.is_ready());
    assert_eq!(task.fallible().now_or_never(), Some(None));
    assert_eq!(Arc::strong_count(&res), 1);
    assert!(session.0.tasks.get().is_empty());

    // 1b. Future::drop panics during `session.close()`; remaining tasks still drop when `session` drops.
    let res1 = Arc::new(());
    let res2 = Arc::new(());
    let r1 = res1.clone();
    let r2 = res2.clone();
    let close_session = LocalSession::new(scheduler(), |_| {});
    let close_exec = close_session.executor();
    let _t1 = close_exec.spawn(async move {
        let _bomb = PanicOnDrop {
            _resource: r1,
            should_panic: true,
        };
        std::future::pending::<()>().await;
    });
    let _t2 = close_exec.spawn(async move {
        let _survivor = r2;
        std::future::pending::<()>().await;
    });
    close_session.turn();
    close_session.turn();
    assert!(panic::catch_unwind(AssertUnwindSafe(|| close_session.close())).is_err());
    drop((_t1, _t2, close_exec, close_session));
    assert_eq!(Arc::strong_count(&res1), 1);
    assert_eq!(Arc::strong_count(&res2), 1);

    // 2. Output::drop panics when completed output is abandoned (before or after completion).
    let out_res = Arc::new(());
    let out_clone = out_res.clone();
    let task = executor.spawn(async move {
        PanicOnDrop {
            _resource: out_clone,
            should_panic: true,
        }
    });
    session.turn();
    assert!(panic::catch_unwind(AssertUnwindSafe(|| drop(task))).is_err());
    assert_eq!(Arc::strong_count(&out_res), 1);

    let out_res2 = Arc::new(());
    let out_clone2 = out_res2.clone();
    let task2 = executor.spawn(async move {
        PanicOnDrop {
            _resource: out_clone2,
            should_panic: true,
        }
    });
    task2.detach();
    assert!(panic::catch_unwind(AssertUnwindSafe(|| session.turn())).is_err());
    assert_eq!(Arc::strong_count(&out_res2), 1);

    // 3. Awaiter `Waker::clone` panicking during `poll_output` and `Waker::wake` panicking
    // during `complete_on_session`, `drop_in_session`, and `drop_queued`.
    static CLONE_PANIC_VTABLE: RawWakerVTable =
        RawWakerVTable::new(|_| panic!("awaiter clone boom"), |_| {}, |_| {}, |_| {});
    // SAFETY: Stateless vtable.
    let clone_panic_waker =
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &CLONE_PANIC_VTABLE)) };

    let res = Arc::new(());
    let res_clone = res.clone();
    let mut task = executor.spawn(async move {
        let _keep = res_clone;
        77
    });
    assert!(
        panic::catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut task).poll(&mut Context::from_waker(&clone_panic_waker));
        }))
        .is_err()
    );
    session.turn();
    assert_eq!(task.now_or_never(), Some(77));
    assert_eq!(Arc::strong_count(&res), 1);

    /// # Safety
    ///
    /// `ptr` must be null or a valid `Arc::into_raw` pointer for `Arc<()>`.
    unsafe fn wake_panic_clone(ptr: *const ()) -> RawWaker {
        if !ptr.is_null() {
            // SAFETY: `ptr` is an `Arc<()>` raw pointer when non-null.
            unsafe { Arc::increment_strong_count(ptr.cast::<()>()) };
        }
        RawWaker::new(ptr, &WAKE_PANIC_VTABLE)
    }
    /// # Safety
    ///
    /// `ptr` must be null or transfer ownership of one `Arc::into_raw` count for `Arc<()>`.
    unsafe fn wake_panic_wake(ptr: *const ()) {
        if !ptr.is_null() {
            // SAFETY: Consumes one `Arc<()>` ref before panicking.
            unsafe { drop(Arc::from_raw(ptr.cast::<()>())) };
        }
        panic!("awaiter wake boom");
    }
    /// # Safety
    ///
    /// `ptr` must be null or transfer ownership of one `Arc::into_raw` count for `Arc<()>`.
    unsafe fn wake_panic_drop(ptr: *const ()) {
        if !ptr.is_null() {
            // SAFETY: Consumes one `Arc<()>` ref.
            unsafe { drop(Arc::from_raw(ptr.cast::<()>())) };
        }
    }
    static WAKE_PANIC_VTABLE: RawWakerVTable = RawWakerVTable::new(
        wake_panic_clone,
        wake_panic_wake,
        |_| panic!("awaiter wake_by_ref boom"),
        wake_panic_drop,
    );

    // 3a. Awaiter `wake` panics in `drop_queued` (`SessionSeed` dropped before start).
    let waker_res = Arc::new(());
    // SAFETY: `Arc::into_raw` matches `WAKE_PANIC_VTABLE`'s reference management.
    let wake_panic_waker = unsafe {
        Waker::from_raw(RawWaker::new(
            Arc::into_raw(waker_res.clone()).cast::<()>(),
            &WAKE_PANIC_VTABLE,
        ))
    };
    let seed_res = Arc::new(());
    let seed_res_clone = seed_res.clone();
    let (handle, seed) = SessionSeed::new(SessionId::next(), scheduler(), |_| {});
    let weak_inbox = Arc::downgrade(&seed.unstarted.inbox);
    let mut seeded_task = handle.spawn(PanicTarget::Awaiter, move |_| {
        let _keep = seed_res_clone;
        async { 1 }
    });
    drop(handle);
    assert!(
        seeded_task
            .poll_output(&mut Context::from_waker(&wake_panic_waker))
            .is_pending()
    );
    assert!(panic::catch_unwind(AssertUnwindSafe(|| drop(seed))).is_err());
    drop(seeded_task);
    drop(wake_panic_waker);
    assert_eq!(Arc::strong_count(&seed_res), 1);
    assert_eq!(Arc::strong_count(&waker_res), 1);
    assert_eq!(
        weak_inbox.strong_count(),
        0,
        "TaskCell must deallocate even when awaiter wake panics in drop_queued"
    );
}

#[test]
fn off_thread_awaiters_wake_when_session_closes_and_cancelled_task_panics_on_await() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::task::{Context, Wake, Waker};

    struct ThreadUnpark {
        thread: std::thread::Thread,
        woken: AtomicBool,
    }

    impl Wake for ThreadUnpark {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, SeqCst);
            self.thread.unpark();
        }
    }

    fn park_until_ready<F: Future + Unpin>(mut fut: F, registered: flume::Sender<()>) -> F::Output {
        let unpark = Arc::new(ThreadUnpark {
            thread: std::thread::current(),
            woken: AtomicBool::new(false),
        });
        let waker = Waker::from(unpark.clone());
        let mut cx = Context::from_waker(&waker);
        let mut notified_main = false;
        loop {
            if let Poll::Ready(out) = fut.poll_unpin(&mut cx) {
                return out;
            }
            if !notified_main {
                notified_main = true;
                registered.send(()).unwrap();
            }
            while !unpark.woken.swap(false, SeqCst) {
                std::thread::park();
            }
        }
    }

    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();
    let panic_on_cancel = executor.spawn(std::future::pending::<i32>());
    let none_on_cancel = executor.spawn(std::future::pending::<i32>()).fallible();
    session.turn();
    session.turn();

    let (reg_tx, reg_rx) = flume::unbounded();
    let reg_a = reg_tx.clone();
    // Note: `panic::catch_unwind` without `AssertUnwindSafe` also verifies `Task<i32>: UnwindSafe`.
    let join_infallible = std::thread::spawn(move || {
        panic::catch_unwind(move || park_until_ready(panic_on_cancel, reg_a))
    });
    let join_fallible = std::thread::spawn(move || park_until_ready(none_on_cancel, reg_tx));

    reg_rx.recv().unwrap();
    reg_rx.recv().unwrap();

    session.close();

    let err = join_infallible.join().unwrap().unwrap_err();
    let msg = err
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| err.downcast_ref::<String>().map(String::as_str));
    assert_eq!(msg, Some("task was polled after it was cancelled"));
    assert_eq!(join_fallible.join().unwrap(), None);
}

#[test]
fn close_at_exit_leaves_awaiters_pending_and_resolves_fallible_ones() {
    use std::sync::mpsc;
    use std::task::{Context, Wake, Waker};

    struct SendOnWake(mpsc::Sender<()>);

    impl Wake for SendOnWake {
        fn wake(self: Arc<Self>) {
            self.0.send(()).ok();
        }
    }

    struct DropOn(std::thread::ThreadId, mpsc::Sender<()>);

    impl Drop for DropOn {
        fn drop(&mut self) {
            assert_eq!(std::thread::current().id(), self.0);
            self.1.send(()).unwrap();
        }
    }

    let noop = &mut Context::from_waker(Waker::noop());
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();
    let (dropped, drops) = mpsc::channel();
    let mut parked = executor.spawn({
        let dropped = DropOn(std::thread::current().id(), dropped);
        async move {
            let _dropped = dropped;
            std::future::pending::<i32>().await
        }
    });
    let mut fallible = executor.spawn(std::future::pending::<i32>()).fallible();
    session.turn();
    session.turn();

    // Like a background task that awaits the parked one across quit.
    let (registered, registrations) = mpsc::channel();
    let awaiter = std::thread::spawn(move || {
        let (woken, wakes) = mpsc::channel();
        let waker = Waker::from(Arc::new(SendOnWake(woken)));
        let cx = &mut Context::from_waker(&waker);
        assert!(parked.poll_unpin(cx).is_pending());
        assert!(fallible.poll_unpin(cx).is_pending());
        registered.send(()).unwrap();
        // Closing wakes both, so the fallible one finds out.
        wakes.recv().unwrap();
        wakes.recv().unwrap();
        assert_eq!(fallible.poll_unpin(cx), Poll::Ready(None));
        assert!(parked.poll_unpin(cx).is_pending());
        parked
    });
    registrations.recv().unwrap();

    session.close_at_exit();
    drops.try_recv().unwrap();
    let mut parked = awaiter.join().unwrap();

    // Tasks that arrive afterwards behave like the ones that were cancelled.
    let mut local = executor.spawn(async { 1 });
    assert!(local.poll_unpin(noop).is_pending());
    assert_eq!(
        executor.spawn(async { 1 }).fallible().poll_unpin(noop),
        Poll::Ready(None)
    );
    let send_executor = executor.to_send();
    let mut remote = std::thread::spawn(move || send_executor.spawn(async { 1 }))
        .join()
        .unwrap();
    assert!(remote.poll_unpin(noop).is_pending());

    // A later close doesn't turn the pending awaits into panics.
    session.close();
    drop(session);
    for task in [&mut parked, &mut local, &mut remote] {
        assert!(task.is_ready());
        assert!(task.poll_unpin(noop).is_pending());
    }
}

#[test]
fn close_at_exit_after_close_keeps_the_panic() {
    use std::task::{Context, Waker};

    let noop = &mut Context::from_waker(Waker::noop());
    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();
    let cancelled = executor.spawn(std::future::pending::<i32>());
    session.turn();
    session.close();
    session.close_at_exit();

    for mut task in [cancelled, executor.spawn(async { 1 })] {
        let err = panic::catch_unwind(AssertUnwindSafe(|| task.poll_unpin(noop))).unwrap_err();
        assert_eq!(
            err.downcast_ref::<&str>(),
            Some(&"task was polled after it was cancelled")
        );
    }
}

#[test]
fn try_join_followed_by_cancel_detach_or_session_panic_and_basic_permutations() {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::task::{Context, Wake, Waker};

    struct CountingWaker(AtomicUsize);
    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    fn tracked_waker() -> (Arc<CountingWaker>, Waker) {
        let state = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(state.clone());
        (state, waker)
    }

    #[derive(Default)]
    struct Counts {
        polls: AtomicUsize,
        future_drops: AtomicUsize,
        output_drops: AtomicUsize,
    }

    struct Out(Arc<Counts>);
    impl Drop for Out {
        fn drop(&mut self) {
            self.0.output_drops.fetch_add(1, SeqCst);
        }
    }

    struct ReadyFut(Option<Arc<Counts>>);
    impl Future for ReadyFut {
        type Output = Out;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Out> {
            let counts = self.0.as_ref().unwrap().clone();
            counts.polls.fetch_add(1, SeqCst);
            Poll::Ready(Out(counts))
        }
    }
    impl Drop for ReadyFut {
        fn drop(&mut self) {
            if let Some(counts) = self.0.take() {
                counts.future_drops.fetch_add(1, SeqCst);
            }
        }
    }

    let session = LocalSession::new(scheduler(), |_| {});
    let executor = session.executor();

    // 1. `basic.rs::cancel_and_run` on `spawn_local`: drop before first turn -> 0 polls, 1 drop.
    let counts = Arc::new(Counts::default());
    let local_cancelled = executor.spawn(ReadyFut(Some(counts.clone())));
    drop(local_cancelled);
    assert_eq!(counts.future_drops.load(SeqCst), 0);
    session.turn();
    assert_eq!(counts.polls.load(SeqCst), 0);
    assert_eq!(counts.future_drops.load(SeqCst), 1);
    assert_eq!(counts.output_drops.load(SeqCst), 0);

    // 2. `basic.rs::drop_and_detach`: close session before first turn, then `task.detach()`.
    let counts = Arc::new(Counts::default());
    let temp_session = LocalSession::new(scheduler(), |_| {});
    let closed_then_detached = temp_session
        .executor()
        .spawn(ReadyFut(Some(counts.clone())));
    temp_session.close();
    assert_eq!(counts.polls.load(SeqCst), 0);
    assert_eq!(counts.future_drops.load(SeqCst), 1);
    closed_then_detached.detach();
    assert_eq!(counts.output_drops.load(SeqCst), 0);

    // 3. `join.rs::try_join_and_cancel_and_run`: register awaiter, drop task before turn, then run turn.
    let counts = Arc::new(Counts::default());
    let mut task = executor.spawn(ReadyFut(Some(counts.clone())));
    let (w_state, waker) = tracked_waker();
    assert!(
        task.poll_unpin(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    assert_eq!(Arc::strong_count(&w_state), 2);
    drop(task);
    assert_eq!(Arc::strong_count(&w_state), 1);
    assert_eq!(w_state.0.load(SeqCst), 0);
    session.turn();
    assert_eq!(counts.polls.load(SeqCst), 0);
    assert_eq!(counts.future_drops.load(SeqCst), 1);
    assert_eq!(counts.output_drops.load(SeqCst), 0);

    // 4. `join.rs::try_join_and_run_and_cancel` & `try_join_and_run_and_detach`:
    // register awaiter, run to Ready, then drop or detach without polling a second time.
    for detach_after_ready in [false, true] {
        let counts = Arc::new(Counts::default());
        let mut task = executor.spawn(ReadyFut(Some(counts.clone())));
        let (w_state, waker) = tracked_waker();
        assert!(
            task.poll_unpin(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        session.turn();
        assert_eq!(w_state.0.load(SeqCst), 1);
        assert_eq!(Arc::strong_count(&w_state), 1);
        assert_eq!(counts.polls.load(SeqCst), 1);
        assert_eq!(counts.future_drops.load(SeqCst), 1);
        assert_eq!(counts.output_drops.load(SeqCst), 0);
        if detach_after_ready {
            task.detach();
        } else {
            drop(task);
        }
        assert_eq!(counts.output_drops.load(SeqCst), 1);
    }

    // 5. `PanicTarget::Session` (`propagate_panic = false`) with a pre-registered awaiter:
    // unwinding out of `session.turn()` wakes the awaiter, resolves `FallibleTask` to `None`,
    // and makes `Task::poll` panic.
    for check_infallible in [false, true] {
        let mut panicking: Task<i32> = executor.spawn(async {
            panic!("session-target panic");
        });
        let (w_state, waker) = tracked_waker();
        assert!(
            panicking
                .poll_unpin(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        assert!(panic::catch_unwind(AssertUnwindSafe(|| session.turn())).is_err());
        assert_eq!(w_state.0.load(SeqCst), 1);
        assert_eq!(Arc::strong_count(&w_state), 1);
        assert!(panicking.is_ready());
        if check_infallible {
            let err = panic::catch_unwind(move || {
                let _ = panicking.now_or_never();
            });
            assert!(err.is_err());
        } else {
            assert_eq!(panicking.fallible().now_or_never(), Some(None));
        }
    }

    // 6. Re-entrantly dropping `DedicatedExecutor` (`cancel_all`) inside `notify`.
    let dedicated_slot: Arc<parking_lot::Mutex<Option<DedicatedExecutor>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let slot_for_notify = dedicated_slot.clone();
    let (notify, turns) = flume::unbounded();
    let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler(), move |dispatch| {
        notify.send(dispatch).ok();
        let to_drop = slot_for_notify.lock().take();
        drop(to_drop);
    });
    let dedicated_session = seed.start();
    let counts = Arc::new(Counts::default());
    let counts_for_fut = counts.clone();
    let (_keep_tx, keep_rx) = oneshot::channel::<()>();
    dedicated
        .spawn(async move {
            let _guard = Out(counts_for_fut);
            keep_rx.await.ok();
        })
        .detach();
    let second = dedicated.spawn(std::future::pending::<()>());
    dedicated_session.turn();
    dedicated_session.turn();
    turns.drain();
    assert_eq!(counts.output_drops.load(SeqCst), 0);

    *dedicated_slot.lock() = Some(dedicated);
    // Dropping `second` while parked (`QUEUED == 0`) triggers `notify`, which drops `DedicatedExecutor` re-entrantly.
    drop(second);
    assert!(dedicated_slot.lock().is_none());
    while turns.try_recv().is_ok() {
        dedicated_session.turn();
    }
    assert_eq!(counts.output_drops.load(SeqCst), 1);
    assert!(turns.is_disconnected());
}

#[test]
fn unwind_during_session_or_seed_drop_finishes_draining_tasks_and_closing_inbox() {
    struct Bomb(Option<Box<dyn FnOnce() + Send>>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            if let Some(after) = self.0.take() {
                after();
            }
            panic!("destructor boom during close");
        }
    }

    // Case A: `LocalSession::drop` unwinds while executors outlive `LocalSession`.
    let (notify_tx, notify_rx) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |dispatch| {
        notify_tx.send(dispatch).ok();
    });
    let executor = session.executor();
    let send_executor = executor.to_send();
    let send_in_drop = send_executor.clone();

    let late_res = Arc::new(());
    let late_res_clone = late_res.clone();
    let survivor_res = Arc::new(());
    let survivor_clone = survivor_res.clone();

    let _first = executor.spawn(async move {
        let _bomb = Bomb(Some(Box::new(move || {
            let res = late_res_clone;
            send_in_drop
                .spawn(async move {
                    let _keep = res;
                })
                .detach();
        })));
        std::future::pending::<()>().await;
    });
    let _second = executor.spawn(async move {
        let _keep = survivor_clone;
        std::future::pending::<()>().await;
    });
    session.turn();
    session.turn();

    assert!(panic::catch_unwind(AssertUnwindSafe(|| drop(session))).is_err());
    assert_eq!(Arc::strong_count(&survivor_res), 1);
    assert_eq!(Arc::strong_count(&late_res), 1);
    assert!(notify_rx.is_disconnected());

    let post_res = Arc::new(());
    let post_clone = post_res.clone();
    let post_task = send_executor.spawn(async move {
        let _keep = post_clone;
        1
    });
    assert!(post_task.is_ready());
    assert_eq!(Arc::strong_count(&post_res), 1);

    // Case B: `SessionSeed::drop` unwinds while `DedicatedExecutor` is still alive.
    let (seed_notify_tx, seed_notify_rx) = flume::unbounded();
    let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler(), move |dispatch| {
        seed_notify_tx.send(dispatch).ok();
    });
    let seed_survivor = Arc::new(());
    let seed_survivor_clone = seed_survivor.clone();
    let bomb = Bomb(None);
    let _seeded_bomb = dedicated.spawn(async move {
        let _bomb = bomb;
    });
    let _seeded_other = dedicated.spawn(async move {
        let _keep = seed_survivor_clone;
    });

    assert!(panic::catch_unwind(AssertUnwindSafe(|| drop(seed))).is_err());
    assert_eq!(Arc::strong_count(&seed_survivor), 1);
    assert!(seed_notify_rx.is_disconnected());

    let after_seed_res = Arc::new(());
    let after_seed_clone = after_seed_res.clone();
    let after_seed_task = dedicated.spawn(async move {
        let _keep = after_seed_clone;
        2
    });
    assert!(after_seed_task.is_ready());
    assert_eq!(Arc::strong_count(&after_seed_res), 1);
}

#[test]
fn idle_turn_deadlines_follow_scheduler_clock() {
    for seeded in [false, true] {
        let runtime = TestRuntime::new(Default::default());
        let clock = runtime.scheduler().clock();
        let scheduler: Arc<dyn Scheduler> = runtime.scheduler().clone();
        let (_dedicated, session) = if seeded {
            let (dedicated, seed) = DedicatedExecutor::with_notify(scheduler, |_| {});
            (Some(dedicated), seed.start())
        } else {
            (None, LocalSession::new(scheduler, |_| {}))
        };
        let executor = session.executor();
        let start = clock.now();
        let at = |seconds| NextIdleTurn::Deadline(start + Duration::from_secs(seconds));

        let late = executor.spawn_when_idle(Some(Duration::from_secs(30)), async { "late" });
        let early = executor.spawn_when_idle(Some(Duration::from_secs(10)), async { "early" });
        clock.advance(Duration::from_secs(8));
        // Queued at t=8s, so its timeout runs out at t=12s.
        let (wake_tx, wake_rx) = oneshot::channel::<()>();
        let woken = executor.spawn_when_idle(Some(Duration::from_secs(4)), async move {
            wake_rx.await.unwrap();
            "woken"
        });
        assert_eq!(session.next_idle_turn(), at(10));

        // At t=12s `early` and `woken` have run out of time, in that order,
        // and go ahead of `late`, which was queued before them.
        clock.advance(Duration::from_secs(4));
        assert!(session.turn_kind(TurnKind::Idle));
        assert_eq!(early.now_or_never(), Some("early"));
        assert!(session.turn_kind(TurnKind::Idle));
        assert!(!woken.is_ready() && !late.is_ready());
        assert_eq!(session.next_idle_turn(), at(30));

        // A wake counts the timeout from when it arrives, here t=12s.
        std::thread::spawn(move || wake_tx.send(()).unwrap())
            .join()
            .unwrap();
        assert_eq!(session.next_idle_turn(), at(16));
        clock.advance(Duration::from_secs(4));
        assert!(session.turn_kind(TurnKind::Idle));
        assert!(!late.is_ready());
        assert_eq!(woken.now_or_never(), Some("woken"));
        assert!(session.turn_kind(TurnKind::Idle));
        assert_eq!(late.now_or_never(), Some("late"));
    }
}

#[test]
fn idle_queue_queries_track_count_and_earliest_deadline() {
    let runtime = TestRuntime::new(Default::default());
    let scheduler: Arc<dyn Scheduler> = runtime.scheduler().clone();
    let clock = runtime.scheduler().clock();
    let session = LocalSession::new(scheduler, |_| {});
    let executor = session.executor();

    assert_eq!(session.pending_idle_turns(), 0);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Empty);

    executor.spawn(async {}).detach();
    assert_eq!(session.pending_idle_turns(), 0);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Empty);

    executor.spawn_when_idle(None, async {}).detach();
    assert_eq!(session.pending_idle_turns(), 1);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Untimed);

    let start = clock.now();
    executor
        .spawn_when_idle(Some(Duration::from_millis(50)), async {})
        .detach();
    executor
        .spawn_when_idle(Some(Duration::from_millis(10)), async {})
        .detach();
    assert_eq!(session.pending_idle_turns(), 3);
    assert_eq!(
        session.next_idle_turn(),
        NextIdleTurn::Deadline(start + Duration::from_millis(10))
    );

    // The timeout that has run out goes first, then the turn queued first.
    clock.advance(Duration::from_millis(10));
    assert!(session.turn_kind(TurnKind::Idle));
    assert_eq!(session.pending_idle_turns(), 2);
    assert_eq!(
        session.next_idle_turn(),
        NextIdleTurn::Deadline(start + Duration::from_millis(50))
    );

    assert!(session.turn_kind(TurnKind::Idle));
    assert_eq!(session.pending_idle_turns(), 1);
    assert_eq!(
        session.next_idle_turn(),
        NextIdleTurn::Deadline(start + Duration::from_millis(50))
    );

    assert!(session.turn());
    assert!(session.turn());
    assert_eq!(session.pending_idle_turns(), 0);

    let log = Rc::new(RefCell::new(Vec::new()));
    let push = |label: &'static str| {
        let log = log.clone();
        async move { log.borrow_mut().push(label) }
    };
    executor
        .spawn_when_idle(Some(Duration::from_millis(20)), push("timed-1"))
        .detach();
    executor
        .spawn_when_idle(Some(Duration::from_millis(20)), push("timed-2"))
        .detach();
    // Timeouts that ran out together keep the order they were queued in.
    clock.advance(Duration::from_millis(20));
    assert!(session.turn_kind(TurnKind::Idle));
    assert!(session.turn_kind(TurnKind::Idle));
    assert_eq!(*log.borrow(), ["timed-1", "timed-2"]);
    log.borrow_mut().clear();

    // `turn()` keeps the submission order across normal, untimed and timed work.
    executor
        .spawn_when_idle(Some(Duration::from_millis(30)), push("any-timed"))
        .detach();
    executor.spawn(push("any-normal")).detach();
    executor.spawn_when_idle(None, push("any-untimed")).detach();
    while session.turn() {}
    assert_eq!(*log.borrow(), ["any-timed", "any-normal", "any-untimed"]);

    session.close();
    assert_eq!(session.pending_idle_turns(), 0);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Empty);
}

#[test]
fn coalesced_wakes_fire_once_per_burst_and_rearm_atomically() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let wakes = Arc::new(AtomicUsize::new(0));
    let session = LocalSession::with_wake(scheduler(), {
        let wakes = wakes.clone();
        move || {
            wakes.fetch_add(1, Ordering::SeqCst);
        }
    });
    let executor = session.executor();

    for _ in 0..4 {
        executor.spawn(async {}).detach();
    }
    assert_eq!(wakes.load(Ordering::SeqCst), 1);

    // Draining only one turn leaves three queued, so `rearm_wake` keeps the wake coalesced.
    assert!(session.turn());
    assert_eq!(session.rearm_wake(), WakeStatus::MoreWork);
    executor.spawn(async {}).detach();
    assert_eq!(wakes.load(Ordering::SeqCst), 1);

    // Yielding with work remaining fires `wake` once to schedule another slice.
    session.rearm_or_wake();
    assert_eq!(wakes.load(Ordering::SeqCst), 2);
    executor.spawn(async {}).detach();
    assert_eq!(wakes.load(Ordering::SeqCst), 2);

    while session.turn() {}
    session.rearm_or_wake();
    assert_eq!(wakes.load(Ordering::SeqCst), 2);

    executor.spawn(async {}).detach();
    assert_eq!(wakes.load(Ordering::SeqCst), 3);
    assert!(session.turn());
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);

    // verify dedicated `with_wake` closes when its last handle drops and `rearm_wake` checks unused state.
    let dedicated_wakes = Arc::new(AtomicUsize::new(0));
    let (dedicated, seed) = DedicatedExecutor::with_wake(scheduler(), {
        let dedicated_wakes = dedicated_wakes.clone();
        move || {
            dedicated_wakes.fetch_add(1, Ordering::SeqCst);
        }
    });
    let dedicated_session = seed.start();
    let send_exec = dedicated_session.executor().to_send();
    drop(dedicated);
    // `DedicatedExecutor::drop` requested cancellation.
    assert_eq!(dedicated_wakes.load(Ordering::SeqCst), 1);
    assert_eq!(dedicated_session.rearm_wake(), WakeStatus::MoreWork);
    dedicated_session.turn();
    assert!(dedicated_session.is_closed());
    drop(send_exec);
}

#[test]
fn panicking_wake_is_retried_by_the_next_submission() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    let wakes = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(false));
    let session = LocalSession::with_wake(scheduler(), {
        let wakes = wakes.clone();
        let fail = fail.clone();
        move || {
            wakes.fetch_add(1, SeqCst);
            if fail.swap(false, SeqCst) {
                panic!("wake panicked");
            }
        }
    });
    let executor = session.executor();
    let ran = Rc::new(Cell::new(0));
    let spawn = || {
        let ran = ran.clone();
        executor
            .spawn(async move { ran.set(ran.get() + 1) })
            .detach();
    };

    let parked_waker = Rc::new(RefCell::new(None));
    let parked = executor.spawn(std::future::poll_fn({
        let parked_waker = parked_waker.clone();
        move |cx| match parked_waker.replace(Some(cx.waker().clone())) {
            None => Poll::Pending,
            Some(_) => Poll::Ready(()),
        }
    }));
    while session.turn() {}
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
    assert_eq!(wakes.load(SeqCst), 1);
    let waker = parked_waker.borrow().clone().unwrap();

    // The task is queued, but the event loop never heard of it.
    fail.store(true, SeqCst);
    panic::catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())).unwrap_err();
    assert_eq!(wakes.load(SeqCst), 2);
    assert_eq!(session.pending_turns(), 1);
    // So the next submission has to wake it, where one wake would otherwise cover both.
    spawn();
    assert_eq!(wakes.load(SeqCst), 3);
    spawn();
    assert_eq!(wakes.load(SeqCst), 3);

    // The same goes for the wake of an event loop that yields with work left.
    assert!(session.turn());
    assert!(parked.is_ready());
    fail.store(true, SeqCst);
    panic::catch_unwind(AssertUnwindSafe(|| session.rearm_or_wake())).unwrap_err();
    assert_eq!(wakes.load(SeqCst), 4);
    spawn();
    assert_eq!(wakes.load(SeqCst), 5);

    while session.turn() {}
    assert_eq!(ran.get(), 3);
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
}

#[test]
fn coalesced_sessions_take_idle_work_behind_normal_work_without_starving_it() {
    use std::{cell::RefCell, time::Duration};

    let session = LocalSession::with_wake(scheduler(), || {});
    let executor = session.executor();
    let order = Rc::new(RefCell::new(Vec::new()));
    let record = |name: &'static str| {
        let order = order.clone();
        async move { order.borrow_mut().push(name) }
    };

    // Idle work queued first, with and without a timeout, still waits for normal work.
    executor.spawn_when_idle(None, record("idle 1")).detach();
    executor
        .spawn_when_idle(Some(Duration::ZERO), record("idle 2"))
        .detach();
    for name in ["normal 1", "normal 2", "normal 3", "normal 4", "normal 5"] {
        executor.spawn(record(name)).detach();
    }
    while session.turn() {}
    assert_eq!(
        *order.borrow(),
        [
            "normal 1", "normal 2", "normal 3", "idle 1", "normal 4", "normal 5", "idle 2"
        ]
    );

    // Idle work runs right away when nothing else is queued.
    order.borrow_mut().clear();
    executor.spawn_when_idle(None, record("idle 3")).detach();
    assert!(session.turn());
    assert_eq!(*order.borrow(), ["idle 3"]);

    // Cancelling queued idle work tears it down in order with normal work.
    order.borrow_mut().clear();
    let held = Rc::new(());
    let cancelled = executor.spawn_when_idle(None, {
        let held = held.clone();
        async move { drop(held) }
    });
    executor.spawn_when_idle(None, record("idle 4")).detach();
    executor.spawn(record("normal 6")).detach();
    drop(cancelled);
    assert!(session.turn());
    assert_eq!(Rc::strong_count(&held), 1);
    assert!(order.borrow().is_empty());
    while session.turn() {}
    assert_eq!(*order.borrow(), ["normal 6", "idle 4"]);
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
}

#[test]
fn rearm_wake_keeps_seeded_session_open_while_local_executor_exists() {
    let (handle, seed) = SessionSeed::with_wake(SessionId::next(), scheduler(), || {});
    let session = seed.start();
    let executor = session.executor();
    drop(handle);

    session.turn();
    assert!(!session.is_closed());
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
    assert!(!session.is_closed());

    let task = executor.spawn(async { 99 });
    session.turn();
    assert_eq!(task.now_or_never(), Some(99));
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
    assert!(!session.is_closed());

    drop(executor);
    assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
    assert!(session.is_closed());
}

#[test]
fn polled_futures_are_dropped_where_they_were_pinned() {
    use std::{
        marker::PhantomPinned,
        pin::Pin,
        task::{Context, Waker},
    };

    #[derive(Clone, Copy, Debug)]
    enum Outcome {
        Pending,
        Ready,
        Panic,
    }

    #[derive(Clone, Copy, Debug)]
    enum Exit {
        Turn,
        Cancel,
        Close,
    }

    struct Pinned {
        outcome: Outcome,
        waker: Option<Waker>,
        polled_at: Option<usize>,
        moved: flume::Sender<bool>,
        _pin: PhantomPinned,
    }

    impl Future for Pinned {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            // SAFETY: Nothing is moved out of `this`.
            let this = unsafe { self.get_unchecked_mut() };
            this.polled_at = Some(std::ptr::from_ref(&*this).addr());
            this.waker = Some(cx.waker().clone());
            match this.outcome {
                Outcome::Pending => Poll::Pending,
                Outcome::Ready => Poll::Ready(()),
                Outcome::Panic => panic!("poll panicked"),
            }
        }
    }

    impl Drop for Pinned {
        fn drop(&mut self) {
            let dropped_at = std::ptr::from_ref(&*self).addr();
            self.moved.send(self.polled_at != Some(dropped_at)).ok();
        }
    }

    for (outcome, exit) in [
        (Outcome::Ready, Exit::Turn),
        (Outcome::Panic, Exit::Turn),
        (Outcome::Pending, Exit::Cancel),
        (Outcome::Pending, Exit::Close),
    ] {
        let (moved, was_moved) = flume::unbounded();
        let session = LocalSession::new(scheduler(), |_| {});
        let task = session.executor().spawn(Pinned {
            outcome,
            waker: None,
            polled_at: None,
            moved,
            _pin: PhantomPinned,
        });
        let turn = panic::catch_unwind(AssertUnwindSafe(|| session.turn()));
        assert_eq!(turn.is_err(), matches!(outcome, Outcome::Panic));
        match exit {
            Exit::Turn => {}
            Exit::Cancel => {
                drop(task);
                session.turn();
            }
            Exit::Close => session.close(),
        }
        assert_eq!(
            was_moved.drain().collect::<Vec<_>>(),
            [false],
            "{outcome:?} future was moved before its drop on {exit:?}"
        );
    }
}

#[test]
fn cancelled_and_abandoned_idle_tasks_teardown_on_the_normal_lane() {
    let (notify, turns) = flume::unbounded();
    let session = LocalSession::new(scheduler(), move |dispatch| {
        notify.send(dispatch).ok();
    });
    let executor = session.executor();

    // 1. Parked untimed idle task cancelled via `drop(task)`.
    let held = Arc::new(());
    let held_in_task = held.clone();
    let task = executor.spawn_when_idle(None, async move {
        let _held = held_in_task;
        std::future::pending::<()>().await;
    });
    assert_eq!(
        turns.try_recv(),
        Ok(LocalDispatch::WhenIdle { timeout: None })
    );
    assert!(session.turn_kind(TurnKind::Idle));
    assert_eq!(Arc::strong_count(&held), 2);

    drop(task);
    assert_eq!(turns.try_recv(), Ok(LocalDispatch::Normal));
    assert_eq!(session.pending_idle_turns(), 0);
    assert!(session.turn_kind(TurnKind::Normal));
    assert_eq!(Arc::strong_count(&held), 1);

    // 2. Parked detached untimed idle task abandoned when its last waker drops off-thread.
    let held = Arc::new(());
    let held_in_task = held.clone();
    let (waker_tx, waker_rx) = oneshot::channel();
    let mut waker_tx = Some(waker_tx);
    executor
        .spawn_when_idle(
            None,
            std::future::poll_fn(move |cx| {
                let _held = &held_in_task;
                if let Some(tx) = waker_tx.take() {
                    tx.send(cx.waker().clone()).unwrap();
                }
                Poll::<()>::Pending
            }),
        )
        .detach();
    assert_eq!(
        turns.try_recv(),
        Ok(LocalDispatch::WhenIdle { timeout: None })
    );
    assert!(session.turn_kind(TurnKind::Idle));
    let waker = waker_rx.now_or_never().unwrap().unwrap();
    assert_eq!(Arc::strong_count(&held), 2);

    std::thread::spawn(move || drop(waker)).join().unwrap();
    assert_eq!(turns.try_recv(), Ok(LocalDispatch::Normal));
    assert_eq!(session.pending_idle_turns(), 0);
    assert!(session.turn_kind(TurnKind::Normal));
    assert_eq!(Arc::strong_count(&held), 1);

    // 3. Unpolled queued idle tasks (untimed and timed) cancelled before idle time arrives.
    let held_untimed = Arc::new(());
    let held_untimed_in_task = held_untimed.clone();
    let untimed = executor.spawn_when_idle(None, async move {
        let _held = held_untimed_in_task;
    });
    let held_timed = Arc::new(());
    let held_timed_in_task = held_timed.clone();
    let timed = executor.spawn_when_idle(Some(Duration::from_secs(60)), async move {
        let _held = held_timed_in_task;
    });
    turns.drain();
    assert_eq!(session.pending_idle_turns(), 2);

    drop(untimed);
    drop(timed);
    assert_eq!(
        turns.drain().collect::<Vec<_>>(),
        [LocalDispatch::Normal, LocalDispatch::Normal]
    );
    assert_eq!(session.pending_idle_turns(), 0);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Empty);
    while session.turn_kind(TurnKind::Normal) {}
    assert_eq!(Arc::strong_count(&held_untimed), 1);
    assert_eq!(Arc::strong_count(&held_timed), 1);
}

/// Counts the calls to [`Clock::now`] and runs `hook` inside the next one.
/// `Inbox::push` reads the clock for a timed idle task after it has read the
/// task's dispatch and before it takes the queue lock, so the hook runs in
/// exactly that window.
struct HookClock {
    clock: Arc<crate::TestClock>,
    reads: std::sync::atomic::AtomicUsize,
    hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl HookClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::new(crate::TestClock::new()),
            reads: std::sync::atomic::AtomicUsize::new(0),
            hook: parking_lot::Mutex::new(None),
        })
    }

    /// Returns how often the clock was read since the last call.
    fn take_reads(&self) -> usize {
        self.reads.swap(0, std::sync::atomic::Ordering::SeqCst)
    }

    fn session(
        self: &Arc<Self>,
        notify: impl Fn(LocalDispatch) + Send + Sync + 'static,
    ) -> LocalSession {
        let inbox = Inbox::new(self.clone(), Lifetime::Owner, notify);
        LocalSession::from_inbox(SessionId::next(), scheduler(), Box::new(ThreadHost), inbox)
    }
}

impl Clock for HookClock {
    fn utc_now(&self) -> std::time::SystemTime {
        self.clock.utc_now()
    }

    fn now(&self) -> Instant {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let hook = self.hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
        self.clock.now()
    }
}

#[test]
fn idle_task_cancelled_while_its_wake_is_queued_tears_down_on_the_normal_lane() {
    let clock = HookClock::new();
    let (notify, turns) = flume::unbounded();
    let session = clock.session(move |dispatch| {
        notify.send(dispatch).ok();
    });
    let executor = session.executor();

    let timeout = Some(Duration::from_secs(60));
    let held = Arc::new(());
    let held_in_task = held.clone();
    let (waker_tx, waker_rx) = oneshot::channel();
    let mut waker_tx = Some(waker_tx);
    let task = executor.spawn_when_idle(
        timeout,
        std::future::poll_fn(move |cx| {
            let _held = &held_in_task;
            if let Some(tx) = waker_tx.take() {
                tx.send(cx.waker().clone()).unwrap();
            }
            Poll::<()>::Pending
        }),
    );
    assert_eq!(turns.try_recv(), Ok(LocalDispatch::WhenIdle { timeout }));
    assert!(session.turn_kind(TurnKind::Idle));
    let waker = waker_rx.now_or_never().unwrap().unwrap();
    assert_eq!(Arc::strong_count(&held), 2);

    // The wake picks the task's lane, and another thread cancels the task
    // before the wake has put it in the queue.
    *clock.hook.lock() = Some(Box::new(move || {
        std::thread::spawn(move || drop(task)).join().unwrap();
    }));
    waker.wake();
    assert!(clock.hook.lock().is_none());

    assert_eq!(turns.drain().collect::<Vec<_>>(), [LocalDispatch::Normal]);
    assert_eq!(session.pending_idle_turns(), 0);
    assert_eq!(session.next_idle_turn(), NextIdleTurn::Empty);
    assert!(session.turn_kind(TurnKind::Normal));
    assert_eq!(Arc::strong_count(&held), 1);
}

#[test]
fn only_idle_turns_and_timed_idle_work_read_the_clock() {
    let clock = HookClock::new();
    let session = clock.session(|_| {});
    let executor = session.executor();

    // Normal work, untimed idle work and the turns that aren't idle turns
    // never ask for the time.
    for _ in 0..2 {
        executor.spawn(async {}).detach();
        executor.spawn_when_idle(None, async {}).detach();
    }
    assert!(session.turn_kind(TurnKind::Normal));
    while session.turn() {}
    assert!(!session.turn_kind(TurnKind::Normal));
    assert_eq!(clock.take_reads(), 0);

    // A timed idle task reads it once for its deadline, and an idle turn
    // once to see which deadlines have passed.
    executor
        .spawn_when_idle(Some(Duration::from_secs(1)), async {})
        .detach();
    assert_eq!(clock.take_reads(), 1);
    executor.spawn(async {}).detach();
    assert!(session.turn_kind(TurnKind::Normal));
    assert_eq!(clock.take_reads(), 0);
    assert!(session.turn_kind(TurnKind::Idle));
    assert_eq!(clock.take_reads(), 1);
}

#[test]
fn idle_turns_run_in_queue_order_until_a_timeout_runs_out() {
    let runtime = TestRuntime::new(Default::default());
    let clock = runtime.scheduler().clock();
    let scheduler: Arc<dyn Scheduler> = runtime.scheduler().clone();
    let session = LocalSession::new(scheduler, |_| {});
    let executor = session.executor();

    let log = Rc::new(RefCell::new(Vec::new()));
    let push = |label: &'static str| {
        let log = log.clone();
        async move { log.borrow_mut().push(label) }
    };

    // A timed idle task that asks for another turn every time it is polled
    // doesn't keep older idle work from running.
    let rewaking = executor.spawn_when_idle(Some(Duration::from_secs(10)), {
        let log = log.clone();
        std::future::poll_fn(move |cx| {
            log.borrow_mut().push("rewaking");
            cx.waker().wake_by_ref();
            Poll::<()>::Pending
        })
    });
    executor.spawn_when_idle(None, push("untimed")).detach();
    executor
        .spawn_when_idle(Some(Duration::from_secs(20)), push("timed"))
        .detach();
    for _ in 0..4 {
        assert!(session.turn_kind(TurnKind::Idle));
    }
    assert_eq!(*log.borrow(), ["rewaking", "untimed", "timed", "rewaking"]);
    drop(rewaking);
    while session.turn() {}
    log.borrow_mut().clear();

    // Once a timeout has run out, its task goes ahead of work queued before
    // it, earliest timeout first.
    executor.spawn_when_idle(None, push("untimed")).detach();
    executor
        .spawn_when_idle(Some(Duration::from_secs(7)), push("expires-second"))
        .detach();
    executor
        .spawn_when_idle(Some(Duration::from_secs(5)), push("expires-first"))
        .detach();
    executor
        .spawn_when_idle(Some(Duration::from_secs(60)), push("still-waiting"))
        .detach();
    clock.advance(Duration::from_secs(7));
    while session.turn_kind(TurnKind::Idle) {}
    assert_eq!(
        *log.borrow(),
        [
            "expires-first",
            "expires-second",
            "untimed",
            "still-waiting"
        ]
    );
}

#[test]
fn dropping_the_last_local_executor_outside_a_turn_closes_work_sessions() {
    use crate::{BackgroundExecutor, DedicatedOptions, Priority, Runnable, TestClock, Timer};

    struct LoopScheduler {
        clock: Arc<TestClock>,
        notify: parking_lot::Mutex<Option<flume::Sender<LocalDispatch>>>,
        seeds: flume::Sender<SessionSeed>,
    }

    impl Scheduler for LoopScheduler {
        fn is_main_thread(&self) -> bool {
            true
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

        fn start_dedicated_session(self: Arc<Self>, _: DedicatedOptions) -> DedicatedExecutor {
            let notify = self
                .notify
                .lock()
                .take()
                .expect("single dedicated session in test");
            let (executor, seed) = DedicatedExecutor::with_notify(self.clone(), move |dispatch| {
                notify.send(dispatch).ok();
            });
            self.seeds.send(seed).unwrap();
            executor
        }
    }

    let (notify_tx, turns_rx) = flume::unbounded();
    let (seeds_tx, seeds_rx) = flume::unbounded();
    let background = BackgroundExecutor::new(Arc::new(LoopScheduler {
        clock: Arc::new(TestClock::new()),
        notify: parking_lot::Mutex::new(Some(notify_tx)),
        seeds: seeds_tx,
    }));
    let root = background.spawn_dedicated(|_local| async { 7 });
    drop(background);

    let session = seeds_rx
        .try_recv()
        .expect("dedicated session seeded")
        .start();
    let first_executor = session.executor();
    while turns_rx.try_recv().is_ok() {
        session.turn();
    }
    assert_eq!(root.now_or_never(), Some(7));
    assert!(!session.is_closed());
    assert!(!turns_rx.is_disconnected());

    // Holding a second clone or a live turn keeps the session open when one executor drops.
    let second_executor = first_executor.clone();
    drop(first_executor);
    assert!(!session.is_closed());
    assert!(!turns_rx.is_disconnected());

    let follow_up = second_executor.spawn(async { 11 });
    let third_executor = second_executor.clone();
    let ran = session.turn_with(|_| {
        drop(second_executor);
        assert!(!session.is_closed());
    });
    assert!(ran);
    assert_eq!(follow_up.now_or_never(), Some(11));
    while turns_rx.try_recv().is_ok() {
        session.turn();
    }
    assert!(!session.is_closed());
    assert!(!turns_rx.is_disconnected());

    // Dropping the final `LocalExecutor` outside `turn()` closes the `Lifetime::Work` session
    // immediately and drops `notify`, disconnecting `turns_rx`.
    drop(third_executor);
    assert!(session.is_closed());
    assert!(turns_rx.is_disconnected());

    // `Lifetime::Owner` sessions stay open when their last `LocalExecutor` drops.
    let (owner_tx, owner_rx) = flume::unbounded();
    let owned_session = LocalSession::new(scheduler(), move |dispatch| {
        owner_tx.send(dispatch).ok();
    });
    let owned_executor = owned_session.executor();
    drop(owned_executor);
    assert!(!owned_session.is_closed());
    assert!(!owner_rx.is_disconnected());
}

#[test]
fn tasks_describes_each_task_until_it_leaves_the_session() {
    use crate::TaskStatus::{Cancelled, Idle, Polling, Scheduled};

    let session = Rc::new(LocalSession::new(scheduler(), |_| {}));
    let executor = session.executor();
    let statuses = |session: &LocalSession| {
        let tasks = session.tasks();
        tasks
            .iter()
            .map(|task| (task.status, task.polls))
            .collect::<Vec<_>>()
    };

    let (wake, woken) = oneshot::channel::<()>();
    let seen_while_polling = Rc::new(RefCell::new(Vec::new()));
    let spawn_line = line!() + 1;
    let waiting = executor.spawn({
        let session = Rc::downgrade(&session);
        let seen_while_polling = seen_while_polling.clone();
        async move {
            let session = session.upgrade().unwrap();
            seen_while_polling.borrow_mut().extend(session.tasks());
            drop(session);
            woken.await.ok();
        }
    });
    let parked = executor.spawn(std::future::pending::<()>());

    let tasks = session.tasks();
    assert_eq!(statuses(&session), [(Scheduled, 0), (Scheduled, 0)]);
    assert_ne!(tasks[0].id, tasks[1].id);
    assert_eq!(tasks[0].location.file(), file!());
    assert_eq!(tasks[0].location.line(), spawn_line);
    assert_eq!(tasks[0].dispatch, LocalDispatch::Normal);

    assert!(session.turn());
    let seen: Vec<_> = seen_while_polling
        .borrow()
        .iter()
        .map(|task| (task.id, task.status, task.polls))
        .collect();
    assert_eq!(
        seen,
        [(tasks[0].id, Polling, 1), (tasks[1].id, Scheduled, 0)]
    );
    assert_eq!(statuses(&session), [(Idle, 1), (Scheduled, 0)]);

    assert!(session.turn());
    assert_eq!(statuses(&session), [(Idle, 1), (Idle, 1)]);

    wake.send(()).unwrap();
    assert_eq!(statuses(&session), [(Scheduled, 1), (Idle, 1)]);

    drop(parked);
    assert_eq!(statuses(&session), [(Scheduled, 1), (Cancelled, 1)]);

    assert!(session.turn());
    assert!(waiting.is_ready());
    assert_eq!(statuses(&session), [(Cancelled, 1)]);

    assert!(session.turn());
    assert_eq!(statuses(&session), []);
}
