gpui_scheduler, gpui: Local futures now live in `!Send` `LocalSession`s owned
by the thread that polls them, and `!Send` `TestDriver` drives test sessions in
place of `Arc<TestScheduler>`. `Scheduler::schedule_local`, `Scheduler::block`,
`LocalExecutor::new`, `LocalExecutor::for_session`,
`LocalExecutor::spawn_with_dispatch`, `SessionId::new`, `Timer::new`,
`Task::from_async_task`, `RunnableMeta::new_with_callers_location`,
`TestScheduler::allocate_session_id`, `gpui::TimerResolutionGuard`,
`gpui::ForegroundExecutor::new(dispatcher)`, `gpui_scheduler::Yield`,
`TestAppBuilder::with_scheduler`, `gpui::ForegroundExecutor::block_test`, the
`gpui::TestForegroundExecutorExt` trait and the `advance_clock`, `tick` and
`run_until_parked` methods on `gpui::BackgroundExecutor` are removed, and
`Clock` now requires `Send + Sync`.
`LocalExecutor::spawn_dedicated` and `DedicatedExecutor::new` are deprecated.
[Migrate local sessions and test drivers](#migration).

## Own local futures with `LocalSession` and drive tests with `TestDriver`

Application code that spawns tasks through `App`, `Window`, `ForegroundExecutor`
or `BackgroundExecutor` doesn't need changes unless it constructs custom
schedulers, platform dispatchers or local executors directly.

Tests using `#[gpui::test]` or `#[gpui::property_test]` need changes if they
run tasks through an executor, with `cx.executor().run_until_parked()`,
`advance_clock(d)`, `tick()` or `block_test(future)`, or if they share a
scheduler between `TestAppContext`s or use `TestScheduler` directly. The
executor methods have no deprecated aliases, because an executor is `Send` and
can't reach the `!Send` `TestDriver` that now runs the tasks. The steps are in
the list at the end.

If you created a `LocalExecutor` (or `gpui::ForegroundExecutor`) directly,
create a `LocalSession` (or `gpui::ForegroundSession`) on the thread that owns
its futures and give it one turn per `notify` callback:

```rust
let session = LocalSession::new(scheduler, move |dispatch| {
    wake_event_loop(dispatch);
});
let local = session.executor();
// In your event loop:
session.turn();
```

Event loops with separate normal and idle queues can poll each lane with
`session.turn_kind(TurnKind::Normal)` and `session.turn_kind(TurnKind::Idle)`
(or `turn_with` / `turn_kind_with` to wrap each poll with task metadata;
`session.next_idle_turn()` reports the earliest queued idle deadline). An idle
turn takes work whose timeout has run out first, and otherwise the idle work
queued first. Event
loops that drain turns after a single edge-triggered wake can use
`LocalSession::with_wake(scheduler, wake)` (`LocalSession<Coalesced>`) and check
`session.rearm_wake() == WakeStatus::Rearmed` before sleeping, or call
`session.rearm_or_wake()` when yielding with turns remaining. A
`LocalSession<Coalesced>` has no idle lane: it ignores `WhenIdle` timeouts and
gives idle work one turn for every three normal turns while both are queued.

Dropping or calling `session.close()` cancels all remaining local tasks on that
thread. Awaiting a cancelled `Task` panics, on any thread, so await
`task.fallible()` and handle `None` where a task can outlive its session.

A platform closes its foreground session when it is dropped, which also
cancels foreground tasks that are parked. It closes it with
`session.close_at_exit()`, so background work that awaits a foreground task
across quit stays pending until the process exits instead of panicking.
`task.fallible()` resolves to `None` there too.

If you implement `gpui_scheduler::Scheduler`, remove `schedule_local` and
`block` (and if you implement `PlatformDispatcher`, remove
`dispatch_on_main_thread` and `dispatch_on_main_thread_when_idle` and drive a
`ForegroundSession` on the main thread). `Scheduler` now handles `Send`
background work, blocking work, timers, clocks (`Clock` now requires
`Send + Sync`) and dedicated thread startup
(`DedicatedExecutor::start_thread(self, options, spawn_thread)`), and
`SessionId`s are assigned internally instead of `SessionId::new`. Implement
`Scheduler::prepare_timed_park` (returning `Option<ParkGuard>`) if timed thread
parking needs a platform guard such as raised timer resolution.
`PlatformDispatcher::increase_timer_resolution` returns `Option<ParkGuard>` in
place of `TimerResolutionGuard`: wrap the old guard in `Some(ParkGuard::new(guard))`
and return `None` where the default resolution is enough. The guard is now held
for a whole timed `block_on`, not for each park.
`gpui_scheduler` now re-exports only `Runnable` from `async_task` and replaces
`Timer::new` with `Timer::runnable()` (creating a timer paired with its
completion `Runnable<RunnableMeta>`), and `RunnableMeta` and `SpawnTime` expose
read-only `location()`, `spawned()` and `instant()` methods instead of public
fields. Only `gpui_scheduler` creates `RunnableMeta` and `Task`s now, so
`RunnableMeta::new_with_callers_location` and `Task::from_async_task` have no
replacement: spawn through an executor or `Timer::runnable()` instead.

`LocalExecutor::spawn_with_dispatch(future, dispatch)` has no replacement
either, because a task's wakes now always go to the session that owns it. If
`dispatch` sent runnables to your own queue on the executor's thread, create a
`LocalSession` whose `notify` signals that queue, take one `session.turn()` for
each notification, and spawn on `session.executor()`.

`DedicatedExecutor::new(&background)` and `local.spawn_dedicated(f)` are
deprecated. Use `background.dedicated().executor()` and
`local.background().spawn_dedicated(f)`.

In tests and benchmarks:

- `TestRuntime::driver()` returns a `!Send` `TestDriver` that owns the test's
  local sessions and provides `foreground()`, `background()`, `run()`, `tick()`,
  `advance_clock()`, `advance_clock_to_next_timer()` and `block_on()`. It
  dereferences to `TestScheduler`, which remains `Send + Sync` for background
  work, `clock()` and `rng()`. `TestScheduler::parking_allowed()`,
  `TestScheduler::num_cpus_override()` and the inherent
  `TestScheduler::is_main_thread()` (use `Scheduler::is_main_thread`) are
  removed. `TestSchedulerConfig` has a new `log_clock` field, which prints
  clock advances and expired timers. Struct literals that name every field
  need it: add `log_clock: false`, or end the literal with
  `..Default::default()` to keep the `DEBUG_SCHEDULER` default.
  `TestScheduler::allocate_session_id` is removed because sessions get their
  IDs when they are created, and `LocalExecutor::session_id()` now needs the
  `test-support` feature.
- `TestRuntime::once` and `TestRuntime::many` (with deprecated aliases on
  `TestScheduler`) now pass a `TestDriver` and call `TestRuntime::finish()`
  before returning. `once` now runs with `$SEED` when it is set, where it
  always used seed 0. Change helpers that take `&Arc<TestScheduler>` and create
  local executors or run tasks to take `&TestDriver`, and pass `cx.driver()`
  instead of `cx.scheduler()`. Pass `driver.scheduler().clone()` where an
  `Arc<TestScheduler>` is still needed.
- Synchronous test code that called `Scheduler::block` needs a `TestDriver` or a
  `LocalExecutor` to call `block_on()` on. Neither is `Send`, so pass one in
  where the code only holds a `BackgroundExecutor`.
- Replace `TestAppContext::builder().with_scheduler(cx.scheduler().clone())`
  with `TestAppContext::builder().with_driver(cx.driver().clone())` (or
  `cx.new_app_builder()` to share runtime ownership).
- Replace `executor.advance_clock(d)`, `executor.tick()` and
  `executor.run_until_parked()` on `BackgroundExecutor` with
  `cx.advance_clock(d)`, `cx.tick()` and `cx.run_until_parked()` on
  `TestAppContext`. Without a context, call `advance_clock(d)`, `tick()` and
  `run()` on the `TestDriver`.
- Replace `foreground.block_test(future)` with `cx.driver().block_on(future)`.
  Like `block_test`, it keeps running the tasks of every session, including
  the caller's. Remove imports of `gpui::TestForegroundExecutorExt`: the trait
  only provided `block_test` and is gone with it, also from `gpui::prelude`.
- `TestBackgroundExecutorExt::simulate_random_delay` and
  `TestScheduler::yield_random` now return `impl Future<Output = ()> + Send + Sync`
  instead of `gpui_scheduler::Yield`.
- `ThreadedDispatcher::foreground_session` creates a
  `ForegroundSession<Coalesced>` passed to `run_until_idle` and
  `run_ready_main_tasks`. If you only need background work, replace
  `ForegroundExecutor::new(dispatcher).background_executor()` with
  `ThreadedDispatcher::background_executor()`.
