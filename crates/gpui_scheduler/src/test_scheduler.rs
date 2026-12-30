use crate::{
    BackgroundExecutor, Clock, DedicatedExecutor, DedicatedOptions, Instant, LocalDispatch,
    LocalExecutor, LocalSession, Priority, RunnableMeta, Scheduler, SessionId, TestClock, Timer,
    local_session::{Lifetime, SessionHost, UnstartedSession},
    seeds::{calculate_seeds, default_seed, print_seed_progress},
};
use async_task::{Runnable, WeakWaker};
use backtrace::{Backtrace, BacktraceFrame};
use futures::channel::oneshot;
use gpui_util::env_flag;
use indexmap::IndexMap;
use parking_lot::{Mutex, MutexGuard};
use rand::{
    distr::{StandardUniform, uniform::SampleRange, uniform::SampleUniform},
    prelude::*,
};
#[cfg(not(target_family = "wasm"))]
use std::rc::Weak as RcWeak;
use std::{
    any::type_name_of_val,
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashSet, VecDeque},
    fmt::Write,
    future::Future,
    mem,
    ops::{Deref, RangeInclusive},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    thread::{self, Thread},
    time::Duration,
};

const PENDING_TRACES_VAR_NAME: &str = "PENDING_TRACES";
const DEBUG_SCHEDULER_VAR_NAME: &str = "DEBUG_SCHEDULER";

/// Owns a test's tasks and cancels them when dropped.
///
/// Tasks and executors share the [`TestScheduler`] and can keep it alive, so
/// they can't decide when the test is over. This owner does. Like the
/// [`TestDriver`] that runs the tasks, it is `!Send`.
///
/// Executors, drivers and scheduler handles may outlive the runtime. They can
/// still read the clock, but new tasks are cancelled without being polled.
pub struct TestRuntime {
    driver: TestDriver,
}

impl TestRuntime {
    /// Creates a scheduler whose tasks run on the current thread.
    pub fn new(config: TestSchedulerConfig) -> Self {
        Self {
            driver: TestDriver(Rc::new(DriverState {
                scheduler: Arc::new(TestScheduler::new(config)),
                sessions: RefCell::default(),
            })),
        }
    }

    /// Run a test once using the `SEED` environment variable (defaulting to 0).
    pub fn once<R>(f: impl AsyncFnOnce(TestDriver) -> R) -> R {
        Self::with_seed(default_seed(), f)
    }

    /// Run a test multiple times with sequential seeds starting from the `SEED`
    /// environment variable (defaulting to 0). `ITERATIONS` overrides
    /// `default_iterations`.
    pub fn many<R>(default_iterations: usize, mut f: impl AsyncFnMut(TestDriver) -> R) -> Vec<R> {
        let print_progress = print_seed_progress();
        let (seeds, _) = calculate_seeds(default_iterations as u64, &[]);

        seeds
            .map(|seed| {
                let mut unwind_safe_f = std::panic::AssertUnwindSafe(&mut f);
                if print_progress {
                    eprintln!("Running seed: {seed}");
                }
                match std::panic::catch_unwind(move || Self::with_seed(seed, &mut *unwind_safe_f)) {
                    Ok(result) => result,
                    Err(error) => {
                        eprintln!("\x1b[31mFailing Seed: {seed}\x1b[0m");
                        std::panic::resume_unwind(error);
                    }
                }
            })
            .collect()
    }

    fn with_seed<R>(seed: u64, f: impl AsyncFnOnce(TestDriver) -> R) -> R {
        let runtime = Self::new(TestSchedulerConfig::with_seed(seed));
        let driver = runtime.driver();
        let result = driver.block_on(f(driver.clone()));
        driver.run(); // Ensure spawned tasks finish up before returning in tests
        runtime.finish();
        result
    }

    /// Runs the tasks and creates local executors.
    pub fn driver(&self) -> &TestDriver {
        &self.driver
    }

    /// The part of the scheduler that other threads can use.
    pub fn scheduler(&self) -> &Arc<TestScheduler> {
        self.driver.scheduler()
    }

    /// Cancels all outstanding tasks, then panics if the scheduler saw
    /// nondeterministic activity. Dropping the runtime skips that check.
    pub fn finish(self) {
        self.driver.close();
        let mut state = self.driver.state.lock();
        if let Some((message, backtrace)) = &state.non_determinism_error {
            if cfg!(miri) {
                // miri cannot debug print backtraces with `miri-disable-isolation` enabled
                panic!("{}", message)
            } else {
                panic!("{}\n{:?}", message, backtrace)
            }
        }
        state.phase = Phase::Finished;
    }
}

impl Drop for TestRuntime {
    fn drop(&mut self) {
        self.driver.close();
    }
}

/// A deterministic scheduler, shared by the executors of a test.
///
/// Any thread can hold it, submit work to it and read its clock. Only a
/// [`TestDriver`] runs that work. Create one with [`TestRuntime::once`],
/// [`TestRuntime::many`] or [`TestRuntime::new`].
pub struct TestScheduler {
    clock: Arc<TestClock>,
    rng: Arc<Mutex<StdRng>>,
    state: Arc<Mutex<SchedulerState>>,
    thread: Thread,
    log_clock: bool,
}

impl TestScheduler {
    /// Run a test once using the `SEED` environment variable (defaulting to 0).
    #[deprecated(since = "0.4.0", note = "use `TestRuntime::once` instead")]
    pub fn once<R>(f: impl AsyncFnOnce(TestDriver) -> R) -> R {
        TestRuntime::once(f)
    }

    /// Run a test multiple times with sequential seeds starting from the `SEED`
    /// environment variable (defaulting to 0).
    #[deprecated(since = "0.4.0", note = "use `TestRuntime::many` instead")]
    pub fn many<R>(default_iterations: usize, f: impl AsyncFnMut(TestDriver) -> R) -> Vec<R> {
        TestRuntime::many(default_iterations, f)
    }

    fn new(config: TestSchedulerConfig) -> Self {
        Self {
            rng: Arc::new(Mutex::new(StdRng::seed_from_u64(config.seed))),
            state: Arc::new(Mutex::new(SchedulerState {
                runnables: VecDeque::new(),
                timers: Vec::new(),
                parked: IndexMap::new(),
                unstarted_sessions: BTreeMap::new(),
                blocked_sessions: Vec::new(),
                randomize_order: config.randomize_order,
                allow_parking: config.allow_parking,
                blocking: BlockingTasks::default(),
                timeout_ticks: config.timeout_ticks,
                capture_pending_traces: config.capture_pending_traces,
                pending_traces: BTreeMap::new(),
                next_trace_id: TraceId(0),
                is_main_thread: true,
                num_cpus_override: None,
                non_determinism_error: None,
                phase: Phase::Running,
                parking_allowed_once: config.allow_parking,
                unparked: false,
            })),
            clock: Arc::new(TestClock::new()),
            thread: thread::current(),
            log_clock: config.log_clock,
        }
    }

    pub fn clock(&self) -> Arc<TestClock> {
        self.clock.clone()
    }

    pub fn rng(&self) -> SharedRng {
        SharedRng(self.rng.clone())
    }

    pub fn set_timeout_ticks(&self, timeout_ticks: RangeInclusive<usize>) {
        self.state.lock().timeout_ticks = timeout_ticks;
    }

    pub fn allow_parking(&self) {
        let mut state = self.state.lock();
        state.allow_parking = true;
        state.parking_allowed_once = true;
    }

    pub fn forbid_parking(&self) {
        self.state.lock().allow_parking = false;
    }

    /// Runs subsequent `spawn_blocking` closures on the native blocking pool.
    /// The rest of the scheduler stays single-threaded. While a worker is
    /// outstanding, the scheduler may park to wait for its result.
    #[cfg(not(target_family = "wasm"))]
    pub fn allow_blocking_threads(&self) {
        self.state.lock().blocking.enabled = true;
    }

    /// Returns subsequent `spawn_blocking` calls to the test queue.
    /// Work already submitted to the pool is unaffected.
    #[cfg(not(target_family = "wasm"))]
    pub fn forbid_blocking_threads(&self) {
        self.state.lock().blocking.enabled = false;
    }

    /// Override the CPU count for every session. Zero restores the default of four.
    pub fn set_num_cpus(&self, count: usize) {
        self.state.lock().num_cpus_override = std::num::NonZeroUsize::new(count);
    }

    /// Create a background executor for this scheduler
    pub fn background(self: &Arc<Self>) -> BackgroundExecutor {
        BackgroundExecutor::new(self.clone())
    }

    pub fn yield_random(&self) -> impl Future<Output = ()> + Send + Sync + use<> {
        let rng = &mut *self.rng.lock();
        if rng.random_bool(0.1) {
            Yield(rng.random_range(10..20))
        } else {
            Yield(rng.random_range(0..2))
        }
    }

    /// Check if there are any pending tasks or timers that could run.
    pub fn has_pending_tasks(&self) -> bool {
        let state = self.state.lock();
        !state.runnables.is_empty() || !state.timers.is_empty() || state.blocking.pending > 0
    }

    /// Returns counts of (foreground_tasks, background_tasks) currently queued.
    /// Foreground tasks are those of a session.
    pub fn pending_task_counts(&self) -> (usize, usize) {
        let state = self.state.lock();
        let foreground = state
            .runnables
            .iter()
            .filter(|entry| entry.work.session_id().is_some())
            .count();
        let background = state
            .runnables
            .iter()
            .filter(|entry| entry.work.session_id().is_none())
            .count();
        (foreground, background)
    }

    fn schedule(&self, priority: Priority, work: Work) {
        let session_id = work.session_id();
        let mut state = self.state.lock();
        match state.phase {
            Phase::Running | Phase::Closing => {}
            Phase::Closed | Phase::Finished => {
                drop(state);
                drop(work);
                assert_correct_thread(&self.thread, &mut self.state.lock());
                return;
            }
        }
        assert_correct_thread(&self.thread, &mut state);

        let ix = if state.randomize_order {
            // Tasks of one session stay in order.
            let start_ix = session_id
                .and_then(|session_id| {
                    state
                        .runnables
                        .iter()
                        .rposition(|task| task.work.session_id() == Some(session_id))
                })
                .map_or(0, |ix| ix + 1);
            self.rng
                .lock()
                .random_range(start_ix..=state.runnables.len())
        } else {
            state.runnables.len()
        };
        state
            .runnables
            .insert(ix, ScheduledRunnable { priority, work });
        state.unparked = true;
        drop(state);
        self.thread.unpark();
    }

    /// Lets a session request turns from any thread.
    fn turn_requests(
        self: &Arc<Self>,
        session_id: SessionId,
    ) -> impl Fn(LocalDispatch) + Send + Sync + use<> {
        let scheduler = Arc::downgrade(self);
        move |_dispatch| {
            if let Some(scheduler) = scheduler.upgrade() {
                scheduler.schedule(Priority::default(), Work::SessionTurn(session_id));
            }
        }
    }
}

/// Runs the tasks of a [`TestScheduler`].
///
/// It owns the scheduler's local sessions, so it is `!Send`. That keeps a test's
/// tasks on one thread. Clones drive the same scheduler. After its
/// [`TestRuntime`] is gone, the driver cancels new tasks without polling them.
#[derive(Clone)]
pub struct TestDriver(Rc<DriverState>);

struct DriverState {
    scheduler: Arc<TestScheduler>,
    /// Started sessions, including finished ones until another session starts.
    /// Never borrowed while a session is used.
    sessions: RefCell<BTreeMap<SessionId, Rc<LocalSession>>>,
}

impl Deref for TestDriver {
    type Target = TestScheduler;

    fn deref(&self) -> &Self::Target {
        &self.0.scheduler
    }
}

struct WeakDriver {
    #[cfg(not(target_family = "wasm"))]
    driver: RcWeak<DriverState>,
    #[cfg(not(target_family = "wasm"))]
    scheduler: Arc<TestScheduler>,
}

impl SessionHost for WeakDriver {
    fn unwinds_panics(&self) -> bool {
        true
    }

    #[cfg(not(target_family = "wasm"))]
    fn block(
        &self,
        _scheduler: &dyn Scheduler,
        session_id: SessionId,
        future: Pin<&mut dyn Future<Output = ()>>,
        timeout: Option<Duration>,
    ) {
        let driver = match self.driver.upgrade() {
            Some(state) => TestDriver(state),
            None => TestDriver(Rc::new(DriverState {
                scheduler: self.scheduler.clone(),
                sessions: RefCell::default(),
            })),
        };
        driver.block(Some(session_id), future, timeout);
    }
}

impl TestDriver {
    /// The part of the scheduler that other threads can use.
    pub fn scheduler(&self) -> &Arc<TestScheduler> {
        &self.0.scheduler
    }

    /// Creates a background executor for this scheduler.
    pub fn background(&self) -> BackgroundExecutor {
        self.0.scheduler.background()
    }

    /// Creates a local executor with a session of its own, which stays open while
    /// it has tasks or executors.
    pub fn foreground(&self) -> LocalExecutor {
        self.create_session(Lifetime::Work).executor()
    }

    /// Creates a session that this driver gives its turns, and that the caller
    /// can end before the test is over.
    ///
    /// The driver shares the session, so dropping the returned handle doesn't
    /// cancel its tasks. Call [`LocalSession::close`] or
    /// [`LocalSession::close_at_exit`] for that.
    pub fn foreground_session(&self) -> Rc<LocalSession> {
        self.create_session(Lifetime::Owner)
    }

    fn create_session(&self, lifetime: Lifetime) -> Rc<LocalSession> {
        let session_id = SessionId::next();
        let session = Rc::new(LocalSession::with_host(
            session_id,
            self.0.scheduler.clone(),
            self.session_host(),
            lifetime,
            self.0.scheduler.turn_requests(session_id),
        ));
        let phase = self.state.lock().phase;
        match phase {
            Phase::Running | Phase::Closing => {
                self.add_session(session_id, session.clone());
            }
            Phase::Closed | Phase::Finished => session.close(),
        }
        session
    }

    /// Runs tasks until the future completes. See [`TestScheduler::allow_parking`]
    /// for waiting on other threads.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let output = Cell::new(None);
        let future = async {
            output.set(Some(future.await));
        };
        self.block(None, std::pin::pin!(future), None);
        output.take().expect("block_on future did not complete")
    }

    /// Runs tasks until the future completes, or returns `false` on timeout.
    /// Tasks of the given session don't run meanwhile.
    ///
    /// If the future can't make progress before the timeout and no other tasks or
    /// timers remain, this panics unless parking is allowed. If it is, this waits
    /// for other threads, which allows testing a mix of deterministic and
    /// nondeterministic behavior, such as I/O in an otherwise deterministic test.
    pub(crate) fn block(
        &self,
        session_id: Option<SessionId>,
        mut future: Pin<&mut dyn Future<Output = ()>>,
        timeout: Option<Duration>,
    ) -> bool {
        let _unblock = session_id.map(|session_id| {
            self.state.lock().blocked_sessions.push(session_id);
            mem::DropGuard::new(&self.state, move |state| {
                let popped = state.lock().blocked_sessions.pop();
                debug_assert_eq!(popped, Some(session_id));
            })
        });

        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        let awoken = Arc::new(AtomicBool::new(false));
        let waker = Box::new(TracingWaker {
            id: None,
            awoken: awoken.clone(),
            thread: self.thread.clone(),
            state: self.state.clone(),
        });
        // SAFETY: `Box::into_raw` produces a heap-allocated `TracingWaker` matching `WAKER_VTABLE`'s pointer contract.
        let waker = unsafe { Waker::new(Box::into_raw(waker) as *const (), &WAKER_VTABLE) };
        let max_ticks = if timeout.is_some() {
            // Release `state` before locking `rng`: `schedule_*` lock `state` then `rng` and
            // can be called from other threads, so holding `rng` while locking `state` deadlocks.
            let timeout_ticks = self.state.lock().timeout_ticks.clone();
            self.rng.lock().random_range(timeout_ticks)
        } else {
            usize::MAX
        };
        let mut cx = Context::from_waker(&waker);

        let mut completed = false;
        for _ in 0..max_ticks {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(()) => {
                    completed = true;
                    break;
                }
                Poll::Pending => {}
            }

            let mut stepped = None;
            while self.rng.lock().random() {
                let stepped = stepped.get_or_insert(false);
                if self.tick() {
                    *stepped = true;
                } else {
                    break;
                }
            }

            let stepped = stepped.unwrap_or(true);
            let awoken = awoken.swap(false, SeqCst);
            if !stepped && !awoken && !self.park(deadline) {
                break;
            }
        }

        completed
    }

    pub fn run(&self) {
        while self.tick() {
            // Continue until no work remains
        }
    }

    pub fn run_with_clock_advancement(&self) {
        while self.tick() || self.advance_clock_to_next_timer() {
            // Continue until no work remains
        }
    }

    /// Execute one tick of the scheduler, processing expired timers and running
    /// at most one task. Returns true if any work was done.
    pub fn tick(&self) -> bool {
        self.step_filtered(StepFilter::All)
    }

    /// Execute one tick, but only run background tasks (no foreground/session tasks).
    /// Returns true if any work was done.
    pub fn tick_background_only(&self) -> bool {
        self.step_filtered(StepFilter::BackgroundOnly)
    }

    fn step_filtered(&self, filter: StepFilter) -> bool {
        let (elapsed_count, runnables_before) = {
            let mut state = self.state.lock();
            let end_ix = state
                .timers
                .partition_point(|timer| timer.expiration <= self.clock.now());
            let elapsed: Vec<_> = state.timers.drain(..end_ix).collect();
            let count = elapsed.len();
            let runnables = state.runnables.len();
            drop(state);
            // Dropping elapsed timers here wakes the waiting futures
            drop(elapsed);
            (count, runnables)
        };

        if elapsed_count > 0 {
            let runnables_after = self.state.lock().runnables.len();
            if self.log_clock {
                eprintln!(
                    "[scheduler] Expired {} timers at {:?}, runnables: {} -> {}",
                    elapsed_count,
                    self.clock.now(),
                    runnables_before,
                    runnables_after
                );
            }
            return true;
        }

        let runnable = {
            let state = &mut *self.state.lock();

            // Find candidate tasks:
            // - For foreground tasks (with session_id), only the first task from each session
            //   is a candidate (to preserve intra-session ordering)
            // - For background tasks (no session_id), all are candidates
            // - Tasks from blocked sessions are excluded
            // - With `StepFilter::BackgroundOnly`, skip foreground tasks entirely
            let mut seen_sessions = HashSet::new();
            let candidate_indices: Vec<usize> = state
                .runnables
                .iter()
                .enumerate()
                .filter(|(_, runnable)| {
                    if let Some(session_id) = runnable.work.session_id() {
                        match filter {
                            StepFilter::All => {}
                            StepFilter::BackgroundOnly => return false,
                        }
                        // Exclude tasks from blocked sessions
                        if state.blocked_sessions.contains(&session_id) {
                            return false;
                        }
                        // Only include first task from each session (insert returns true if new)
                        seen_sessions.insert(session_id)
                    } else {
                        // Background tasks are always candidates
                        true
                    }
                })
                .map(|(ix, _)| ix)
                .collect();

            if candidate_indices.is_empty() {
                None
            } else if state.randomize_order {
                // Use priority-weighted random selection
                let weights: Vec<u32> = candidate_indices
                    .iter()
                    .map(|&ix| state.runnables[ix].priority.weight())
                    .collect();
                let total_weight: u32 = weights.iter().sum();

                if total_weight == 0 {
                    // Fallback to uniform random if all weights are zero
                    let choice = self.rng.lock().random_range(0..candidate_indices.len());
                    state.runnables.remove(candidate_indices[choice])
                } else {
                    let mut target = self.rng.lock().random_range(0..total_weight);
                    let mut selected_idx = 0;
                    for (i, &weight) in weights.iter().enumerate() {
                        if target < weight {
                            selected_idx = i;
                            break;
                        }
                        target -= weight;
                    }
                    state.runnables.remove(candidate_indices[selected_idx])
                }
            } else {
                // Non-randomized: just take the first candidate task
                state.runnables.remove(candidate_indices[0])
            }
        };

        if let Some(runnable) = runnable {
            // Copied out to release the lock, which destructors may take.
            let phase = self.state.lock().phase;
            match phase {
                Phase::Running => {}
                Phase::Closing | Phase::Closed | Phase::Finished => {
                    // A destructor is driving the scheduler. Cancel the task, so
                    // that waiting for it still makes progress.
                    match runnable.work {
                        Work::Background(runnable) => drop(runnable),
                        Work::SessionTurn(session_id) => {
                            let unstarted =
                                self.state.lock().unstarted_sessions.remove(&session_id);
                            let started = self.0.sessions.borrow_mut().remove(&session_id);
                            if let Some(session) = &started {
                                session.close();
                            }
                            drop((unstarted, started));
                        }
                    }
                    return true;
                }
            }
            let is_foreground = runnable.work.session_id().is_some();
            let was_main_thread = self.state.lock().is_main_thread;
            self.state.lock().is_main_thread = is_foreground;
            // Restore on unwind too: teardown still runs destructors after a panic.
            let _restore = mem::DropGuard::new(&self.state, |state| {
                state.lock().is_main_thread = was_main_thread;
            });
            match runnable.work {
                Work::Background(runnable) => self.run_and_track(runnable),
                Work::SessionTurn(session_id) => {
                    // A finished session can have turns left that it no longer needs.
                    if let Some(session) = self.session(session_id) {
                        session.turn();
                    }
                }
            }
            return true;
        }

        false
    }

    fn session_host(&self) -> Box<dyn SessionHost> {
        Box::new(WeakDriver {
            #[cfg(not(target_family = "wasm"))]
            driver: Rc::downgrade(&self.0),
            #[cfg(not(target_family = "wasm"))]
            scheduler: self.0.scheduler.clone(),
        })
    }

    /// Finds a session, starting it on its first turn.
    fn session(&self, session_id: SessionId) -> Option<Rc<LocalSession>> {
        let seed = self.state.lock().unstarted_sessions.remove(&session_id);
        match seed {
            Some(seed) => {
                let session =
                    Rc::new(seed.start(session_id, self.0.scheduler.clone(), self.session_host()));
                self.add_session(session_id, session.clone());
                Some(session)
            }
            None => self.0.sessions.borrow().get(&session_id).cloned(),
        }
    }

    /// Replaces the sessions that finished since the last call. An idle session
    /// that loses its last executor doesn't get another turn to notice it in.
    fn add_session(&self, session_id: SessionId, session: Rc<LocalSession>) {
        let mut sessions = self.0.sessions.borrow_mut();
        let finished: Vec<_> = sessions
            .extract_if(.., |_, session| {
                // Someone who shares an open session can still submit work to it.
                session.is_closed() || (Rc::strong_count(session) == 1 && session.is_finished())
            })
            .collect();
        sessions.insert(session_id, session);
        drop(sessions);
        drop(finished);
    }

    #[cfg(test)]
    pub(crate) fn live_session_count(&self) -> usize {
        self.0.sessions.borrow().len() + self.state.lock().unstarted_sessions.len()
    }

    #[cfg(test)]
    pub(crate) fn driver_strong_count(&self) -> usize {
        Rc::strong_count(&self.0)
    }

    #[cfg(test)]
    pub(crate) fn driver_dropped_probe(&self) -> impl Fn() -> bool + use<> {
        let weak = Rc::downgrade(&self.0);
        move || weak.upgrade().is_none()
    }

    /// Runs a task and remembers it if it parks, so that teardown can reach it
    /// even when only a producer outside the scheduler can wake it.
    fn run_and_track(&self, runnable: Runnable<RunnableMeta>) {
        let key = runnable.waker().data().addr();
        let waker = runnable.weak_waker();
        let metadata = *runnable.metadata();
        self.state.lock().parked.swap_remove(&key);
        runnable.run();

        // Finished tasks and those that nothing can wake no longer upgrade.
        let Some(strong_waker) = waker.upgrade() else {
            return;
        };
        let mut state = self.state.lock();
        match state.phase {
            Phase::Running => {
                state.parked.insert(key, (waker, metadata));
            }
            Phase::Closing | Phase::Closed | Phase::Finished => {
                // The task dropped the runtime while it ran, so it is the only
                // one left. Waking it cancels it.
                drop(state);
                strong_waker.wake();
                return;
            }
        }
        // Dropping a waker can schedule its task, which takes the lock.
        drop(state);
        drop(strong_waker);
    }

    /// Cancels all outstanding tasks without polling them, whether they are
    /// queued or parked on a wake source outside the scheduler, then rejects new
    /// ones. Only the runtime calls this, so it runs on the scheduler's thread.
    fn close(&self) {
        {
            let mut state = self.state.lock();
            match state.phase {
                Phase::Running | Phase::Closing => state.phase = Phase::Closing,
                Phase::Closed | Phase::Finished => return,
            }
        }
        let finish_on_unwind = mem::DropGuard::new(self, TestDriver::drain_until_closed);
        self.drain_until_closed();
        mem::DropGuard::dismiss(finish_on_unwind);
    }

    fn drain_until_closed(&self) {
        // Destructors may spawn or wake tasks. Keep queueing those until nothing
        // is left, so that no task is destroyed inside the call that wakes it.
        loop {
            // Pop one session at a time so unclosed sibling sessions stay addressable
            // if a destructor drives the scheduler while closing.
            let next_session = self.0.sessions.borrow_mut().pop_first();
            if let Some((_, session)) = next_session {
                session.close();
                continue;
            }
            let mut state = self.state.lock();
            let unstarted_sessions = mem::take(&mut state.unstarted_sessions);
            let runnables = mem::take(&mut state.runnables);
            let timers = mem::take(&mut state.timers);
            let parked = mem::take(&mut state.parked);
            if unstarted_sessions.is_empty()
                && runnables.is_empty()
                && timers.is_empty()
                && parked.is_empty()
            {
                state.phase = Phase::Closed;
                break;
            }
            drop(state);
            drop(timers);
            drop(runnables);
            drop(unstarted_sessions);
            // Waking a task queues it, and the next iteration drops the queue.
            for (waker, _) in parked.into_values() {
                if let Some(waker) = waker.upgrade() {
                    waker.wake();
                }
            }
        }
    }

    pub fn advance_clock_to_next_timer(&self) -> bool {
        if let Some(timer) = self.state.lock().timers.first() {
            self.clock.advance(timer.expiration - self.clock.now());
            true
        } else {
            false
        }
    }

    pub fn advance_clock(&self, duration: Duration) {
        let start = self.clock.now();
        let next_now = start + duration;
        if self.log_clock {
            let timer_count = self.state.lock().timers.len();
            eprintln!(
                "[scheduler] advance_clock({:?}) from {:?}, {} pending timers",
                duration, start, timer_count
            );
        }
        loop {
            self.run();
            if let Some(timer) = self.state.lock().timers.first()
                && timer.expiration <= next_now
            {
                let advance_to = timer.expiration;
                if self.log_clock {
                    eprintln!(
                        "[scheduler] Advancing clock {:?} -> {:?} for timer",
                        self.clock.now(),
                        advance_to
                    );
                }
                self.clock.advance(advance_to - self.clock.now());
            } else {
                break;
            }
        }
        self.clock.advance(next_now - self.clock.now());
        if self.log_clock {
            eprintln!(
                "[scheduler] advance_clock done, now at {:?}",
                self.clock.now()
            );
        }
    }

    fn park(&self, deadline: Option<Instant>) -> bool {
        let parking_allowed = {
            let mut state = self.state.lock();
            if mem::take(&mut state.blocking.completed_since_poll) {
                return true;
            }
            state.allow_parking || state.blocking.pending > 0
        };
        if parking_allowed {
            let start = Instant::now();
            // Enforce a hard timeout to prevent tests from hanging indefinitely
            let hard_deadline = start + Duration::from_secs(15);

            // Use the earlier of the provided deadline or the hard timeout deadline
            let effective_deadline = deadline
                .map(|d| d.min(hard_deadline))
                .unwrap_or(hard_deadline);

            // Park in small intervals to allow checking both deadlines
            const PARK_INTERVAL: Duration = Duration::from_millis(100);
            loop {
                let now = Instant::now();
                if now >= effective_deadline {
                    // Check if we hit the hard timeout
                    if now >= hard_deadline {
                        panic!(
                            "Test timed out after 15 seconds while parking. \
                            This may indicate a deadlock or missing waker.",
                        );
                    }
                    // Hit the provided deadline
                    return false;
                }

                let remaining = effective_deadline.saturating_duration_since(now);
                let park_duration = remaining.min(PARK_INTERVAL);
                let before_park = Instant::now();
                thread::park_timeout(park_duration);
                let elapsed = before_park.elapsed();

                // Advance the test clock by the real elapsed time while parking
                self.clock.advance(elapsed);

                // Check if any timers have expired after advancing the clock.
                // If so, return so the caller can process them.
                if self
                    .state
                    .lock()
                    .timers
                    .first()
                    .map_or(false, |t| t.expiration <= self.clock.now())
                {
                    return true;
                }

                // Check if we were woken up by a different thread.
                // We use a flag because timing-based detection is unreliable:
                // OS scheduling delays can cause elapsed >= park_duration even when
                // we were woken early by unpark().
                if std::mem::take(&mut self.state.lock().unparked) {
                    return true;
                }
            }
        } else if self.advance_clock_to_next_timer() {
            true
        } else if deadline.is_some() {
            false
        } else if cfg!(miri) {
            // miri cannot debug print backtraces with `miri-disable-isolation` enabled
            panic!("Parking forbidden. {}", self.pending_tasks());
        } else if self.state.lock().capture_pending_traces {
            let mut pending_traces = String::new();
            for (_, trace) in mem::take(&mut self.state.lock().pending_traces) {
                writeln!(pending_traces, "{:?}", exclude_wakers_from_trace(trace)).unwrap();
            }
            panic!(
                "Parking forbidden. {}Pending traces:\n{}",
                self.pending_tasks(),
                pending_traces
            );
        } else {
            panic!(
                "Parking forbidden. {}Re-run with {PENDING_TRACES_VAR_NAME}=1 to show pending traces",
                self.pending_tasks()
            );
        }
    }

    /// Lists the tasks that haven't finished, for the panic that reports that
    /// none of them can make progress.
    fn pending_tasks(&self) -> String {
        let mut pending = String::from("Pending tasks:\n");
        // Copied out, so that no session is used while `sessions` is borrowed.
        let sessions: Vec<_> = self
            .0
            .sessions
            .borrow()
            .iter()
            .map(|(session_id, session)| (*session_id, session.clone()))
            .collect();
        for (session_id, session) in sessions {
            for task in session.tasks() {
                writeln!(pending, "  {session_id:?}: {task}").unwrap();
            }
        }
        // Copied out as well: dropping an upgraded waker can schedule its task,
        // which takes the lock.
        let parked: Vec<_> = self.state.lock().parked.values().cloned().collect();
        for (waker, metadata) in parked {
            // Finished tasks and those that nothing can wake no longer upgrade.
            if waker.upgrade().is_some() {
                writeln!(
                    pending,
                    "  background: task {} spawned at {}",
                    metadata.id(),
                    metadata.location()
                )
                .unwrap();
            }
        }
        pending
    }
}

fn assert_correct_thread(expected: &Thread, state: &mut SchedulerState) {
    let current_thread = thread::current();
    if state.parking_allowed_once || current_thread.id() == expected.id() {
        return;
    }
    if state.blocking.workers.contains(&current_thread.id()) {
        return;
    }

    let message = format!(
        "Detected activity on thread {:?} {:?}, but test scheduler is running on {:?} {:?}. Your test is not deterministic.",
        current_thread.name(),
        current_thread.id(),
        expected.name(),
        expected.id(),
    );
    match state.phase {
        Phase::Running | Phase::Closing => {
            state.non_determinism_error = Some((message, Backtrace::new()))
        }
        // Nobody can report the error.
        Phase::Closed => {}
        Phase::Finished => panic!("{}", message),
    }
}

impl Scheduler for TestScheduler {
    fn is_main_thread(&self) -> bool {
        self.thread.id() == thread::current().id() && self.state.lock().is_main_thread
    }

    fn num_cpus(&self) -> usize {
        self.state
            .lock()
            .num_cpus_override
            .map_or(4, |count| count.get())
    }

    fn schedule_background_with_priority(
        &self,
        runnable: Runnable<RunnableMeta>,
        priority: Priority,
    ) {
        self.schedule(priority, Work::Background(runnable));
    }

    fn schedule_blocking(&self, runnable: Runnable<RunnableMeta>) {
        #[cfg(not(target_family = "wasm"))]
        let use_pool = {
            let mut state = self.state.lock();
            let use_pool = match state.phase {
                Phase::Running => state.blocking.enabled,
                Phase::Closing | Phase::Closed | Phase::Finished => false,
            };
            state.blocking.pending += usize::from(use_pool);
            use_pool
        };
        #[cfg(not(target_family = "wasm"))]
        if use_pool {
            let thread = self.thread.clone();
            let completion = mem::DropGuard::new(self.state.clone(), move |state| {
                let mut state = state.lock();
                state.blocking.workers.remove(&thread::current().id());
                state.blocking.pending -= 1;
                state.blocking.completed_since_poll = true;
                state.unparked = true;
                drop(state);
                thread.unpark();
            });
            blocking::unblock(move || {
                completion
                    .lock()
                    .blocking
                    .workers
                    .insert(thread::current().id());
                runnable.run();
            })
            .detach();
            return;
        }
        self.schedule_background(runnable);
    }

    #[track_caller]
    fn timer(&self, duration: Duration) -> Timer {
        let (tx, rx) = oneshot::channel();
        let state = &mut *self.state.lock();
        state.timers.push(ScheduledTimer {
            expiration: self.clock.now() + duration,
            _notify: tx,
        });
        state.timers.sort_by_key(|timer| timer.expiration);
        Timer::new(rx)
    }

    fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }

    fn start_dedicated_session(self: Arc<Self>, _options: DedicatedOptions) -> DedicatedExecutor {
        let session_id = SessionId::next();
        let notify = self.turn_requests(session_id);
        let (executor, seed) = DedicatedExecutor::unstarted(self.clock(), notify);
        let rejected = {
            let mut state = self.state.lock();
            match state.phase {
                Phase::Running | Phase::Closing => {
                    state.unstarted_sessions.insert(session_id, seed)
                }
                Phase::Closed | Phase::Finished => Some(seed),
            }
        };
        drop(rejected);
        executor
    }

    fn as_test(&self) -> Option<&TestScheduler> {
        Some(self)
    }
}

#[derive(Clone, Debug)]
pub struct TestSchedulerConfig {
    pub seed: u64,
    pub randomize_order: bool,
    pub allow_parking: bool,
    /// Record where pending tasks were last polled, to print when parking is
    /// forbidden. Defaults to the `PENDING_TRACES` environment variable.
    pub capture_pending_traces: bool,
    /// Print clock advances and expired timers. Defaults to the `DEBUG_SCHEDULER`
    /// environment variable.
    pub log_clock: bool,
    pub timeout_ticks: RangeInclusive<usize>,
}

impl TestSchedulerConfig {
    pub fn with_seed(seed: u64) -> Self {
        Self {
            seed,
            ..Default::default()
        }
    }
}

impl Default for TestSchedulerConfig {
    fn default() -> Self {
        Self {
            seed: 0,
            randomize_order: true,
            allow_parking: false,
            capture_pending_traces: env_flag(PENDING_TRACES_VAR_NAME),
            log_clock: env_flag(DEBUG_SCHEDULER_VAR_NAME),
            timeout_ticks: 1..=1000,
        }
    }
}

#[derive(Clone, Copy)]
enum StepFilter {
    All,
    BackgroundOnly,
}

struct ScheduledRunnable {
    priority: Priority,
    work: Work,
}

enum Work {
    /// Polls a task that isn't bound to a thread.
    Background(Runnable<RunnableMeta>),
    /// Gives a session, which owns its futures, one turn.
    SessionTurn(SessionId),
}

impl Work {
    fn session_id(&self) -> Option<SessionId> {
        match self {
            Work::Background(_) => None,
            Work::SessionTurn(session_id) => Some(*session_id),
        }
    }
}

struct ScheduledTimer {
    expiration: Instant,
    _notify: oneshot::Sender<()>,
}

#[derive(Default)]
struct BlockingTasks {
    #[cfg(not(target_family = "wasm"))]
    enabled: bool,
    pending: usize,
    workers: HashSet<thread::ThreadId>,
    /// The last worker may finish between polling the test and deciding to park.
    completed_since_poll: bool,
}

/// Where a scheduler is in the life of its [`TestRuntime`].
#[derive(Clone, Copy)]
enum Phase {
    /// The runtime exists and accepts work.
    Running,
    /// The runtime is cancelling its tasks. Destructors can still queue work,
    /// but it is cancelled without running.
    Closing,
    /// The runtime is gone. New work is cancelled.
    Closed,
    /// As `Closed`, but nondeterministic activity was already checked for, so
    /// further activity from another thread panics there.
    Finished,
}

struct SchedulerState {
    runnables: VecDeque<ScheduledRunnable>,
    timers: Vec<ScheduledTimer>,
    /// Tasks whose last poll was pending, keyed by the address of the task.
    /// A `WeakWaker` keeps that address from being reused. Addresses vary
    /// between runs, so this needs a map whose iteration order ignores them.
    parked: IndexMap<usize, (WeakWaker, RunnableMeta)>,
    /// Dedicated sessions, started from any thread, that haven't had a turn yet.
    unstarted_sessions: BTreeMap<SessionId, UnstartedSession>,
    blocked_sessions: Vec<SessionId>,
    randomize_order: bool,
    allow_parking: bool,
    blocking: BlockingTasks,
    timeout_ticks: RangeInclusive<usize>,
    capture_pending_traces: bool,
    next_trace_id: TraceId,
    pending_traces: BTreeMap<TraceId, Backtrace>,
    is_main_thread: bool,
    num_cpus_override: Option<std::num::NonZeroUsize>,
    non_determinism_error: Option<(String, Backtrace)>,
    parking_allowed_once: bool,
    phase: Phase,
    unparked: bool,
}

const WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    TracingWaker::clone_raw,
    TracingWaker::wake_raw,
    TracingWaker::wake_by_ref_raw,
    TracingWaker::drop_raw,
);

#[derive(Copy, Clone, Eq, PartialEq, PartialOrd, Ord)]
struct TraceId(usize);

struct TracingWaker {
    id: Option<TraceId>,
    awoken: Arc<AtomicBool>,
    thread: Thread,
    state: Arc<Mutex<SchedulerState>>,
}

impl Clone for TracingWaker {
    fn clone(&self) -> Self {
        let mut state = self.state.lock();
        let id = if state.capture_pending_traces {
            let id = state.next_trace_id;
            state.next_trace_id.0 += 1;
            state.pending_traces.insert(id, Backtrace::new_unresolved());
            Some(id)
        } else {
            None
        };
        Self {
            id,
            awoken: self.awoken.clone(),
            thread: self.thread.clone(),
            state: self.state.clone(),
        }
    }
}

impl Drop for TracingWaker {
    fn drop(&mut self) {
        assert_correct_thread(&self.thread, &mut self.state.lock());

        if let Some(id) = self.id {
            self.state.lock().pending_traces.remove(&id);
        }
    }
}

impl TracingWaker {
    fn wake(self) {
        self.wake_by_ref();
    }

    fn wake_by_ref(&self) {
        assert_correct_thread(&self.thread, &mut self.state.lock());

        let mut state = self.state.lock();
        if let Some(id) = self.id {
            state.pending_traces.remove(&id);
        }
        state.unparked = true;
        drop(state);
        self.awoken.store(true, SeqCst);
        self.thread.unpark();
    }

    fn clone_raw(waker: *const ()) -> RawWaker {
        let waker = waker as *const TracingWaker;
        // SAFETY: `waker` points to a live `Box<TracingWaker>` owned by the borrowed `Waker`.
        let waker = unsafe { &*waker };
        RawWaker::new(
            Box::into_raw(Box::new(waker.clone())) as *const (),
            &WAKER_VTABLE,
        )
    }

    fn wake_raw(waker: *const ()) {
        // SAFETY: `waker` transfers ownership of the `Box<TracingWaker>` allocated in `Waker::new` or `clone_raw`.
        let waker = unsafe { Box::from_raw(waker as *mut TracingWaker) };
        waker.wake();
    }

    fn wake_by_ref_raw(waker: *const ()) {
        let waker = waker as *const TracingWaker;
        // SAFETY: `waker` points to a live `Box<TracingWaker>` owned by the borrowed `Waker`.
        let waker = unsafe { &*waker };
        waker.wake_by_ref();
    }

    fn drop_raw(waker: *const ()) {
        // SAFETY: `waker` transfers ownership of the `Box<TracingWaker>` allocated in `Waker::new` or `clone_raw`.
        let waker = unsafe { Box::from_raw(waker as *mut TracingWaker) };
        drop(waker);
    }
}

struct Yield(usize);

/// A wrapper around `Arc<Mutex<StdRng>>` that provides convenient methods
/// for random number generation without requiring explicit locking.
#[derive(Clone)]
pub struct SharedRng(Arc<Mutex<StdRng>>);

impl SharedRng {
    /// Lock the inner RNG for direct access. Use this when you need multiple
    /// random operations without re-locking between each one.
    pub fn lock(&self) -> MutexGuard<'_, StdRng> {
        self.0.lock()
    }

    /// Generate a random value in the given range.
    pub fn random_range<T, R>(&self, range: R) -> T
    where
        T: SampleUniform,
        R: SampleRange<T>,
    {
        self.0.lock().random_range(range)
    }

    /// Generate a random boolean with the given probability of being true.
    pub fn random_bool(&self, p: f64) -> bool {
        self.0.lock().random_bool(p)
    }

    /// Generate a random value of the given type.
    pub fn random<T>(&self) -> T
    where
        StandardUniform: Distribution<T>,
    {
        self.0.lock().random()
    }

    /// Generate a random ratio - true with probability `numerator/denominator`.
    pub fn random_ratio(&self, numerator: u32, denominator: u32) -> bool {
        self.0.lock().random_ratio(numerator, denominator)
    }
}

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        if self.0 == 0 {
            Poll::Ready(())
        } else {
            self.0 -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

fn exclude_wakers_from_trace(mut trace: Backtrace) -> Backtrace {
    trace.resolve();
    let mut frames: Vec<BacktraceFrame> = trace.into();
    let waker_clone_frame_ix = frames.iter().position(|frame| {
        frame.symbols().iter().any(|symbol| {
            symbol
                .name()
                .is_some_and(|name| format!("{name:#?}") == type_name_of_val(&Waker::clone))
        })
    });

    if let Some(waker_clone_frame_ix) = waker_clone_frame_ix {
        frames.drain(..waker_clone_frame_ix + 1);
    }

    Backtrace::from(frames)
}
