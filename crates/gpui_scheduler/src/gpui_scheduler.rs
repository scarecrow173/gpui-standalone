#![doc = include_str!("../README.md")]
#![deny(clippy::missing_safety_doc, clippy::undocumented_unsafe_blocks)]

mod clock;
mod executor;
mod local_session;
#[cfg(any(test, feature = "test-support", feature = "bench-support"))]
mod seeds;
#[cfg(any(test, feature = "task-inspection"))]
mod task_inspection;
#[cfg(any(test, feature = "test-support"))]
mod test_clock;
#[cfg(any(test, feature = "test-support"))]
mod test_scheduler;
#[cfg(test)]
mod tests;

pub use async_task::Runnable;
pub use web_time::{Instant, SystemTime};

pub use clock::Clock;
pub use executor::{
    BackgroundExecutor, DedicatedBuilder, DedicatedExecutor, FallibleTask, LocalExecutor,
    SendLocalExecutor, Task,
};
#[cfg(any(test, feature = "test-support"))]
pub use local_session::SessionId;
#[cfg(not(any(test, feature = "test-support")))]
pub(crate) use local_session::SessionId;
pub use local_session::{
    Coalesced, LocalSession, NextIdleTurn, NotifyMode, PerTurn, TurnKind, WakeStatus,
};
#[cfg(any(test, feature = "test-support", feature = "bench-support"))]
pub use seeds::{calculate_seeds, env_seed};
#[cfg(any(test, feature = "test-support"))]
pub use seeds::{default_seed, print_seed_progress};
#[cfg(any(test, feature = "task-inspection"))]
pub use task_inspection::{TaskId, TaskSnapshot, TaskStatus};
#[cfg(any(test, feature = "test-support"))]
pub use test_clock::TestClock;
#[cfg(any(test, feature = "test-support"))]
pub use test_scheduler::{SharedRng, TestDriver, TestRuntime, TestScheduler, TestSchedulerConfig};

use futures::channel::oneshot;
use std::{
    any::Any,
    future::Future,
    panic::Location,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// When to give a [`LocalSession`] a turn. It never changes which session gets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalDispatch {
    /// Schedule each turn as ordinary local work.
    Normal,
    /// Prefer idle time where supported. The timeout applies separately to each poll.
    WhenIdle {
        /// Maximum deferral before requesting an ordinary poll, if any.
        timeout: Option<Duration>,
    },
}

/// Task priority for background tasks.
///
/// Higher priority tasks are more likely to be scheduled before lower priority tasks,
/// but this is not a strict guarantee - the scheduler may interleave tasks of different
/// priorities to prevent starvation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Priority {
    /// Dedicated realtime audio work, not a queue priority.
    #[deprecated(
        since = "0.4.0",
        note = "use spawn_dedicated_with_priority(ThreadPriority::High, ...) instead"
    )]
    RealtimeAudio,
    /// High priority - use for tasks critical to user experience/responsiveness.
    High,
    /// Medium priority - suitable for most use cases.
    #[default]
    Medium,
    /// Low priority - use for background work that can be deprioritized.
    Low,
}

impl Priority {
    /// Returns the relative probability weight for this priority level.
    /// Used by schedulers to determine task selection probability.
    pub const fn weight(self) -> u32 {
        match self {
            Priority::High => 60,
            Priority::Medium => 30,
            Priority::Low => 10,
            #[allow(deprecated)]
            Priority::RealtimeAudio => 0,
        }
    }
}

/// OS scheduling policy for a dedicated thread, ignored by the test scheduler
/// and by platforms that don't support the requested policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ThreadPriority {
    /// Use the platform default.
    #[default]
    Normal,
    /// Request realtime scheduling for latency-sensitive audio processing.
    High,
    /// Prioritize work that directly affects input or rendering latency.
    UserInteractive,
    /// Run long-lived work that can yield to interactive tasks.
    Utility,
}

/// The moment a task was spawned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpawnTime(Instant);

impl SpawnTime {
    /// Wraps `instant` as a task spawn timestamp.
    pub const fn new(instant: Instant) -> Self {
        Self(instant)
    }

    /// Returns the underlying [`Instant`].
    pub const fn instant(self) -> Instant {
        self.0
    }
}

/// Metadata attached to tasks and runnables for debugging and profiling.
#[derive(Clone, Copy, Debug)]
pub struct RunnableMeta {
    location: &'static Location<'static>,
    spawned: SpawnTime,
    #[cfg(any(test, feature = "task-inspection"))]
    id: TaskId,
}

impl RunnableMeta {
    #[track_caller]
    pub(crate) fn here() -> Self {
        Self {
            location: Location::caller(),
            spawned: SpawnTime::new(Instant::now()),
            #[cfg(any(test, feature = "task-inspection"))]
            id: TaskId::next(),
        }
    }

    /// The source location where the task was spawned.
    pub const fn location(&self) -> &'static Location<'static> {
        self.location
    }

    /// The moment the task was spawned.
    pub const fn spawned(&self) -> SpawnTime {
        self.spawned
    }

    /// The task's identity, which its polls and snapshots share.
    #[cfg(any(test, feature = "task-inspection"))]
    pub const fn id(&self) -> TaskId {
        self.id
    }
}

/// Services shared by every thread of an application or test.
///
/// It runs `Send` work. Local work belongs to a [`LocalSession`], which the
/// thread that polls it owns.
pub trait Scheduler: Send + Sync {
    /// Whether the current execution context is the scheduler's main thread.
    fn is_main_thread(&self) -> bool;

    /// Number of logical CPUs available for background work.
    fn num_cpus(&self) -> usize;

    /// Remaining time in the current idle slice, if metered.
    fn idle_time_remaining(&self) -> Option<Duration> {
        None
    }

    /// Acquires an optional platform guard held while parking a thread with a
    /// timeout, such as raised OS timer resolution on Windows.
    fn prepare_timed_park(&self) -> Option<ParkGuard> {
        None
    }

    /// Schedule a background task with the given priority.
    fn schedule_background_with_priority(
        &self,
        runnable: Runnable<RunnableMeta>,
        priority: Priority,
    );

    /// Enqueues synchronous work that may occupy a worker until it returns.
    /// Use a separate blocking pool where available. Single-threaded schedulers
    /// can explicitly delegate to [`Self::schedule_background`].
    fn schedule_blocking(&self, runnable: Runnable<RunnableMeta>);

    /// Schedule a background task with default (medium) priority.
    fn schedule_background(&self, runnable: Runnable<RunnableMeta>) {
        self.schedule_background_with_priority(runnable, Priority::default());
    }

    #[track_caller]
    fn timer(&self, timeout: Duration) -> Timer;
    fn clock(&self) -> Arc<dyn Clock>;

    /// Starts a session without waiting for its thread to initialize.
    /// Thread-backed schedulers delegate to [`DedicatedExecutor::start_thread`].
    fn start_dedicated_session(self: Arc<Self>, options: DedicatedOptions) -> DedicatedExecutor;

    #[cfg(any(test, feature = "test-support"))]
    fn as_test(&self) -> Option<&TestScheduler> {
        None
    }
}

impl dyn Scheduler {
    /// Whether this scheduler is a [`TestScheduler`].
    pub(crate) fn is_test(&self) -> bool {
        cfg_select! {
            any(test, feature = "test-support") => self.as_test().is_some(),
            _ => false,
        }
    }
}

/// Opaque RAII guard returned by [`Scheduler::prepare_timed_park`] and held
/// while a thread is parked with a timeout.
#[derive(Debug)]
#[must_use = "dropping the guard releases timed-park preparation"]
pub struct ParkGuard {
    _guard: Box<dyn Any>,
}

impl ParkGuard {
    /// Wraps `guard` so it is dropped when the timed park finishes.
    pub fn new(guard: impl Any) -> Self {
        Self {
            _guard: Box::new(guard),
        }
    }
}

/// Options for dedicated work, set through [`DedicatedBuilder`].
#[derive(Clone, Debug, Default)]
pub struct DedicatedOptions {
    /// The name of the thread the work runs on. Without one, the thread is
    /// named after its session.
    pub name: Option<String>,
    /// The scheduling priority of the dedicated thread.
    pub priority: ThreadPriority,
}

/// The longest delay passed to a [`Scheduler`], about 30 years. `Duration::MAX` stands for "never",
/// but it overflows an [`Instant`] and the nanosecond counts some platforms take.
pub(crate) const MAX_DELAY: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

/// A delay registered when the timer is created, not when it is first polled.
pub struct Timer(Option<oneshot::Receiver<()>>);

impl Timer {
    #[track_caller]
    fn after(scheduler: &dyn Scheduler, duration: Duration) -> Self {
        if duration.is_zero() {
            return Self(None);
        }
        scheduler.timer(duration.min(MAX_DELAY))
    }

    /// Creates a timer that completes when the sender signals or is dropped.
    pub(crate) fn new(rx: oneshot::Receiver<()>) -> Self {
        Self(Some(rx))
    }

    /// Creates a timer and a [`Runnable`] that completes it when run or dropped.
    ///
    /// Captures the caller's location and current [`Instant`] in the runnable's
    /// [`RunnableMeta`], for [`Scheduler::timer`] implementations that dispatch
    /// delayed work as [`Runnable`]s.
    #[track_caller]
    pub fn runnable() -> (Self, Runnable<RunnableMeta>) {
        let (tx, rx) = oneshot::channel();
        let (runnable, task) = async_task::Builder::new()
            .metadata(RunnableMeta::here())
            .spawn(
                move |_| async move {
                    let _ = tx.send(());
                },
                |_| {},
            );
        task.detach();
        (Self::new(rx), runnable)
    }
}

impl Future for Timer {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<()> {
        let Some(receiver) = &mut self.0 else {
            return Poll::Ready(());
        };
        Pin::new(receiver).poll(cx).map(|_| ())
    }
}
