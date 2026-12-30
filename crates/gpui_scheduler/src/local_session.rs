//! Sessions, which own the local futures of one thread.
//!
//! A [`LocalSession`] holds its futures and is `!Send`, so only its own thread
//! can poll or drop them. Other threads reach it through its inbox, which
//! carries wakes, cancellations and `Send` closures that create new futures.

mod inbox;
mod task;
#[cfg(test)]
mod tests;

pub(crate) use inbox::SessionHandle;
pub use inbox::{NextIdleTurn, TurnKind, WakeStatus};
pub(crate) use task::{Cancelled, PanicTarget, SessionTask};

#[cfg(any(test, feature = "test-support"))]
use crate::Clock;
#[cfg(not(target_family = "wasm"))]
use crate::Instant;
use crate::{
    LocalDispatch, LocalExecutor, RunnableMeta, Scheduler,
    local_session::{
        inbox::{DroppedTasks, Inbox, Next, PopKind, RearmOrWake, RearmWake},
        task::TaskHeader,
    },
};
use std::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    mem::DropGuard,
    ptr::NonNull,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
#[cfg(not(target_family = "wasm"))]
use std::{pin::Pin, task::Context, time::Duration};

/// Identifies a [`LocalSession`] within the process.
#[cfg_attr(
    not(any(test, feature = "test-support")),
    expect(
        unreachable_pub,
        reason = "re-exported publicly only under test-support"
    )
)]
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SessionId(u64);

impl SessionId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Relaxed))
    }
}

mod sealed {
    pub trait Sealed {}
}

/// Marker trait for a [`LocalSession`]'s wake notification mode.
pub trait NotifyMode: sealed::Sealed + 'static {}

/// Notification mode that calls `notify(LocalDispatch)` once for every queued turn.
pub struct PerTurn(());

impl sealed::Sealed for PerTurn {}
impl NotifyMode for PerTurn {}

/// Notification mode that calls `wake()` once on the idle-to-busy edge until
/// [`LocalSession::rearm_wake`] re-arms it.
pub struct Coalesced(());

impl sealed::Sealed for Coalesced {}
impl NotifyMode for Coalesced {}

#[must_use = "dropping an unstarted session cancels its work"]
pub(crate) struct UnstartedSession<M: NotifyMode = PerTurn> {
    inbox: DropGuard<Arc<Inbox>, fn(Arc<Inbox>)>,
    _mode: PhantomData<fn() -> M>,
}

#[cfg(any(test, feature = "test-support"))]
impl UnstartedSession<PerTurn> {
    pub(crate) fn new(
        clock: Arc<dyn Clock>,
        notify: impl Fn(LocalDispatch) + Send + Sync + 'static,
    ) -> (SessionHandle, Self) {
        Self::from_inbox(Inbox::new(clock, Lifetime::Work, notify))
    }
}

impl UnstartedSession<Coalesced> {
    fn with_wake(wake: impl Fn() + Send + Sync + 'static) -> (SessionHandle, Self) {
        Self::from_inbox(Inbox::with_wake(Lifetime::Work, wake))
    }
}

impl<M: NotifyMode> UnstartedSession<M> {
    fn from_inbox(inbox: Arc<Inbox>) -> (SessionHandle, Self) {
        let handle = inbox.handle();
        let unstarted = Self {
            inbox: DropGuard::new(inbox, |inbox| {
                inbox.close(Cancelled::AwaitPanics, || DroppedTasks::None)
            }),
            _mode: PhantomData,
        };
        (handle, unstarted)
    }

    pub(crate) fn start(
        self,
        session_id: SessionId,
        scheduler: Arc<dyn Scheduler>,
        host: Box<dyn SessionHost>,
    ) -> LocalSession<M> {
        let inbox = DropGuard::dismiss(self.inbox);
        LocalSession::from_inbox(session_id, scheduler, host, inbox)
    }
}

/// A dedicated session that hasn't reached its thread yet.
///
/// It already accepts work, which waits for [`Self::start`]. Dropping the seed
/// cancels that work.
#[must_use = "dropping the seed cancels the session's work"]
pub(crate) struct SessionSeed<M: NotifyMode = PerTurn> {
    session_id: SessionId,
    scheduler: Arc<dyn Scheduler>,
    unstarted: UnstartedSession<M>,
}

#[cfg(test)]
impl SessionSeed<PerTurn> {
    pub(crate) fn new(
        session_id: SessionId,
        scheduler: Arc<dyn Scheduler>,
        notify: impl Fn(LocalDispatch) + Send + Sync + 'static,
    ) -> (SessionHandle, Self) {
        let (handle, unstarted) = UnstartedSession::new(scheduler.clock(), notify);
        (
            handle,
            Self {
                session_id,
                scheduler,
                unstarted,
            },
        )
    }
}

impl SessionSeed<Coalesced> {
    pub(crate) fn with_wake(
        session_id: SessionId,
        scheduler: Arc<dyn Scheduler>,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> (SessionHandle, Self) {
        let (handle, unstarted) = UnstartedSession::with_wake(wake);
        (
            handle,
            Self {
                session_id,
                scheduler,
                unstarted,
            },
        )
    }
}

impl<M: NotifyMode> SessionSeed<M> {
    pub(crate) fn session_id(&self) -> SessionId {
        self.session_id
    }

    /// Binds the session to the current thread, which must belong to the seed's
    /// scheduler.
    ///
    /// The session closes at the end of the turn that leaves it without tasks,
    /// executors and other ways to submit work.
    pub(crate) fn start(self) -> LocalSession<M> {
        self.unstarted
            .start(self.session_id, self.scheduler, Box::new(ThreadHost))
    }
}

/// When a session closes by itself.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Lifetime {
    /// Never. Its owner can create an executor for new work at any time.
    Owner,
    /// At the end of a turn after which nothing can submit work.
    Work,
}

/// Adapts a [`LocalSession`] to the event loop driving its turns.
pub(crate) trait SessionHost {
    /// Whether panics in [`PanicTarget::Awaiter`] tasks unwind out of
    /// [`LocalSession::turn`] instead of propagating to the task's awaiter.
    fn unwinds_panics(&self) -> bool;

    /// Blocks `session_id` until `future` completes or `timeout` elapses.
    #[cfg(not(target_family = "wasm"))]
    fn block(
        &self,
        scheduler: &dyn Scheduler,
        session_id: SessionId,
        future: Pin<&mut dyn Future<Output = ()>>,
        timeout: Option<Duration>,
    );
}

/// Zero-sized host for sessions driven on a real OS thread.
struct ThreadHost;

impl SessionHost for ThreadHost {
    fn unwinds_panics(&self) -> bool {
        false
    }

    #[cfg(not(target_family = "wasm"))]
    fn block(
        &self,
        scheduler: &dyn Scheduler,
        _session_id: SessionId,
        mut future: Pin<&mut dyn Future<Output = ()>>,
        timeout: Option<Duration>,
    ) {
        use std::{
            sync::atomic::{AtomicBool, Ordering::SeqCst},
            task::{Wake, Waker},
            thread::{self, Thread},
        };

        struct Unpark {
            thread: Thread,
            // Nested blocks share the thread's token, so each tracks its own wakes.
            woken: AtomicBool,
        }

        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.woken.store(true, SeqCst);
                self.thread.unpark();
            }
        }

        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let unpark = Arc::new(Unpark {
            thread: thread::current(),
            woken: AtomicBool::new(false),
        });
        let waker = Waker::from(unpark.clone());
        let mut cx = Context::from_waker(&waker);
        let mut timed_park_guard = None;
        while future.as_mut().poll(&mut cx).is_pending() {
            loop {
                // Checked even after a wake, as a busy future may never stop waking itself.
                let remaining =
                    deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
                if remaining.is_some_and(|remaining| remaining.is_zero()) {
                    return;
                }
                if unpark.woken.swap(false, SeqCst) {
                    break;
                }
                match remaining {
                    Some(remaining) => {
                        let _guard =
                            timed_park_guard.get_or_insert_with(|| scheduler.prepare_timed_park());
                        thread::park_timeout(remaining);
                    }
                    None => thread::park(),
                }
            }
        }
    }
}

/// Owns the local futures of one session.
///
/// It is `!Send`, so its futures are always polled and dropped on the thread
/// that created it. Dropping it cancels all of its tasks.
///
/// An event loop owns the session and gives it one turn for each notification:
///
/// ```ignore
/// let session = LocalSession::new(scheduler, move |_dispatch| sender.send(()).unwrap());
/// let executor = session.executor();
/// for () in receiver {
///     session.turn();
/// }
/// ```
pub struct LocalSession<M: NotifyMode = PerTurn>(Rc<SessionState>, PhantomData<fn() -> M>);

#[derive(Clone, Copy)]
struct TaskList {
    head: Option<NonNull<TaskHeader>>,
    tail: Option<NonNull<TaskHeader>>,
    len: usize,
}

impl TaskList {
    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
            len: 0,
        }
    }

    const fn is_empty(self) -> bool {
        self.len == 0
    }
}

/// The part of a session that its executors share.
pub(crate) struct SessionState {
    #[cfg_attr(
        all(target_family = "wasm", not(any(test, feature = "test-support"))),
        expect(dead_code)
    )]
    session_id: SessionId,
    scheduler: Arc<dyn Scheduler>,
    host: Box<dyn SessionHost>,
    inbox: Arc<Inbox>,
    closed: Cell<bool>,
    tasks: Cell<TaskList>,
}

impl LocalSession<PerTurn> {
    /// Creates a session on the current thread, which must belong to `scheduler`.
    ///
    /// `notify` is called once for each turn the session needs, with the policy
    /// to schedule that turn with. It can be called on any thread, including
    /// inside a wake callback or a turn, so it must not block or take the turn
    /// itself. The session drops it when it closes, but a call that another
    /// thread had already begun can still arrive after [`Self::close`] returns.
    ///
    /// `notify` should not panic. A panic unwinds into whatever queued the turn,
    /// such as a [`Waker::wake`](std::task::Waker::wake) on another thread, and
    /// the turn stays queued without the event loop having heard of it.
    ///
    /// The session stays open without work, until it is dropped or [closed](Self::close).
    pub fn new(
        scheduler: Arc<dyn Scheduler>,
        notify: impl Fn(LocalDispatch) + Send + Sync + 'static,
    ) -> Self {
        Self::with_host(
            SessionId::next(),
            scheduler,
            Box::new(ThreadHost),
            Lifetime::Owner,
            notify,
        )
    }

    pub(crate) fn with_host(
        session_id: SessionId,
        scheduler: Arc<dyn Scheduler>,
        host: Box<dyn SessionHost>,
        lifetime: Lifetime,
        notify: impl Fn(LocalDispatch) + Send + Sync + 'static,
    ) -> Self {
        let inbox = Inbox::new(scheduler.clock(), lifetime, notify);
        Self::from_inbox(session_id, scheduler, host, inbox)
    }

    /// Takes at most one queued turn matching `kind`, returning whether one ran.
    #[inline]
    pub fn turn_kind(&self, kind: TurnKind) -> bool {
        self.run_turn(kind.into(), |_| {})
    }

    /// Takes at most one queued turn matching `kind`, invoking `around` with
    /// the task's metadata before polling it and dropping the returned guard
    /// right after the poll finishes. Returns whether a turn ran. If `around`
    /// panics, the task isn't polled and is queued again.
    #[inline]
    pub fn turn_kind_with<G>(
        &self,
        kind: TurnKind,
        around: impl FnOnce(RunnableMeta) -> G,
    ) -> bool {
        self.run_turn(kind.into(), around)
    }

    /// Returns the number of [`LocalDispatch::WhenIdle`] turns currently queued
    /// in this session's inbox.
    pub fn pending_idle_turns(&self) -> usize {
        self.0.inbox.pending_idle_turns()
    }

    /// Returns the earliest [`LocalDispatch::WhenIdle`] turn queued in this
    /// session's inbox on the scheduler's [`Clock`](crate::Clock).
    pub fn next_idle_turn(&self) -> NextIdleTurn {
        self.0.inbox.next_idle_turn()
    }
}

impl LocalSession<Coalesced> {
    /// Creates a session on the current thread that coalesces wake notifications.
    ///
    /// `wake` is called only when work arrives while no wake is in flight. After
    /// draining turns, call [`Self::rearm_wake`] to re-arm `wake` atomically if
    /// the inbox is empty, or [`Self::rearm_or_wake`] when yielding back to an
    /// event loop while work may remain. `wake` may be called from any thread,
    /// including while a task is being polled, and must not block on the session.
    /// A call that another thread had already begun can still arrive after
    /// [`Self::close`] returns.
    ///
    /// `wake` should not panic. A panic unwinds into whatever queued the work,
    /// such as a [`Waker::wake`](std::task::Waker::wake) on another thread. The
    /// work stays queued, and the next submission calls `wake` again.
    ///
    /// [`LocalDispatch::WhenIdle`] work has no idle lane of its own here and its
    /// timeout is ignored. Turns take it at a low priority instead: while
    /// normal work is queued, it gets one turn for every few normal ones.
    pub fn with_wake(
        scheduler: Arc<dyn Scheduler>,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        let inbox = Inbox::with_wake(Lifetime::Owner, wake);
        Self::from_inbox(SessionId::next(), scheduler, Box::new(ThreadHost), inbox)
    }

    fn close_when_unused(&self) -> bool {
        match self.0.inbox.lifetime() {
            Lifetime::Owner => false,
            Lifetime::Work => Rc::strong_count(&self.0) == 1 && self.0.tasks.get().is_empty(),
        }
    }

    /// Re-arms a coalesced wake notification if no turns remain queued.
    pub fn rearm_wake(&self) -> WakeStatus {
        match self.0.inbox.rearm_wake(self.close_when_unused()) {
            RearmWake::Rearmed => WakeStatus::Rearmed,
            RearmWake::MoreWork => WakeStatus::MoreWork,
            RearmWake::Unused => {
                self.close();
                WakeStatus::Rearmed
            }
        }
    }

    /// Re-arms a coalesced wake notification if no turns remain queued, or calls
    /// `wake` to schedule another slice when work remains.
    pub fn rearm_or_wake(&self) {
        match self.0.inbox.rearm_or_wake(self.close_when_unused()) {
            RearmOrWake::Done(call) => call.fire(&self.0.inbox),
            RearmOrWake::Unused => self.close(),
        }
    }
}

impl<M: NotifyMode> LocalSession<M> {
    fn from_inbox(
        session_id: SessionId,
        scheduler: Arc<dyn Scheduler>,
        host: Box<dyn SessionHost>,
        inbox: Arc<Inbox>,
    ) -> Self {
        let closed = inbox.is_closed();
        Self(
            Rc::new(SessionState {
                session_id,
                scheduler,
                host,
                inbox,
                closed: Cell::new(closed),
                tasks: Cell::new(TaskList::new()),
            }),
            PhantomData,
        )
    }

    /// Creates an executor that spawns onto this session. If the session is
    /// closed, the executor's tasks are cancelled right away.
    pub fn executor(&self) -> LocalExecutor {
        LocalExecutor::new(self.0.clone())
    }

    /// Takes at most one queued turn of any kind, returning whether one ran.
    #[inline]
    pub fn turn(&self) -> bool {
        self.run_turn(PopKind::Any, |_| {})
    }

    /// Takes at most one queued turn of any kind, invoking `around` with the
    /// task's metadata before polling it and dropping the returned guard right
    /// after the poll finishes. Returns whether a turn ran. If `around` panics,
    /// the task isn't polled and is queued again.
    #[inline]
    pub fn turn_with<G>(&self, around: impl FnOnce(RunnableMeta) -> G) -> bool {
        self.run_turn(PopKind::Any, around)
    }

    #[inline]
    fn run_turn<G>(&self, kind: PopKind, around: impl FnOnce(RunnableMeta) -> G) -> bool {
        match self.0.inbox.next(kind) {
            Next::Task(task) => {
                // Keep `SessionState`'s strong count elevated while the turn
                // runs so re-entrant turns or executor drops don't close a
                // `Lifetime::Work` session before this poll finishes.
                let state = self.0.clone();
                // If `around` unwinds, the task goes back in the queue with its wake intact.
                let task = DropGuard::new(task, |task| state.inbox.push(task));
                let guard = around(task.metadata());
                let task = DropGuard::dismiss(task);
                // SAFETY: `task` came out of `state`'s inbox, which only holds tasks spawned on
                // that inbox, and those belong to `state`.
                unsafe { task.run(&state) };
                drop(guard);
                drop(state);
                self.0.end_turn();
                true
            }
            Next::Empty => {
                self.0.end_turn();
                false
            }
            Next::Closing => {
                self.close();
                false
            }
            Next::Closed => false,
        }
    }

    /// Returns the number of turns currently queued in this session's inbox.
    pub fn pending_turns(&self) -> usize {
        self.0.inbox.len()
    }

    /// Describes the session's tasks, oldest first.
    ///
    /// A task submitted from another thread is listed once its first turn has
    /// started it. Finished tasks aren't listed, even while their
    /// [`Task`](crate::Task) handle still holds the output.
    #[cfg(any(test, feature = "task-inspection"))]
    pub fn tasks(&self) -> Vec<crate::TaskSnapshot> {
        self.0.task_snapshots()
    }

    /// Returns whether the session has been closed.
    pub fn is_closed(&self) -> bool {
        self.0.is_closed() || self.0.inbox.is_closed()
    }

    /// Whether the session is closed, or could be without cancelling anything.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn is_finished(&self) -> bool {
        self.0.is_closed() || self.0.inbox.is_closed() || self.0.is_out_of_work()
    }

    /// Cancels every task without polling it and rejects new ones. A task that
    /// is being polled is dropped when that poll returns.
    ///
    /// Awaiting one of the cancelled [`Task`](crate::Task)s panics, on any
    /// thread, unless the awaiter used [`Task::fallible`](crate::Task::fallible).
    /// [`Self::close_at_exit`] leaves it pending instead.
    pub fn close(&self) {
        self.0.close(Cancelled::AwaitPanics);
    }

    /// Closes the session like [`Self::close`], except that awaiting one of its
    /// [`Task`](crate::Task)s stays pending instead of panicking. That holds
    /// for the tasks this cancels and for tasks spawned on the session later.
    /// [`Task::fallible`](crate::Task::fallible) still resolves to `None`.
    ///
    /// Use this where the session's thread stops running tasks for good while
    /// other threads keep going, such as an application's main thread at quit.
    /// Work on those threads that awaits a task of this session then stalls
    /// until the process exits, where [`Self::close`] would make it panic.
    ///
    /// Does nothing to a session that is already closed or closing, whose
    /// awaiters keep panicking.
    pub fn close_at_exit(&self) {
        self.0.close(Cancelled::AwaitPends);
    }
}

impl<M: NotifyMode> Drop for LocalSession<M> {
    fn drop(&mut self) {
        self.close();
    }
}

impl SessionState {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn session_id(&self) -> SessionId {
        self.session_id
    }

    pub(crate) fn scheduler(&self) -> &Arc<dyn Scheduler> {
        &self.scheduler
    }

    pub(super) fn unwinds_panics(&self) -> bool {
        self.host.unwinds_panics()
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn block(
        &self,
        future: Pin<&mut dyn Future<Output = ()>>,
        timeout: Option<Duration>,
    ) {
        self.host
            .block(self.scheduler.as_ref(), self.session_id, future, timeout);
    }

    pub(crate) fn handle(&self) -> SessionHandle {
        self.inbox.handle()
    }

    #[inline]
    fn inbox(&self) -> &Arc<Inbox> {
        &self.inbox
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.closed.get()
    }

    /// Spawns a future that is already on this session's thread.
    #[track_caller]
    pub(crate) fn spawn<F>(&self, future: F, dispatch: LocalDispatch) -> SessionTask<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        TaskHeader::spawn_local(self, future, dispatch)
    }

    #[cfg(any(test, feature = "task-inspection"))]
    fn task_snapshots(&self) -> Vec<crate::TaskSnapshot> {
        let list = self.tasks.get();
        let mut snapshots = Vec::with_capacity(list.len);
        let mut next = list.head;
        while let Some(raw) = next {
            // SAFETY: A linked task holds `SESSION_OWNED`, which keeps it alive, and belongs to
            // `self`. `next` is only accessed on this `!Send` session's thread, and nothing here
            // runs code that could unlink a task.
            unsafe {
                let header = raw.as_ref();
                snapshots.push(header.snapshot(self));
                next = *header.next.get();
            }
        }
        snapshots
    }

    /// Appends `raw` to `self.tasks`.
    ///
    /// # Safety
    ///
    /// `raw` must point to the `TaskHeader` of a live, currently unlinked `TaskCell` belonging to
    /// `self` (`Arc::ptr_eq(&self.inbox, &header.inbox)`), with `SESSION_OWNED` set in `state`.
    unsafe fn link(&self, raw: NonNull<TaskHeader>) {
        let mut list = self.tasks.get();
        // SAFETY: Caller guarantees `raw` is a live unlinked `TaskHeader` belonging to `self`,
        // and `prev`, `next`, and `linked` are only accessed on this `!Send` session's thread.
        unsafe {
            let header = raw.as_ref();
            debug_assert!(Arc::ptr_eq(&self.inbox, &header.inbox));
            debug_assert!(!*header.linked.get());
            *header.linked.get() = true;
            *header.prev.get() = list.tail;
            *header.next.get() = None;
            match list.tail {
                Some(tail) => *tail.as_ref().next.get() = Some(raw),
                None => list.head = Some(raw),
            }
        }
        list.tail = Some(raw);
        list.len += 1;
        self.tasks.set(list);
    }

    /// Removes `raw` from `self.tasks` if currently linked, returning `true` when it was linked.
    ///
    /// # Safety
    ///
    /// `raw` must point to the `TaskHeader` of a live `TaskCell` belonging to `self`
    /// (`Arc::ptr_eq(&self.inbox, &header.inbox)`). When this returns `true`, ownership of `raw`'s
    /// `SESSION_OWNED` token transfers to the caller.
    unsafe fn unlink(&self, raw: NonNull<TaskHeader>) -> bool {
        // SAFETY: Caller guarantees `raw` is a live `TaskHeader` belonging to `self`,
        // and `prev`, `next`, and `linked` are only accessed on this `!Send` session's thread.
        unsafe {
            let header = raw.as_ref();
            debug_assert!(Arc::ptr_eq(&self.inbox, &header.inbox));
            if !*header.linked.get() {
                return false;
            }
            *header.linked.get() = false;
            let prev = (*header.prev.get()).take();
            let next = (*header.next.get()).take();
            let mut list = self.tasks.get();
            match prev {
                Some(prev) => *prev.as_ref().next.get() = next,
                None => list.head = next,
            }
            match next {
                Some(next) => *next.as_ref().prev.get() = prev,
                None => list.tail = prev,
            }
            list.len -= 1;
            self.tasks.set(list);
            true
        }
    }

    /// Whether nothing is left to do and nothing but the session's owner can
    /// submit more work.
    fn is_out_of_work(self: &Rc<Self>) -> bool {
        Rc::strong_count(self) == 1 && self.tasks.get().is_empty() && self.inbox.is_unused()
    }

    #[inline]
    fn end_turn(self: &Rc<Self>) {
        match self.inbox.lifetime() {
            Lifetime::Owner => {}
            Lifetime::Work => {
                if self.is_out_of_work() {
                    self.close(Cancelled::AwaitPanics);
                }
            }
        }
    }

    pub(crate) fn drop_executor(self: &Rc<Self>) {
        match self.inbox.lifetime() {
            Lifetime::Owner => {}
            Lifetime::Work => {
                if !self.is_closed()
                    && Rc::strong_count(self) == 2
                    && self.tasks.get().is_empty()
                    && self.inbox.is_unused()
                {
                    self.close(Cancelled::AwaitPanics);
                }
            }
        }
    }

    fn close(&self, cancelled: Cancelled) {
        self.closed.set(true);
        self.inbox.close(cancelled, || {
            let mut dropped = DroppedTasks::None;
            while let Some(head) = self.tasks.get().head {
                // SAFETY: `head` was linked into `self.tasks` with `SESSION_OWNED` on `self`.
                let was_linked = unsafe { self.unlink(head) };
                debug_assert!(was_linked);
                dropped = DroppedTasks::Some;
                // SAFETY: `unlink` removed `head` from `self.tasks` and transfers `SESSION_OWNED`.
                unsafe { TaskHeader::close_in_session(head, self) };
            }
            dropped
        });
    }
}
