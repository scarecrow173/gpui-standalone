//! Single-allocation local task representation, waker vtable, and output channel.

#[cfg(doc)]
use crate::LocalSession;
use crate::{
    LocalDispatch, RunnableMeta,
    local_session::{SessionState, inbox::Inbox},
};
#[cfg(any(test, feature = "task-inspection"))]
use crate::{TaskSnapshot, TaskStatus};
#[cfg(any(test, feature = "task-inspection"))]
use std::sync::atomic::AtomicU32;
use std::{
    any::Any,
    cell::UnsafeCell,
    future::Future,
    marker::PhantomData,
    mem,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    ptr::NonNull,
    rc::Rc,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
            fence,
        },
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    thread,
};

/// `Stage` holds a `Send` factory closure and has not been adopted by `SessionState` yet.
const UNSTARTED: u64 = 1 << 0;
/// A `TaskRef` is currently in `Inbox`.
const QUEUED: u64 = 1 << 1;
/// Cancelled by `SessionTask` drop, abandonment, or session close.
const CANCELLED: u64 = 1 << 2;
/// `SessionTask` has detached or dropped; no awaiter will read the output.
const DETACHED: u64 = 1 << 3;
/// `Stage` is being torn down; suppresses further wakes before `FUTURE_GONE` becomes visible.
const CLOSING_STAGE: u64 = 1 << 4;
/// `Stage` holds `Stage::Output` waiting for `SessionTask` to take or drop it.
const OUTPUT_READY: u64 = 1 << 5;
/// The future (or unstarted factory) has finished dropping; `is_finished()` is now true.
const FUTURE_GONE: u64 = 1 << 6;
/// `SessionState::tasks` holds an intrusive link to this task.
const SESSION_OWNED: u64 = 1 << 7;
/// `TaskHeader::awaiter` holds a registered awaiter `Waker`.
const AWAITER: u64 = 1 << 8;
/// `SessionTask::poll_output` is currently updating `TaskHeader::awaiter`.
const REGISTERING: u64 = 1 << 9;
/// Catch the task's panics on the session's thread and deliver them to its awaiter. See
/// [`PanicTarget::Awaiter`].
const PANIC_TO_AWAITER: u64 = 1 << 10;

/// Upper 52 bits count live reachability handles (`SessionTask` + `Waker`s + queued/running turn).
/// Allocation lifetime is `(state & REF_MASK) != 0 || (state & SESSION_OWNED) != 0`.
const REF_SHIFT: u32 = 12;
const REF_ONE: u64 = 1 << REF_SHIFT;
const REF_MASK: u64 = !((1 << REF_SHIFT) - 1);

/// Re-entrancy state of a task's poll frame, accessed exclusively on the session's thread.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PollState {
    Idle,
    Running,
    RunningWoken,
}

enum NeverStart {}

#[repr(transparent)]
struct Factory<S>(S);

trait StartFuture<F> {
    fn start(self, session: &Rc<SessionState>) -> F;
}

impl<F> StartFuture<F> for NeverStart {
    fn start(self, _session: &Rc<SessionState>) -> F {
        match self {}
    }
}

impl<S, F> StartFuture<F> for Factory<S>
where
    S: FnOnce(&Rc<SessionState>) -> F,
{
    fn start(self, session: &Rc<SessionState>) -> F {
        (self.0)(session)
    }
}

/// Where a panic in a task goes on a real thread. In a test it always unwinds
/// through the `TestDriver`, so that it fails the test even if nobody awaits
/// the task.
#[derive(Clone, Copy)]
pub(crate) enum PanicTarget {
    /// To whoever awaits the task. The session keeps running.
    ///
    /// That covers the task's factory, the polls of its future and, on the session's thread, the
    /// destructors of the three and of an output nobody takes. A destructor's panic reaches the
    /// awaiter if the future had finished without one, and otherwise goes no further than the
    /// panic hook.
    Awaiter,
    /// Out of [`LocalSession::turn`].
    Session,
}

enum Stage<S, F, T> {
    Unstarted(S),
    Running(F),
    Output(thread::Result<T>),
    Empty,
}

struct TaskVTable {
    run: unsafe fn(NonNull<TaskHeader>, &Rc<SessionState>),
    drop_in_session: unsafe fn(NonNull<TaskHeader>, &SessionState),
    drop_queued: unsafe fn(NonNull<TaskHeader>),
    poll_output: unsafe fn(NonNull<TaskHeader>, &mut Context<'_>, *mut ()),
    detach_task: unsafe fn(NonNull<TaskHeader>),
    cancel_task: unsafe fn(NonNull<TaskHeader>),
    dealloc: unsafe fn(NonNull<TaskHeader>),
}

/// The type-erased prefix of every [`TaskCell`], stored at offset 0.
pub(super) struct TaskHeader {
    vtable: &'static TaskVTable,
    pub(super) inbox: Arc<Inbox>,
    pub(super) metadata: RunnableMeta,
    dispatch: LocalDispatch,
    state: AtomicU64,
    awaiter: UnsafeCell<Option<Waker>>,
    poll_state: UnsafeCell<PollState>,
    /// How often the future has been polled. Only the session's thread writes it.
    #[cfg(any(test, feature = "task-inspection"))]
    polls: AtomicU32,
    pub(super) prev: UnsafeCell<Option<NonNull<TaskHeader>>>,
    pub(super) next: UnsafeCell<Option<NonNull<TaskHeader>>>,
    pub(super) linked: UnsafeCell<bool>,
}

#[repr(C)]
struct TaskCell<S, F, T> {
    header: TaskHeader,
    stage: UnsafeCell<Stage<S, F, T>>,
}

const _: () = {
    type WordReady = std::future::Ready<usize>;
    type ThreeWordReady = std::future::Ready<[usize; 2]>;
    type RemoteFactory = Factory<fn(&Rc<SessionState>) -> WordReady>;

    let meta = mem::size_of::<RunnableMeta>();
    #[cfg(target_pointer_width = "64")]
    {
        assert!(mem::size_of::<TaskHeader>() == 80 + meta);
        assert!(mem::size_of::<TaskCell<NeverStart, WordReady, usize>>() == 104 + meta);
        assert!(mem::size_of::<TaskCell<RemoteFactory, WordReady, usize>>() == 104 + meta);
        assert!(mem::size_of::<TaskCell<NeverStart, ThreeWordReady, usize>>() == 104 + meta);
    }
    #[cfg(target_pointer_width = "32")]
    {
        assert!(mem::size_of::<TaskHeader>() == 56 + meta);
        assert!(mem::size_of::<TaskCell<NeverStart, WordReady, usize>>() == 72 + meta);
        assert!(mem::size_of::<TaskCell<RemoteFactory, WordReady, usize>>() == 72 + meta);
        assert!(mem::size_of::<TaskCell<NeverStart, ThreeWordReady, usize>>() == 72 + meta);
    }
};

impl TaskHeader {
    #[track_caller]
    pub(super) fn spawn_local<F>(
        session: &SessionState,
        future: F,
        dispatch: LocalDispatch,
    ) -> SessionTask<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        if session.is_closed() {
            drop(future);
            return SessionTask::cancelled(session.inbox().cancelled());
        }
        let cell = Box::new(TaskCell::<NeverStart, F, F::Output> {
            header: TaskHeader {
                vtable: TaskCell::<NeverStart, F, F::Output>::VTABLE,
                inbox: session.inbox().clone(),
                metadata: RunnableMeta::here(),
                dispatch,
                state: AtomicU64::new(SESSION_OWNED | QUEUED | (2 * REF_ONE)),
                awaiter: UnsafeCell::new(None),
                poll_state: UnsafeCell::new(PollState::Idle),
                #[cfg(any(test, feature = "task-inspection"))]
                polls: AtomicU32::new(0),
                prev: UnsafeCell::new(None),
                next: UnsafeCell::new(None),
                linked: UnsafeCell::new(false),
            },
            stage: UnsafeCell::new(Stage::Running(future)),
        });
        let cell_ptr = Box::into_raw(cell);
        // SAFETY: `Box::into_raw` is non-null, and `header` is at offset 0 of `#[repr(C)] TaskCell`.
        let raw = unsafe { NonNull::new_unchecked(cell_ptr.cast::<TaskHeader>()) };
        // SAFETY: `raw` is a fresh unlinked `TaskCell` belonging to `session` with `SESSION_OWNED` set.
        unsafe { session.link(raw) };
        let task = SessionTask {
            handle: Handle::Live(raw),
            _marker: PhantomData,
        };
        session.inbox().push(TaskRef(raw));
        task
    }

    #[track_caller]
    pub(super) fn spawn_remote<S, F>(
        inbox: &Arc<Inbox>,
        panic_target: PanicTarget,
        start: S,
    ) -> SessionTask<F::Output>
    where
        S: FnOnce(&Rc<SessionState>) -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        if inbox.is_closed() {
            drop(start);
            return SessionTask::cancelled(inbox.cancelled());
        }
        let panic_flag = match panic_target {
            PanicTarget::Awaiter => PANIC_TO_AWAITER,
            PanicTarget::Session => 0,
        };
        let cell = Box::new(TaskCell::<Factory<S>, F, F::Output> {
            header: TaskHeader {
                vtable: TaskCell::<Factory<S>, F, F::Output>::VTABLE,
                inbox: inbox.clone(),
                metadata: RunnableMeta::here(),
                dispatch: LocalDispatch::Normal,
                state: AtomicU64::new(UNSTARTED | QUEUED | panic_flag | (2 * REF_ONE)),
                awaiter: UnsafeCell::new(None),
                poll_state: UnsafeCell::new(PollState::Idle),
                #[cfg(any(test, feature = "task-inspection"))]
                polls: AtomicU32::new(0),
                prev: UnsafeCell::new(None),
                next: UnsafeCell::new(None),
                linked: UnsafeCell::new(false),
            },
            stage: UnsafeCell::new(Stage::Unstarted(Factory(start))),
        });
        let cell_ptr = Box::into_raw(cell);
        // SAFETY: `Box::into_raw` is non-null, and `header` is at offset 0 of `#[repr(C)] TaskCell`.
        let raw = unsafe { NonNull::new_unchecked(cell_ptr.cast::<TaskHeader>()) };
        let task = SessionTask {
            handle: Handle::Live(raw),
            _marker: PhantomData,
        };
        inbox.push(TaskRef(raw));
        task
    }

    /// Reads `self.poll_state` on `session`'s owning thread.
    ///
    /// # Safety
    ///
    /// `self` must belong to `session` (`Arc::ptr_eq(&self.inbox, session.inbox())`).
    #[inline]
    unsafe fn poll_state(&self, session: &SessionState) -> PollState {
        debug_assert!(Arc::ptr_eq(&self.inbox, session.inbox()));
        // SAFETY: `SessionState` is `!Send + !Sync` and `self` belongs to `session`, witnessing
        // this task's owning thread. `PollState` is `Copy` and no reference escapes this call.
        unsafe { *self.poll_state.get() }
    }

    /// Replaces `self.poll_state` on `session`'s owning thread and returns the previous value.
    ///
    /// # Safety
    ///
    /// `self` must belong to `session` (`Arc::ptr_eq(&self.inbox, session.inbox())`).
    #[inline]
    unsafe fn set_poll_state(&self, session: &SessionState, next: PollState) -> PollState {
        debug_assert!(Arc::ptr_eq(&self.inbox, session.inbox()));
        // SAFETY: Same thread-ownership witness as `poll_state`, and no reference escapes this call.
        unsafe { mem::replace(&mut *self.poll_state.get(), next) }
    }

    /// Describes the task as it is now, on `session`'s owning thread.
    ///
    /// # Safety
    ///
    /// `self` must belong to `session` (`Arc::ptr_eq(&self.inbox, session.inbox())`).
    #[cfg(any(test, feature = "task-inspection"))]
    pub(super) unsafe fn snapshot(&self, session: &SessionState) -> TaskSnapshot {
        debug_assert!(Arc::ptr_eq(&self.inbox, session.inbox()));
        // SAFETY: The caller guarantees that `self` belongs to `session`.
        let poll_state = unsafe { self.poll_state(session) };
        let state = self.state.load(Acquire);
        let status = match poll_state {
            PollState::Running | PollState::RunningWoken => TaskStatus::Polling,
            PollState::Idle if state & CANCELLED != 0 => TaskStatus::Cancelled,
            PollState::Idle if state & QUEUED != 0 => TaskStatus::Scheduled,
            PollState::Idle => TaskStatus::Idle,
        };
        TaskSnapshot {
            id: self.metadata.id(),
            location: self.metadata.location(),
            spawned: self.metadata.spawned(),
            dispatch: self.dispatch,
            status,
            polls: self.polls.load(Relaxed),
        }
    }

    /// Drops an idle task's future in-place on `session`'s thread during `SessionState::close`,
    /// or marks an actively running task `CANCELLED` so its poll frame drops it on exit.
    ///
    /// # Safety
    ///
    /// `raw` must point to the `TaskHeader` of a live `TaskCell` belonging to `session`, already
    /// unlinked from `session.tasks`, and the caller must transfer ownership of `raw`'s
    /// `SESSION_OWNED` token to this call.
    pub(super) unsafe fn close_in_session(raw: NonNull<Self>, session: &SessionState) {
        let release_list = mem::DropGuard::new(raw, |raw| {
            // SAFETY: `close_in_session` owns `raw`'s `SESSION_OWNED` token until this guard runs.
            unsafe { release_session_owned(raw) };
        });
        // SAFETY: `SESSION_OWNED` keeps `raw` alive until `release_list` drops, and `raw` belongs to `session`.
        let (header, is_running) = unsafe {
            let header = raw.as_ref();
            (header, header.poll_state(session) != PollState::Idle)
        };
        let prev = header.state.fetch_or(CANCELLED, AcqRel);
        if !is_running && prev & (CLOSING_STAGE | FUTURE_GONE) == 0 {
            // SAFETY: `session` witnesses the owning thread while `poll_state` is `Idle`, so `Stage` is unborrowed.
            unsafe { (header.vtable.drop_in_session)(raw, session) };
        }
        drop(release_list);
    }
}

/// An owned `QUEUED` token stored in [`Inbox`].
///
/// Dropping it without calling [`Self::run`] clears `QUEUED`, drops any
/// unstarted `Send` factory, and releases the queued reference.
pub(super) struct TaskRef(NonNull<TaskHeader>);

// SAFETY: `TaskRef` never touches `Stage::Running` off-thread; dropping `TaskRef`
// on any thread only drops `Stage::Unstarted` (`S: Send`) or releases atomic refcounts.
unsafe impl Send for TaskRef {}

impl TaskRef {
    #[inline]
    pub(super) fn ptr_eq(&self, raw: NonNull<TaskHeader>) -> bool {
        self.0 == raw
    }

    /// Whether the task was cancelled with its future still to drop, which
    /// must not wait for idle time.
    #[inline]
    pub(super) fn needs_normal_teardown(&self) -> bool {
        // SAFETY: `self` owns 1 `REF_ONE` keeping `TaskHeader` alive.
        let state = unsafe { self.0.as_ref() }.state.load(Acquire);
        state & CANCELLED != 0 && state & (CLOSING_STAGE | FUTURE_GONE) == 0
    }

    #[inline]
    pub(super) fn dispatch(&self) -> LocalDispatch {
        if self.needs_normal_teardown() {
            return LocalDispatch::Normal;
        }
        // SAFETY: `self` owns 1 `REF_ONE` keeping `TaskHeader` alive.
        unsafe { self.0.as_ref() }.dispatch
    }

    pub(super) fn metadata(&self) -> RunnableMeta {
        // SAFETY: `self` owns 1 `REF_ONE` keeping `TaskHeader` alive.
        unsafe { self.0.as_ref() }.metadata
    }

    /// Takes the task's turn: polls its future, or drops it if the task was cancelled.
    ///
    /// # Safety
    ///
    /// The task must belong to `session`, which is the case for every `TaskRef` taken from
    /// `session`'s own inbox.
    pub(super) unsafe fn run(self, session: &Rc<SessionState>) {
        let this = mem::ManuallyDrop::new(self);
        let raw = this.0;
        // SAFETY: The caller guarantees that the task belongs to `session`, and a `&Rc<SessionState>`
        // only exists on the session's thread. `this` transfers its `QUEUED` state and `REF_ONE`.
        unsafe { (raw.as_ref().vtable.run)(raw, session) };
    }
}

impl Drop for TaskRef {
    fn drop(&mut self) {
        let raw = self.0;
        // SAFETY: `self` owns the `QUEUED` token and 1 `REF_ONE` on `raw`.
        unsafe { (raw.as_ref().vtable.drop_queued)(raw) };
    }
}

/// Atomically applies `set` (which must include `FUTURE_GONE`) and `clear`, and wakes any
/// registered awaiter when `REGISTERING` is not held. Returns the previous state word.
///
/// # Safety
///
/// - `raw` must point to the `TaskHeader` of a live `TaskCell`, and the caller must retain at
///   least one lifetime token (`REF_ONE` or `SESSION_OWNED`) not cleared by `clear` for the entire
///   duration of this call.
/// - The caller must be the unique winner of `CLOSING_STAGE` transitioning `FUTURE_GONE` from `0`
///   to `1`, and may include `OUTPUT_READY` in `set` only after writing `Stage::Output`.
unsafe fn finish_and_wake_awaiter(raw: NonNull<TaskHeader>, set: u64, clear: u64) -> u64 {
    debug_assert!(set & FUTURE_GONE != 0);
    // SAFETY: Caller holds a live `REF_ONE` or `SESSION_OWNED` keeping `raw` alive for this call.
    let header = unsafe { raw.as_ref() };
    let mut current = header.state.load(Relaxed);
    let prev = loop {
        let take_awaiter = (current & AWAITER != 0) && (current & REGISTERING == 0);
        let clear_mask = clear | if take_awaiter { AWAITER } else { 0 };
        let next = (current | set) & !clear_mask;
        match header
            .state
            .compare_exchange_weak(current, next, AcqRel, Acquire)
        {
            Ok(prev) => break prev,
            Err(actual) => current = actual,
        }
    };
    if (prev & AWAITER != 0) && (prev & REGISTERING == 0) {
        // SAFETY: We cleared `AWAITER` (`1 -> 0`) while `REGISTERING == 0` and set `FUTURE_GONE`
        // (`AcqRel`), giving exclusive ownership to take and wake the stored awaiter `Waker`.
        let waker = unsafe { (*header.awaiter.get()).take() };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
    prev
}

/// Releases a task's `SESSION_OWNED` token and deallocates the cell if no `REF_ONE` tokens remain.
///
/// # Safety
///
/// - `raw` must point to the `TaskHeader` of a live `TaskCell` already unlinked from `SessionState::tasks`.
/// - The caller must transfer ownership of `raw`'s `SESSION_OWNED` token to this call.
/// - If `(state & REF_MASK) == 0`, `Stage` must already be `Stage::Empty` and `awaiter` must be `None`.
#[inline]
unsafe fn release_session_owned(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller owns the `SESSION_OWNED` token on `raw` until `fetch_and` below.
    let (vtable, prev) = unsafe {
        let header = raw.as_ref();
        (
            header.vtable,
            header.state.fetch_and(!SESSION_OWNED, Release),
        )
    };
    debug_assert!(prev & SESSION_OWNED != 0);
    if (prev & REF_MASK) == 0 {
        fence(Acquire);
        // SAFETY: Both `REF_MASK` and `SESSION_OWNED` reached 0 after an `Acquire` fence, and `Stage` is `Empty`.
        unsafe { (vtable.dealloc)(raw) };
    }
}

/// Releases one `REF_ONE` token on a task whose `CLOSING_STAGE` or `FUTURE_GONE` bit is already set,
/// deallocating the cell if no lifetime tokens remain.
///
/// # Safety
///
/// - `raw` must point to the `TaskHeader` of a live `TaskCell` with `CLOSING_STAGE` or `FUTURE_GONE` set.
/// - The caller must transfer ownership of 1 `REF_ONE` token to this call.
/// - If this is the final lifetime token (`REF_MASK == REF_ONE` and `SESSION_OWNED == 0`),
///   `Stage` must already be `Stage::Empty` and `awaiter` must be `None`.
#[inline]
unsafe fn release_finished_ref(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller owns 1 `REF_ONE` on `raw` until `fetch_sub` below.
    let (vtable, prev) = unsafe {
        let header = raw.as_ref();
        (header.vtable, header.state.fetch_sub(REF_ONE, Release))
    };
    debug_assert!((prev & REF_MASK) >= REF_ONE);
    if (prev & REF_MASK) == REF_ONE && (prev & SESSION_OWNED) == 0 {
        fence(Acquire);
        // SAFETY: Both `REF_MASK` and `SESSION_OWNED` reached 0 after an `Acquire` fence, and `Stage` is `Empty`.
        unsafe { (vtable.dealloc)(raw) };
    }
}

/// Releases one `REF_ONE` token, either scheduling cancellation on the session thread if this was
/// the last reachability handle of an unfinished task or deallocating the cell if all tokens hit 0.
///
/// # Safety
///
/// - `raw` must point to the `TaskHeader` of a live `TaskCell`.
/// - The caller must transfer ownership of 1 `REF_ONE` token to this call.
/// - If `CLOSING_STAGE | FUTURE_GONE` is set and this is the final lifetime token,
///   `Stage` must already be `Stage::Empty` and `awaiter` must be `None`.
#[inline]
unsafe fn release_ref(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller owns 1 `REF_ONE` on `raw`, keeping `TaskHeader` alive until the CAS below succeeds.
    let header = unsafe { raw.as_ref() };
    let current = header.state.load(Relaxed);
    // Another reference outlives this one, so nothing needs cleaning up.
    if (current & REF_MASK) >= 2 * REF_ONE
        && header
            .state
            .compare_exchange_weak(current, current - REF_ONE, Release, Relaxed)
            .is_ok()
    {
        return;
    }
    // SAFETY: The fast path failed without consuming the caller's `REF_ONE`, which transfers here.
    unsafe { release_ref_slow(raw) }
}

/// The part of [`release_ref`] that can cancel or deallocate the task.
///
/// # Safety
///
/// Same as [`release_ref`].
#[inline(never)]
unsafe fn release_ref_slow(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller owns 1 `REF_ONE` on `raw`, keeping `TaskHeader` alive until the CAS below succeeds.
    let header = unsafe { raw.as_ref() };
    let vtable = header.vtable;
    let mut current = header.state.load(Relaxed);
    loop {
        debug_assert!((current & REF_MASK) >= REF_ONE);
        if (current & REF_MASK) >= 2 * REF_ONE || current & (CLOSING_STAGE | FUTURE_GONE) != 0 {
            let next = current - REF_ONE;
            match header
                .state
                .compare_exchange_weak(current, next, Release, Relaxed)
            {
                Ok(_) => {
                    if (next & REF_MASK) == 0 && (next & SESSION_OWNED) == 0 {
                        fence(Acquire);
                        // SAFETY: Both `REF_MASK` and `SESSION_OWNED` reached 0 after an `Acquire` fence.
                        unsafe { (vtable.dealloc)(raw) };
                    }
                    return;
                }
                Err(actual) => {
                    current = actual;
                    continue;
                }
            }
        }

        // Last remaining `REF_ONE` while `!(CLOSING_STAGE | FUTURE_GONE)`: task is now abandoned.
        // Keep our `REF_ONE` and atomically set `CANCELLED | QUEUED` to clean up on the session thread.
        //
        // Termination invariant: pushing `TaskRef` into a `Closed` inbox drops it synchronously via
        // `drop_queued` -> `release_ref`, which would re-enter this branch if the CAS below could
        // succeed against a `Closed` inbox. That cannot happen because `Inbox` only enters
        // `Phase::Closed` after `SessionState::close` (or `SessionSeed::drop`) has either set
        // `CLOSING_STAGE | FUTURE_GONE` on every task, which fails the CAS, or left an actively
        // polling task pinned by `run`'s `active_guard` `REF_ONE` (`REF_MASK >= 2 * REF_ONE` for any
        // other ref drop, exiting in the branch above).
        //
        // `inbox.is_closed()` isn't asserted here: the session can close between the load of
        // `current` and the CAS, which then fails and retries against the new state.
        debug_assert!(current & QUEUED == 0);
        debug_assert!(current & SESSION_OWNED != 0);
        let next = current | CANCELLED | QUEUED;
        let inbox = header.inbox.clone();
        match header
            .state
            .compare_exchange_weak(current, next, AcqRel, Relaxed)
        {
            Ok(_) => {
                inbox.push(TaskRef(raw));
                return;
            }
            Err(actual) => current = actual,
        }
    }
}

/// Schedules `raw` for a turn if not already queued or finished, without consuming the caller's ref.
///
/// # Safety
///
/// `raw` must point to the `TaskHeader` of a live `TaskCell`, and the caller must hold a borrowed
/// `REF_ONE` token that remains live for the entire duration of this call.
unsafe fn schedule_by_ref(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller holds a borrowed `REF_ONE` keeping `raw` alive for the entire call.
    let header = unsafe { raw.as_ref() };
    let mut current = header.state.load(Acquire);
    loop {
        if current & (CLOSING_STAGE | FUTURE_GONE) != 0 {
            return;
        }
        if current & QUEUED != 0 {
            // Load-bearing no-op RMW: a plain `Acquire` load does not enter `state`'s
            // modification order, so `run`'s `fetch_and(!QUEUED, AcqRel)` could miss
            // writes published before `wake_by_ref()`. This `AcqRel` CAS either lands
            // before `fetch_and(!QUEUED)` (synchronizing-with the queued poll) or fails
            // after it and loops to enqueue a new turn.
            match header
                .state
                .compare_exchange_weak(current, current, AcqRel, Acquire)
            {
                Ok(_) => return,
                Err(actual) => {
                    current = actual;
                    continue;
                }
            }
        }
        debug_assert!((current & REF_MASK) < REF_MASK);
        let next = (current | QUEUED) + REF_ONE;
        match header
            .state
            .compare_exchange_weak(current, next, AcqRel, Acquire)
        {
            Ok(_) => {
                header.inbox.push(TaskRef(raw));
                return;
            }
            Err(actual) => current = actual,
        }
    }
}

/// Schedules `raw` for a turn by consuming the caller's `REF_ONE` token (or releasing it if already
/// queued or finished).
///
/// # Safety
///
/// `raw` must point to the `TaskHeader` of a live `TaskCell`, and the caller must transfer
/// ownership of 1 `REF_ONE` token to this call (meeting `release_ref`'s preconditions if finished).
unsafe fn schedule_consuming_ref(raw: NonNull<TaskHeader>) {
    // SAFETY: Caller owns 1 `REF_ONE` on `raw` until transferred to `TaskRef` or `release_ref`.
    let header = unsafe { raw.as_ref() };
    let mut current = header.state.load(Acquire);
    loop {
        if current & (CLOSING_STAGE | FUTURE_GONE) != 0 {
            // SAFETY: Transfers caller's `REF_ONE` to `release_ref`.
            unsafe { release_ref(raw) };
            return;
        }
        if current & QUEUED != 0 {
            debug_assert!((current & REF_MASK) >= 2 * REF_ONE);
            match header
                .state
                .compare_exchange_weak(current, current - REF_ONE, AcqRel, Acquire)
            {
                Ok(_) => return,
                Err(actual) => {
                    current = actual;
                    continue;
                }
            }
        }
        let next = current | QUEUED;
        let inbox = header.inbox.clone();
        match header
            .state
            .compare_exchange_weak(current, next, AcqRel, Acquire)
        {
            Ok(_) => {
                inbox.push(TaskRef(raw));
                return;
            }
            Err(actual) => current = actual,
        }
    }
}

static WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

/// # Safety
///
/// `ptr` must have been created from `NonNull<TaskHeader>` of a live `TaskCell`, and the caller
/// must hold a borrowed `REF_ONE` token keeping it alive for the duration of this call.
unsafe fn waker_clone(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` was created from `NonNull<TaskHeader>` with a live `REF_ONE`.
    let prev = unsafe {
        let raw = NonNull::new_unchecked(ptr.cast_mut().cast::<TaskHeader>());
        raw.as_ref().state.fetch_add(REF_ONE, Relaxed)
    };
    debug_assert!((prev & REF_MASK) < REF_MASK);
    RawWaker::new(ptr, &WAKER_VTABLE)
}

/// # Safety
///
/// `ptr` must have been created from `NonNull<TaskHeader>` of a live `TaskCell`, and the caller
/// must transfer ownership of 1 `REF_ONE` token to this call.
unsafe fn waker_wake(ptr: *const ()) {
    // SAFETY: `ptr` is an owned `RawWaker` transferring 1 `REF_ONE`.
    unsafe {
        let raw = NonNull::new_unchecked(ptr.cast_mut().cast::<TaskHeader>());
        schedule_consuming_ref(raw);
    }
}

/// # Safety
///
/// `ptr` must have been created from `NonNull<TaskHeader>` of a live `TaskCell`, and the caller
/// must hold a borrowed `REF_ONE` token keeping it alive for the duration of this call.
unsafe fn waker_wake_by_ref(ptr: *const ()) {
    // SAFETY: `ptr` is a borrowed `RawWaker` whose owner holds a live `REF_ONE` for this call.
    unsafe {
        let raw = NonNull::new_unchecked(ptr.cast_mut().cast::<TaskHeader>());
        schedule_by_ref(raw);
    }
}

/// # Safety
///
/// `ptr` must have been created from `NonNull<TaskHeader>` of a live `TaskCell`, and the caller
/// must transfer ownership of 1 `REF_ONE` token to this call.
unsafe fn waker_drop(ptr: *const ()) {
    // SAFETY: `ptr` is an owned `RawWaker` transferring 1 `REF_ONE`.
    unsafe {
        let raw = NonNull::new_unchecked(ptr.cast_mut().cast::<TaskHeader>());
        release_ref(raw);
    }
}

impl<S, F, T> TaskCell<S, F, T>
where
    S: StartFuture<F> + 'static,
    F: Future<Output = T> + 'static,
    T: 'static,
{
    const VTABLE: &'static TaskVTable = &TaskVTable {
        run: Self::run,
        drop_in_session: Self::drop_in_session,
        drop_queued: Self::drop_queued,
        poll_output: Self::poll_output,
        detach_task: Self::detach_task,
        cancel_task: Self::cancel_task,
        dealloc: Self::dealloc,
    };

    /// Projects from `TaskHeader` (at offset 0) to the inline `Stage<S, F, T>` slot.
    ///
    /// # Safety
    ///
    /// `raw` must point to `header` of a live `TaskCell<S, F, T>` allocation with full `TaskCell`
    /// provenance (not shrunk to `TaskHeader`).
    #[inline]
    unsafe fn stage_ptr(raw: NonNull<TaskHeader>) -> *mut Stage<S, F, T> {
        let cell_ptr = raw.as_ptr().cast::<Self>();
        // SAFETY: Caller guarantees `raw` points to `header` at offset 0 of a valid
        // `TaskCell<S, F, T>` with full allocation provenance; `&raw const` projects to `stage`
        // without borrowing `TaskCell`.
        unsafe { UnsafeCell::raw_get(&raw const (*cell_ptr).stage) }
    }

    /// Leaves `Stage::Empty` behind, even if dropping the old stage panics.
    ///
    /// A future that has been polled is pinned, so it must be dropped without moving out of the
    /// cell first.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`, on its session's thread.
    /// - The caller must have exclusive access to `Stage`, having set `CLOSING_STAGE`.
    unsafe fn drop_stage_in_place(raw: NonNull<TaskHeader>) {
        // SAFETY: Caller guarantees exclusive access to a live `Stage`. Assignment drops the old
        // value in place.
        unsafe { *Self::stage_ptr(raw) = Stage::Empty };
    }

    /// Runs a destructor that belongs to the task. With `contain`, which is whether the task's
    /// panics go to its awaiter, a panic from it is returned instead of unwinding into the session.
    #[inline]
    fn drop_contained(contain: bool, destroy: impl FnOnce()) -> Option<Box<dyn Any + Send>> {
        if contain {
            panic::catch_unwind(AssertUnwindSafe(destroy)).err()
        } else {
            destroy();
            None
        }
    }

    /// Unlinks `raw` from `session`, drops its `Stage` in-place, and releases `SESSION_OWNED`.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session`.
    /// - The caller must hold a live `REF_ONE` token keeping `raw` valid throughout this call.
    /// - No reference into `Stage` may be active on the stack.
    unsafe fn cancel_on_session(raw: NonNull<TaskHeader>, session: &SessionState) {
        // SAFETY: Caller guarantees `raw` is live and belongs to `session` on `session`'s thread.
        let was_linked = unsafe {
            raw.as_ref().set_poll_state(session, PollState::Idle);
            session.unlink(raw)
        };
        let release_list = mem::DropGuard::new((raw, was_linked), |(raw, was_linked)| {
            if was_linked {
                // SAFETY: `unlink` removed `raw` from `session.tasks` and transferred `SESSION_OWNED`.
                unsafe { release_session_owned(raw) };
            }
        });
        // SAFETY: `session` witnesses the owning thread when no borrow of `Stage` is active.
        unsafe { Self::drop_in_session(raw, session) };
        drop(release_list);
    }

    /// Drops the completed `Stage`, publishes `result` (or drops it if cancelled/detached), wakes
    /// any registered awaiter, and releases `SESSION_OWNED`.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session` that has
    ///   not yet entered `CLOSING_STAGE | FUTURE_GONE`.
    /// - The caller must hold a live `REF_ONE` token keeping `raw` valid throughout this call.
    /// - No reference into `Stage` may be active on the stack.
    unsafe fn complete_on_session(
        raw: NonNull<TaskHeader>,
        session: &SessionState,
        result: thread::Result<T>,
    ) {
        // SAFETY: Caller (`run`) holds `active_guard`'s `REF_ONE` on `raw`, which belongs to `session`.
        let (header, was_linked) = unsafe {
            let header = raw.as_ref();
            header.set_poll_state(session, PollState::Idle);
            (header, session.unlink(raw))
        };
        let clear_session = if was_linked { SESSION_OWNED } else { 0 };

        let contain = header.state.fetch_or(CLOSING_STAGE, AcqRel) & PANIC_TO_AWAITER != 0;
        let unwind_during_drop = mem::DropGuard::new(raw, |raw| {
            // SAFETY: Caller holds `active_guard`'s `REF_ONE`, and we won `CLOSING_STAGE`.
            unsafe { finish_and_wake_awaiter(raw, FUTURE_GONE, UNSTARTED | clear_session) };
        });
        let drop_panic = Self::drop_contained(contain, || {
            // SAFETY: `session` witnesses the owning thread after `start`/`poll` finished, so `Stage` is unborrowed.
            unsafe { Self::drop_stage_in_place(raw) }
        });
        let result = match (drop_panic, result) {
            (None, result) => result,
            // Dropping its future is part of the task, which therefore panicked after all.
            (Some(payload), Ok(output)) => {
                drop(Self::drop_contained(contain, || drop(output)));
                Err(payload)
            }
            // The awaiter gets the task's first panic.
            (Some(_), Err(payload)) => Err(payload),
        };
        mem::DropGuard::dismiss(unwind_during_drop);

        let state = header.state.load(Acquire);
        let can_publish = state & (CANCELLED | DETACHED) == 0
            && !session.is_closed()
            && session.inbox().accepts_output();
        if can_publish {
            // SAFETY: `Stage` is `Empty` and `OUTPUT_READY` is not yet set, giving exclusive access.
            unsafe { *Self::stage_ptr(raw) = Stage::Output(result) };
            // SAFETY: Caller holds `active_guard`'s `REF_ONE`, and we won `CLOSING_STAGE`.
            let prev = unsafe {
                finish_and_wake_awaiter(raw, OUTPUT_READY | FUTURE_GONE, UNSTARTED | clear_session)
            };
            if prev & DETACHED != 0 {
                // `SessionTask` detached or cancelled before `OUTPUT_READY` became visible, so it
                // saw `OUTPUT_READY == 0` and left cleanup of `Stage::Output` to us.
                // SAFETY: `DETACHED` was set before `OUTPUT_READY`, so `SessionTask` is gone.
                let abandoned = unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
                drop(Self::drop_contained(contain, || drop(abandoned)));
            }
        } else {
            let finish = mem::DropGuard::new(raw, |raw| {
                // SAFETY: Caller holds `active_guard`'s `REF_ONE`, and we won `CLOSING_STAGE`.
                unsafe { finish_and_wake_awaiter(raw, FUTURE_GONE, UNSTARTED | clear_session) };
            });
            drop(Self::drop_contained(contain, || drop(result)));
            drop(finish);
        }
    }

    /// Cancels `raw` on `session`'s thread and releases `active_guard`'s finished `REF_ONE` token.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session`.
    /// - `active_guard` must own 1 `REF_ONE` token on `raw`.
    /// - No reference into `Stage` may be active on the stack.
    unsafe fn finish_cancelled_turn(
        raw: NonNull<TaskHeader>,
        session: &Rc<SessionState>,
        active_guard: mem::DropGuard<NonNull<TaskHeader>, fn(NonNull<TaskHeader>)>,
    ) {
        // SAFETY: Caller guarantees `Stage` is unborrowed on `session`'s thread and `active_guard` holds `REF_ONE`.
        unsafe { Self::cancel_on_session(raw, session) };
        mem::DropGuard::dismiss(active_guard);
        // SAFETY: `cancel_on_session` set `FUTURE_GONE`, transferring `active_guard`'s `REF_ONE`.
        unsafe { release_finished_ref(raw) };
    }

    /// Completes `raw` on `session`'s thread with `result` and releases `active_guard`'s finished
    /// `REF_ONE` token.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session`.
    /// - `active_guard` must own 1 `REF_ONE` token on `raw`.
    /// - No reference into `Stage` may be active on the stack.
    unsafe fn finish_completed_turn(
        raw: NonNull<TaskHeader>,
        session: &Rc<SessionState>,
        result: thread::Result<T>,
        active_guard: mem::DropGuard<NonNull<TaskHeader>, fn(NonNull<TaskHeader>)>,
    ) {
        // SAFETY: Caller guarantees `Stage` is unborrowed on `session`'s thread and `active_guard` holds `REF_ONE`.
        unsafe { Self::complete_on_session(raw, session, result) };
        mem::DropGuard::dismiss(active_guard);
        // SAFETY: `complete_on_session` set `FUTURE_GONE`, transferring `active_guard`'s `REF_ONE`.
        unsafe { release_finished_ref(raw) };
    }

    /// Executes one turn for `raw` on `session`'s thread, adopting any unstarted factory and
    /// polling or cancelling the future.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session`.
    /// - The caller must transfer ownership of a queued `TaskRef`'s `QUEUED` state and 1 `REF_ONE`
    ///   token to this call.
    unsafe fn run(raw: NonNull<TaskHeader>, session: &Rc<SessionState>) {
        let active_guard: mem::DropGuard<NonNull<TaskHeader>, fn(NonNull<TaskHeader>)> =
            mem::DropGuard::new(raw, |raw| {
                // SAFETY: `active_guard` owns the queued `REF_ONE` transferred from `TaskRef::run`.
                unsafe { release_ref(raw) };
            });
        // SAFETY: `active_guard` keeps `raw` alive throughout `run`, and `raw` belongs to `session`.
        let (header, current_poll) = unsafe {
            let header = raw.as_ref();
            (header, header.poll_state(session))
        };

        match current_poll {
            PollState::Idle => {}
            PollState::Running | PollState::RunningWoken => {
                header.state.fetch_and(!QUEUED, AcqRel);
                // SAFETY: `raw` belongs to `session`.
                unsafe { header.set_poll_state(session, PollState::RunningWoken) };
                return;
            }
        }

        let state = if header.state.load(Relaxed) & UNSTARTED == 0 {
            let state = header.state.fetch_and(!QUEUED, AcqRel);
            if state & (CLOSING_STAGE | FUTURE_GONE) != 0 {
                return;
            }
            if state & CANCELLED != 0 || session.is_closed() {
                // SAFETY: On `session`'s thread with `poll_state == Idle` and `active_guard` live.
                unsafe { Self::finish_cancelled_turn(raw, session, active_guard) };
                return;
            }
            state
        } else {
            let closed = session.is_closed();
            let clear_panic = if session.unwinds_panics() {
                PANIC_TO_AWAITER
            } else {
                0
            };
            let mut current = header.state.load(Relaxed);
            loop {
                // Only the `TaskRef` owner (`run` or `drop_queued`) can clear `UNSTARTED` or set
                // `CLOSING_STAGE` on an unstarted task.
                debug_assert_eq!(current & UNSTARTED, UNSTARTED);
                debug_assert_eq!(current & (CLOSING_STAGE | FUTURE_GONE), 0);
                let cancelling = current & CANCELLED != 0 || closed;
                let contain = current & PANIC_TO_AWAITER & !clear_panic != 0;
                let set = if cancelling {
                    CLOSING_STAGE
                } else {
                    SESSION_OWNED
                };
                let next = (current | set) & !(QUEUED | UNSTARTED | clear_panic);
                match header
                    .state
                    .compare_exchange_weak(current, next, AcqRel, Acquire)
                {
                    Ok(prev) => {
                        if cancelling {
                            // SAFETY: Transitioning `UNSTARTED -> CLOSING_STAGE` gives exclusive access to `Stage`.
                            let old_stage =
                                unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
                            let finish = mem::DropGuard::new(raw, |raw| {
                                // SAFETY: `active_guard` holds `REF_ONE` and we won `CLOSING_STAGE`.
                                unsafe { finish_and_wake_awaiter(raw, FUTURE_GONE, 0) };
                            });
                            drop(Self::drop_contained(contain, || drop(old_stage)));
                            drop(finish);
                            mem::DropGuard::dismiss(active_guard);
                            // SAFETY: `FUTURE_GONE` is now set, transferring `active_guard`'s `REF_ONE`.
                            unsafe { release_finished_ref(raw) };
                            return;
                        }
                        // SAFETY: `SESSION_OWNED` was just set on `session`'s thread for this unlinked task.
                        unsafe { session.link(raw) };
                        break prev & !clear_panic;
                    }
                    Err(actual) => current = actual,
                }
            }
        };

        // SAFETY: `raw` belongs to `session`; reset to `Idle` on every exit below.
        unsafe { header.set_poll_state(session, PollState::Running) };

        let panic_to_awaiter = state & PANIC_TO_AWAITER != 0;
        if state & UNSTARTED != 0 {
            // SAFETY: On `session`'s thread with `poll_state == Running` and `UNSTARTED` transitioned to `SESSION_OWNED`.
            let old_stage = unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
            let Stage::Unstarted(start) = old_stage else {
                unreachable!("UNSTARTED implies Stage::Unstarted");
            };

            let unwind_guard = mem::DropGuard::new((raw, session), |(raw, session)| {
                // SAFETY: `Stage` was moved out to `Empty`, and `active_guard` keeps `raw` alive on `session`'s thread.
                unsafe { Self::cancel_on_session(raw, session) };
            });
            let started = if panic_to_awaiter {
                panic::catch_unwind(AssertUnwindSafe(|| start.start(session)))
            } else {
                Ok(start.start(session))
            };
            mem::DropGuard::dismiss(unwind_guard);

            let future = match started {
                Ok(future) => future,
                Err(payload) => {
                    // SAFETY: `Stage` is `Empty` on `session`'s thread and `active_guard` is live.
                    unsafe {
                        Self::finish_completed_turn(raw, session, Err(payload), active_guard)
                    };
                    return;
                }
            };

            // SAFETY: Still on `session`'s thread with `poll_state == Running` and `Stage` `Empty`.
            unsafe {
                *Self::stage_ptr(raw) = Stage::Running(future);
            }

            if header.state.load(Acquire) & CANCELLED != 0 || session.is_closed() {
                // SAFETY: No borrow of `Stage` is active on `session`'s thread and `active_guard` is live.
                unsafe { Self::finish_cancelled_turn(raw, session, active_guard) };
                return;
            }
        }

        let unwind_guard = mem::DropGuard::new((raw, session), |(raw, session)| {
            // SAFETY: `poll` unwound so its borrow of `Stage` ended; `active_guard` keeps `raw` alive on `session`'s thread.
            unsafe { Self::cancel_on_session(raw, session) };
        });
        let raw_waker = RawWaker::new(raw.as_ptr().cast::<()>(), &WAKER_VTABLE);
        // SAFETY: `WAKER_VTABLE` upholds the `RawWaker` contract; `active_guard` keeps `raw` live
        // throughout `poll`, and `ManuallyDrop` avoids releasing the borrowed ref.
        let waker = mem::ManuallyDrop::new(unsafe { Waker::from_raw(raw_waker) });
        let mut cx = Context::from_waker(&waker);

        #[cfg(any(test, feature = "task-inspection"))]
        header
            .polls
            .store(header.polls.load(Relaxed).saturating_add(1), Relaxed);

        // SAFETY: We hold `poll_state == Running` on `session`'s thread; no re-entrant operation
        // touches `Stage` while `Running`, and `future` remains pinned inside `stage` until dropped.
        let poll_outcome = unsafe {
            let Stage::Running(future) = &mut *Self::stage_ptr(raw) else {
                unreachable!("started task must be in Stage::Running");
            };
            let future = Pin::new_unchecked(future);
            if panic_to_awaiter {
                panic::catch_unwind(AssertUnwindSafe(|| future.poll(&mut cx)))
            } else {
                Ok(future.poll(&mut cx))
            }
        };
        mem::DropGuard::dismiss(unwind_guard);

        match poll_outcome {
            Ok(Poll::Ready(output)) => {
                // SAFETY: `poll` returned so `Stage` is unborrowed on `session`'s thread, and `active_guard` is live.
                unsafe { Self::finish_completed_turn(raw, session, Ok(output), active_guard) };
                return;
            }
            Err(payload) => {
                // SAFETY: `poll` returned so `Stage` is unborrowed on `session`'s thread, and `active_guard` is live.
                unsafe { Self::finish_completed_turn(raw, session, Err(payload), active_guard) };
                return;
            }
            Ok(Poll::Pending) => {
                // SAFETY: `raw` belongs to `session`.
                let after_poll = unsafe { header.set_poll_state(session, PollState::Idle) };
                let after_state = header.state.load(Acquire);
                if after_state & CANCELLED != 0 || session.is_closed() {
                    // SAFETY: `poll_state` is `Idle` on `session`'s thread and `active_guard` is live.
                    unsafe { Self::finish_cancelled_turn(raw, session, active_guard) };
                    return;
                } else if after_poll == PollState::RunningWoken {
                    mem::DropGuard::dismiss(active_guard);
                    // SAFETY: Transfers `active_guard`'s `REF_ONE` into `schedule_consuming_ref`.
                    unsafe { schedule_consuming_ref(raw) };
                    return;
                } else if (after_state & REF_MASK) == REF_ONE {
                    // SAFETY: `poll_state` is `Idle` on `session`'s thread and `active_guard` is live.
                    unsafe { Self::finish_cancelled_turn(raw, session, active_guard) };
                    return;
                }
            }
        }
        drop(active_guard);
    }

    /// Drops `Stage` in-place on `session`'s thread and marks the task `FUTURE_GONE`.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>` belonging to `session`.
    /// - The caller must hold a live `REF_ONE` or `SESSION_OWNED` token keeping `raw` valid
    ///   throughout this call.
    /// - No reference into `Stage` may be active on the stack.
    unsafe fn drop_in_session(raw: NonNull<TaskHeader>, session: &SessionState) {
        // SAFETY: Caller holds a live `REF_ONE` or `SESSION_OWNED` keeping `raw` valid on `session`'s thread.
        let header = unsafe { raw.as_ref() };
        debug_assert!(Arc::ptr_eq(&header.inbox, session.inbox()));
        let prev = header.state.fetch_or(CLOSING_STAGE, AcqRel);
        if prev & (CLOSING_STAGE | FUTURE_GONE) != 0 {
            return;
        }
        let finish = mem::DropGuard::new(raw, |raw| {
            // SAFETY: Caller holds `REF_ONE` or `SESSION_OWNED` until `drop_in_session` returns, and we won `CLOSING_STAGE`.
            unsafe { finish_and_wake_awaiter(raw, FUTURE_GONE, UNSTARTED) };
        });
        // A cancelled task has no awaiter that could take the panic.
        drop(Self::drop_contained(prev & PANIC_TO_AWAITER != 0, || {
            // SAFETY: `session` witnesses the owning thread with no active borrow of `Stage`, and we won `CLOSING_STAGE`.
            unsafe { Self::drop_stage_in_place(raw) }
        }));
        drop(finish);
    }

    /// Drops an unrun `TaskRef` on any thread, destroying `Stage::Unstarted` (`S: Send`) if the
    /// task was never adopted by its session and releasing the queued `REF_ONE` token.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`.
    /// - The caller must transfer ownership of a queued `TaskRef`'s `QUEUED` state and 1 `REF_ONE`
    ///   token to this call.
    unsafe fn drop_queued(raw: NonNull<TaskHeader>) {
        // SAFETY: Caller (`TaskRef::drop`) holds 1 `REF_ONE` keeping `raw` alive until released below.
        let header = unsafe { raw.as_ref() };
        let mut current = header.state.load(Acquire);
        while current & UNSTARTED != 0 {
            debug_assert_eq!(current & (CLOSING_STAGE | FUTURE_GONE), 0);
            let next = (current | CLOSING_STAGE) & !UNSTARTED;
            match header
                .state
                .compare_exchange_weak(current, next, AcqRel, Acquire)
            {
                Ok(_) => {
                    // SAFETY: `UNSTARTED` is only set while the initial `TaskRef` owns `Stage::Unstarted`,
                    // and transitioning `UNSTARTED -> CLOSING_STAGE` gives exclusive ownership of `S: Send`.
                    let old_stage =
                        unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
                    let finish = mem::DropGuard::new(raw, |raw| {
                        let release = mem::DropGuard::new(raw, |raw| {
                            // SAFETY: `FUTURE_GONE` was set below, transferring `TaskRef`'s `REF_ONE`.
                            unsafe { release_finished_ref(raw) };
                        });
                        // SAFETY: `TaskRef`'s `REF_ONE` is held until `release` runs, and we won `CLOSING_STAGE`.
                        unsafe { finish_and_wake_awaiter(raw, FUTURE_GONE, QUEUED) };
                        drop(release);
                    });
                    match old_stage {
                        Stage::Unstarted(start) => drop(start),
                        Stage::Running(_) | Stage::Output(_) | Stage::Empty => {
                            unreachable!("UNSTARTED is only set while Stage holds Unstarted")
                        }
                    }
                    drop(finish);
                    return;
                }
                Err(actual) => current = actual,
            }
        }
        header.state.fetch_and(!QUEUED, AcqRel);
        // SAFETY: Transfers `TaskRef`'s `REF_ONE` to `release_ref`.
        unsafe { release_ref(raw) };
    }

    /// Polls or registers an awaiter for `SessionTask<T>`, writing `Poll<Option<thread::Result<T>>>`
    /// to `out_ptr`.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`.
    /// - The caller must have exclusive `&mut` access to the unique `SessionTask<T>` (`DETACHED == 0`,
    ///   `REGISTERING == 0`) and hold its `REF_ONE` token for the duration of this call.
    /// - `out_ptr` must be valid and aligned for writes of `Poll<Option<thread::Result<T>>>`.
    unsafe fn poll_output(raw: NonNull<TaskHeader>, cx: &mut Context<'_>, out_ptr: *mut ()) {
        let out_ptr = out_ptr.cast::<Poll<Option<thread::Result<T>>>>();
        // SAFETY: Caller (`SessionTask::poll_output`) holds `SessionTask`'s `REF_ONE` throughout this call.
        let header = unsafe { raw.as_ref() };

        let mut state = header.state.load(Acquire);
        if state & (OUTPUT_READY | FUTURE_GONE) == 0 {
            loop {
                if state & (OUTPUT_READY | FUTURE_GONE) != 0 {
                    break;
                }
                debug_assert!(state & REGISTERING == 0);
                match header.state.compare_exchange_weak(
                    state,
                    state | REGISTERING,
                    AcqRel,
                    Acquire,
                ) {
                    Ok(_) => break,
                    Err(actual) => state = actual,
                }
            }

            if state & (OUTPUT_READY | FUTURE_GONE) == 0 {
                let clear_registering = mem::DropGuard::new(raw, |raw| {
                    // SAFETY: `SessionTask`'s `REF_ONE` is still live and `REGISTERING` is held.
                    let stale = unsafe {
                        let header = raw.as_ref();
                        let stale = (*header.awaiter.get()).take();
                        header.state.fetch_and(!(REGISTERING | AWAITER), AcqRel);
                        stale
                    };
                    drop(stale);
                });

                // SAFETY: `REGISTERING` grants exclusive access to `header.awaiter` because
                // `&mut SessionTask` is unique and producers skip `awaiter` while `REGISTERING` is set.
                unsafe {
                    match &mut *header.awaiter.get() {
                        Some(existing) if existing.will_wake(cx.waker()) => {}
                        slot => *slot = Some(cx.waker().clone()),
                    }
                }

                let mut cur = header.state.load(Acquire);
                loop {
                    if cur & (OUTPUT_READY | FUTURE_GONE) != 0 {
                        // Producer finished while we held `REGISTERING` and left cleanup of `awaiter` to us.
                        drop(clear_registering);
                        state = header.state.load(Acquire);
                        break;
                    }
                    match header.state.compare_exchange_weak(
                        cur,
                        (cur | AWAITER) & !REGISTERING,
                        AcqRel,
                        Acquire,
                    ) {
                        Ok(_) => {
                            mem::DropGuard::dismiss(clear_registering);
                            return;
                        }
                        Err(actual) => cur = actual,
                    }
                }
            }
        }

        let result = if state & OUTPUT_READY != 0 {
            // SAFETY: `OUTPUT_READY` was observed (`Acquire`) while `SessionTask` is still alive
            // (`DETACHED == 0`), so `complete_on_session` transferred exclusive ownership of
            // `Stage::Output` to `SessionTask`.
            let old_stage = unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
            match old_stage {
                Stage::Output(result) => Some(result),
                Stage::Unstarted(_) | Stage::Running(_) | Stage::Empty => {
                    unreachable!("OUTPUT_READY guarantees Stage::Output")
                }
            }
        } else {
            None
        };
        // SAFETY: `out_ptr` points to `SessionTask::poll_output`'s stack `Poll` slot.
        unsafe { *out_ptr = Poll::Ready(result) };
    }

    /// Drops any cleared awaiter or unclaimed output after transitioning `DETACHED` (`0 -> 1`) and
    /// `AWAITER` (`1 -> 0`), then releases `SessionTask`'s `REF_ONE` token.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`.
    /// - `prev` must be the previous `state` word returned by an `AcqRel` CAS that set `DETACHED`
    ///   (from `0 -> 1`) and cleared `AWAITER` while `REGISTERING == 0`.
    /// - The caller must transfer ownership of `SessionTask`'s `REF_ONE` token to this call.
    unsafe fn release_detached_handle(raw: NonNull<TaskHeader>, prev: u64) {
        let release = mem::DropGuard::new(raw, |raw| {
            // SAFETY: Transfers `SessionTask`'s `REF_ONE` after awaiter/output cleanup finishes.
            unsafe {
                if prev & (CLOSING_STAGE | FUTURE_GONE) != 0 {
                    release_finished_ref(raw);
                } else {
                    release_ref(raw);
                }
            }
        });
        if prev & AWAITER != 0 {
            // SAFETY: Caller cleared `AWAITER` (`1 -> 0`) while `REGISTERING == 0` (`AcqRel`).
            drop(unsafe { (*raw.as_ref().awaiter.get()).take() });
        }
        if prev & OUTPUT_READY != 0 {
            // SAFETY: `OUTPUT_READY` was set before `DETACHED` (`AcqRel`), giving exclusive ownership.
            let old_stage = unsafe { mem::replace(&mut *Self::stage_ptr(raw), Stage::Empty) };
            drop(old_stage);
        }
        drop(release);
    }

    /// Consumes the unique `SessionTask<T>` without cancelling the task, cleaning up any registered
    /// awaiter or unconsumed output and releasing `SessionTask`'s `REF_ONE` token.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`.
    /// - The caller must consume the unique `SessionTask<T>` (`DETACHED == 0`, `REGISTERING == 0`)
    ///   and transfer ownership of its `REF_ONE` token to this call.
    unsafe fn detach_task(raw: NonNull<TaskHeader>) {
        // SAFETY: Caller (`SessionTask::detach`) owns `SessionTask`'s `REF_ONE` until released below.
        let header = unsafe { raw.as_ref() };
        let mut current = header.state.load(Relaxed);
        let prev = loop {
            debug_assert!(current & REGISTERING == 0);
            let next = (current | DETACHED) & !AWAITER;
            match header
                .state
                .compare_exchange_weak(current, next, AcqRel, Acquire)
            {
                Ok(prev) => break prev,
                Err(actual) => current = actual,
            }
        };
        // SAFETY: The CAS above set `DETACHED` and cleared `AWAITER` (`AcqRel`), transferring `SessionTask`'s `REF_ONE`.
        unsafe { Self::release_detached_handle(raw, prev) };
    }

    /// Consumes the unique `SessionTask<T>` and cancels the task, scheduling cleanup on the session
    /// thread if needed or releasing `SessionTask`'s `REF_ONE` token directly.
    ///
    /// # Safety
    ///
    /// - `raw` must point to `header` of a live `TaskCell<S, F, T>`.
    /// - The caller must consume the unique `SessionTask<T>` (`DETACHED == 0`, `REGISTERING == 0`)
    ///   and transfer ownership of its `REF_ONE` token to this call.
    unsafe fn cancel_task(raw: NonNull<TaskHeader>) {
        // SAFETY: Caller (`SessionTask::drop`) owns `SessionTask`'s `REF_ONE` until queued or released below.
        let header = unsafe { raw.as_ref() };
        let mut current = header.state.load(Relaxed);
        let prev = loop {
            debug_assert!(current & REGISTERING == 0);
            let will_queue = current & (CLOSING_STAGE | FUTURE_GONE | QUEUED) == 0;
            let set = CANCELLED | DETACHED | if will_queue { QUEUED } else { 0 };
            let next = (current | set) & !AWAITER;
            match header
                .state
                .compare_exchange_weak(current, next, AcqRel, Acquire)
            {
                Ok(prev) => break prev,
                Err(actual) => current = actual,
            }
        };
        if prev & (CLOSING_STAGE | FUTURE_GONE | QUEUED) == 0 {
            // If `inbox` was already `Closed` at the CAS, this task is either `UNSTARTED` (retired
            // directly by `drop_queued`) or actively polling under `run`'s `active_guard`
            // (`REF_MASK >= 2 * REF_ONE`), so synchronous `drop_queued` -> `release_ref` terminates in
            // one step; see `release_ref_slow`. If the session closes after the CAS, the `Closed`
            // inbox drops the push below and `drop_queued` -> `release_ref` retires the task. Neither
            // case can be asserted from `inbox.is_closed()`, which may change between the CAS and here.
            if prev & AWAITER != 0 {
                let push_guard = mem::DropGuard::new(raw, |raw| {
                    // SAFETY: `SessionTask`'s `REF_ONE` is still held until transferred into `TaskRef(raw)`.
                    let inbox = unsafe { raw.as_ref() }.inbox.clone();
                    inbox.push(TaskRef(raw));
                });
                // SAFETY: We cleared `AWAITER` (`1 -> 0`) while `REGISTERING == 0` (`AcqRel`).
                drop(unsafe { (*header.awaiter.get()).take() });
                drop(push_guard);
                return;
            }
            let inbox = header.inbox.clone();
            inbox.push(TaskRef(raw));
            return;
        }

        let release_guard = mem::DropGuard::new((raw, prev), |(raw, prev)| {
            // SAFETY: The CAS above set `DETACHED` and cleared `AWAITER` (`AcqRel`), transferring `SessionTask`'s `REF_ONE`.
            unsafe { Self::release_detached_handle(raw, prev) };
        });
        if prev & (CLOSING_STAGE | FUTURE_GONE) == 0 {
            match header.dispatch {
                LocalDispatch::Normal => {}
                LocalDispatch::WhenIdle { timeout: _ } => {
                    let inbox = header.inbox.clone();
                    inbox.promote_to_normal(raw);
                }
            }
        }
        drop(release_guard);
    }

    /// Reconstructs and drops `Box<TaskCell<S, F, T>>` once all lifetime tokens have reached 0.
    ///
    /// # Safety
    ///
    /// - `raw` must have been allocated via `Box::into_raw(Box::new(TaskCell::<S, F, T> { .. }))`.
    /// - Both `state & REF_MASK` and `state & SESSION_OWNED` must have reached `0` with an `Acquire`
    ///   synchronization edge observing all prior accesses across threads.
    /// - `Stage` must be `Stage::Empty`, `awaiter` must be `None`, and `raw` must never be accessed
    ///   again after entering `dealloc`.
    unsafe fn dealloc(raw: NonNull<TaskHeader>) {
        // SAFETY: `REF_MASK` and `SESSION_OWNED` both reached 0 after an `Acquire` fence.
        debug_assert!(match unsafe { &*Self::stage_ptr(raw) } {
            Stage::Empty => true,
            Stage::Unstarted(_) | Stage::Running(_) | Stage::Output(_) => false,
        });
        // SAFETY: Exclusive ownership prior to `Box::from_raw`; no awaiter waker may remain.
        debug_assert!(unsafe { (*raw.as_ref().awaiter.get()).is_none() });
        let cell_ptr = raw.as_ptr().cast::<Self>();
        // SAFETY: `cell_ptr` was allocated via `Box::into_raw`, `Stage` is `Stage::Empty`,
        // and no live references to `cell_ptr` remain.
        drop(unsafe { Box::from_raw(cell_ptr) });
    }
}

/// What awaiting a task does when the task has no output to give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cancelled {
    /// The await panics: the session closed, or the awaiter already took the
    /// output.
    AwaitPanics,
    /// The await stays pending: the session closed with
    /// [`LocalSession::close_at_exit`](crate::LocalSession::close_at_exit).
    AwaitPends,
}

enum Handle {
    /// Owns one `REF_ONE` of the task.
    Live(NonNull<TaskHeader>),
    /// The task resolved, or its session had closed before it was spawned.
    Resolved(Cancelled),
}

/// Awaits a task that runs on a session. Dropping it cancels the task.
pub(crate) struct SessionTask<T> {
    handle: Handle,
    _marker: PhantomData<T>,
}

// SAFETY: `SessionTask<T>` only exposes `T` (never `F`, which stays on the session thread),
// so moving `SessionTask<T>` across threads is sound whenever `T: Send`.
unsafe impl<T: Send> Send for SessionTask<T> {}
// SAFETY: `&SessionTask<T>` only reads atomic state (`is_finished`), matching `async_task::Task`.
unsafe impl<T: Sync> Sync for SessionTask<T> {}

impl<T> Unpin for SessionTask<T> {}
impl<T: panic::UnwindSafe> panic::UnwindSafe for SessionTask<T> {}
impl<T: panic::RefUnwindSafe> panic::RefUnwindSafe for SessionTask<T> {}

impl<T> SessionTask<T> {
    fn cancelled(cancelled: Cancelled) -> Self {
        Self {
            handle: Handle::Resolved(cancelled),
            _marker: PhantomData,
        }
    }

    pub(crate) fn is_finished(&self) -> bool {
        match self.handle {
            // SAFETY: `self` owns 1 `REF_ONE` keeping `raw` alive.
            Handle::Live(raw) => unsafe { raw.as_ref() }.state.load(Acquire) & FUTURE_GONE != 0,
            Handle::Resolved(Cancelled::AwaitPanics | Cancelled::AwaitPends) => true,
        }
    }

    /// Gives up the task's `REF_ONE`, if this handle still owns it.
    fn take_live(&mut self) -> Option<NonNull<TaskHeader>> {
        match mem::replace(&mut self.handle, Handle::Resolved(Cancelled::AwaitPanics)) {
            Handle::Live(raw) => Some(raw),
            resolved @ Handle::Resolved(Cancelled::AwaitPanics | Cancelled::AwaitPends) => {
                self.handle = resolved;
                None
            }
        }
    }

    pub(crate) fn detach(mut self) {
        if let Some(raw) = self.take_live() {
            // SAFETY: `self` transfers the unique `SessionTask` handle and its `REF_ONE`.
            unsafe { (raw.as_ref().vtable.detach_task)(raw) };
        }
    }

    /// Resolves to what the await does instead if the task was cancelled, on
    /// this and every later poll. Resumes the task's panic, if any.
    pub(crate) fn poll_output(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, Cancelled>> {
        let raw = match self.handle {
            Handle::Live(raw) => raw,
            Handle::Resolved(cancelled) => return Poll::Ready(Err(cancelled)),
        };
        let mut out = Poll::<Option<thread::Result<T>>>::Pending;
        // SAFETY: `self` holds `SessionTask`'s `REF_ONE` on `TaskCell<_, _, T>`, and `out` has matching `T`.
        unsafe { (raw.as_ref().vtable.poll_output)(raw, cx, (&raw mut out).cast::<()>()) };
        match out {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                let cancelled = match &result {
                    Some(Ok(_) | Err(_)) => Cancelled::AwaitPanics,
                    // The session settled this before it cancelled the task.
                    // SAFETY: `self` still holds `SessionTask`'s `REF_ONE`, keeping `raw` alive.
                    None => unsafe { raw.as_ref() }.inbox.cancelled(),
                };
                self.handle = Handle::Resolved(cancelled);
                // SAFETY: `poll_output` observed `FUTURE_GONE`, and replacing `Handle::Live` transfers `SessionTask`'s `REF_ONE`.
                unsafe { release_finished_ref(raw) };
                match result {
                    Some(Ok(output)) => Poll::Ready(Ok(output)),
                    Some(Err(payload)) => panic::resume_unwind(payload),
                    None => Poll::Ready(Err(cancelled)),
                }
            }
        }
    }
}

impl<T> Drop for SessionTask<T> {
    fn drop(&mut self) {
        if let Some(raw) = self.take_live() {
            // SAFETY: `self` transfers the unique `SessionTask` handle and its `REF_ONE`.
            unsafe { (raw.as_ref().vtable.cancel_task)(raw) };
        }
    }
}
