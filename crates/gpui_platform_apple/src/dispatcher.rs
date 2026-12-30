use core_foundation_sys::{
    base::{Boolean, CFRelease, CFRetain, kCFAllocatorDefault},
    runloop::{
        CFRunLoopActivity, CFRunLoopAddObserver, CFRunLoopAddSource, CFRunLoopGetMain,
        CFRunLoopObserverContext, CFRunLoopObserverCreate, CFRunLoopObserverInvalidate,
        CFRunLoopObserverRef, CFRunLoopRef, CFRunLoopSourceContext, CFRunLoopSourceCreate,
        CFRunLoopSourceInvalidate, CFRunLoopSourceRef, CFRunLoopSourceSignal, CFRunLoopWakeUp,
        kCFRunLoopCommonModes, kCFRunLoopEntry,
    },
};
use dispatch2::{DispatchQueue, DispatchQueueGlobalPriority, DispatchTime, GlobalQueueIdentifier};
use gpui::{
    ActivityGuard, BackgroundExecutor, Coalesced, ForegroundExecutor, ForegroundSession,
    PlatformDispatcher, Priority, RunnableVariant, ThreadPriority, WakeStatus,
};
use gpui_util::ResultExt;
use mach2::{
    kern_return::KERN_SUCCESS,
    mach_time::mach_timebase_info_data_t,
    thread_policy::{
        THREAD_EXTENDED_POLICY, THREAD_EXTENDED_POLICY_COUNT, THREAD_PRECEDENCE_POLICY,
        THREAD_PRECEDENCE_POLICY_COUNT, THREAD_TIME_CONSTRAINT_POLICY,
        THREAD_TIME_CONSTRAINT_POLICY_COUNT, thread_extended_policy_data_t,
        thread_precedence_policy_data_t, thread_time_constraint_policy_data_t,
    },
};

use objc2::{
    rc::{Retained, autoreleasepool},
    runtime::ProtocolObject,
};
use objc2_foundation::{NSActivityOptions, NSObjectProtocol, NSProcessInfo, NSString, NSThread};
use std::{
    cell::{Cell, OnceCell},
    ffi::c_void,
    ptr::NonNull,
    rc::{Rc, Weak},
    sync::Arc,
    time::{Duration, Instant},
};

/// Half of a 120 Hz ProMotion frame, leaving headroom for `CADisplayLink` frame
/// work and `CA::Transaction` commits while draining large task bursts in-process.
const FOREGROUND_SLICE_BUDGET: Duration = Duration::from_millis(4);

struct MainThreadSession {
    session: OnceCell<Weak<ForegroundSession<Coalesced>>>,
    slice_depth: Cell<usize>,
    slice_budget: Duration,
}

impl MainThreadSession {
    /// Retains a strong `Rc<MainThreadSession>` from the `info` pointer registered
    /// on a live main-thread `CFRunLoopSource` or `CFRunLoopObserver`.
    ///
    /// # Safety
    ///
    /// `info` must be the `Rc::as_ptr(&state)` pointer installed on the main thread
    /// by `AppleForegroundSession::with_budget` for a source or observer that
    /// has not yet been invalidated by `AppleForegroundSession::drop`.
    unsafe fn retain_from_info(info: *const c_void) -> Rc<Self> {
        let ptr = info.cast::<Self>();
        // SAFETY: Caller guarantees `ptr` points to `AppleForegroundSession`'s live
        // `Rc<MainThreadSession>` on the main thread. Cloning the `Rc` before polling
        // keeps `Self` valid even if a task drops `AppleForegroundSession` mid-slice.
        unsafe {
            Rc::increment_strong_count(ptr);
            Rc::from_raw(ptr)
        }
    }

    fn session(&self) -> Option<Rc<ForegroundSession<Coalesced>>> {
        self.session.get()?.upgrade()
    }
}

struct RunLoopWaker {
    run_loop: CFRunLoopRef,
    source: CFRunLoopSourceRef,
}

// SAFETY: CoreFoundation `CFRunLoop` and `CFRunLoopSource` synchronize internally
// and are safe to signal, wake, invalidate, retain, and release from any thread.
// Neither `CFRunLoopSourceSignal` nor `CFRelease` accesses `context.info`.
unsafe impl Send for RunLoopWaker {}
// SAFETY: See `Send` impl above.
unsafe impl Sync for RunLoopWaker {}

impl RunLoopWaker {
    /// Retains `run_loop` and adopts the `+1` create reference of `source`.
    fn new(run_loop: CFRunLoopRef, source: CFRunLoopSourceRef) -> Self {
        assert!(!run_loop.is_null(), "main CFRunLoop is null");
        assert!(!source.is_null(), "foreground CFRunLoopSource is null");
        // SAFETY: `run_loop` was verified non-null and is a valid `CFRunLoopRef`.
        let retained_run_loop: CFRunLoopRef =
            unsafe { CFRetain(run_loop.cast()) }.cast_mut().cast();
        assert!(!retained_run_loop.is_null(), "CFRetain returned null");
        Self {
            run_loop: retained_run_loop,
            source,
        }
    }

    fn wake(&self) {
        // SAFETY: Both handles remain retained for the lifetime of `self`. If the
        // source has already been invalidated during teardown, `CFRunLoopSourceSignal`
        // is a thread-safe no-op.
        unsafe {
            CFRunLoopSourceSignal(self.source);
            CFRunLoopWakeUp(self.run_loop);
        }
    }

    fn invalidate_source(&self) {
        // SAFETY: `self.source` is retained for the lifetime of `self`.
        unsafe {
            CFRunLoopSourceInvalidate(self.source);
        }
    }
}

impl Drop for RunLoopWaker {
    fn drop(&mut self) {
        // SAFETY: Balances `CFRunLoopSourceCreate` (+1) and `CFRetain(run_loop)` (+1).
        unsafe {
            CFRelease(self.source.cast());
            CFRelease(self.run_loop.cast());
        }
    }
}

/// Owns the main thread's foreground task session on macOS and iOS.
pub struct AppleForegroundSession {
    session: Rc<ForegroundSession<Coalesced>>,
    waker: Arc<RunLoopWaker>,
    entry_observer: CFRunLoopObserverRef,
    executor: ForegroundExecutor,
    // Kept alive until after `Drop::drop` invalidates `waker.source` and `entry_observer`.
    _state: Rc<MainThreadSession>,
}

impl AppleForegroundSession {
    pub fn new() -> Self {
        Self::with_budget(FOREGROUND_SLICE_BUDGET)
    }

    /// Creates a session that yields to the run loop after `slice_budget`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_slice_budget(slice_budget: Duration) -> Self {
        Self::with_budget(slice_budget)
    }

    fn with_budget(slice_budget: Duration) -> Self {
        assert!(
            NSThread::isMainThread_class(),
            "AppleForegroundSession must be created on the main thread"
        );
        let state = Rc::new(MainThreadSession {
            session: OnceCell::new(),
            slice_depth: Cell::new(0),
            slice_budget,
        });
        let info = Rc::as_ptr(&state).cast_mut().cast::<c_void>();
        let mut source_context = CFRunLoopSourceContext {
            version: 0,
            info,
            retain: None,
            release: None,
            copyDescription: None,
            equal: None,
            hash: None,
            schedule: None,
            cancel: None,
            perform: perform_foreground_turns,
        };
        let mut observer_context = CFRunLoopObserverContext {
            version: 0,
            info,
            retain: None,
            release: None,
            copyDescription: None,
        };
        // SAFETY: Creates a version-0 `CFRunLoopSource` and a repeating `kCFRunLoopEntry`
        // `CFRunLoopObserver` whose `info` points to `state`. Both callbacks only run on
        // the main run loop and are invalidated synchronously on the main thread in `Drop`
        // before `_state` drops.
        let (run_loop, waker, entry_observer) = unsafe {
            let run_loop = CFRunLoopGetMain();
            assert!(!run_loop.is_null(), "CFRunLoopGetMain returned null");
            let source = CFRunLoopSourceCreate(kCFAllocatorDefault, 0, &mut source_context);
            assert!(!source.is_null(), "CFRunLoopSourceCreate returned null");
            let waker = Arc::new(RunLoopWaker::new(run_loop, source));
            let observer = CFRunLoopObserverCreate(
                kCFAllocatorDefault,
                kCFRunLoopEntry,
                true as Boolean,
                0,
                observe_run_loop_entry,
                &mut observer_context,
            );
            assert!(!observer.is_null(), "CFRunLoopObserverCreate returned null");
            (run_loop, waker, observer)
        };

        let dispatcher = Arc::new(AppleDispatcher::new());
        let session = Rc::new(ForegroundSession::with_wake(dispatcher, {
            let waker = waker.clone();
            move || waker.wake()
        }));
        let initialized = state.session.set(Rc::downgrade(&session));
        debug_assert!(initialized.is_ok(), "MainThreadSession initialized once");

        // SAFETY: `state.session` is initialized before attaching either handle.
        // Registering in `kCFRunLoopCommonModes` covers default, modal, and tracking
        // modes, including common modes registered later by AppKit or UIKit.
        unsafe {
            CFRunLoopAddSource(run_loop, waker.source, kCFRunLoopCommonModes);
            CFRunLoopAddObserver(run_loop, entry_observer, kCFRunLoopCommonModes);
        }

        let executor = session.executor();
        Self {
            session,
            waker,
            entry_observer,
            executor,
            _state: state,
        }
    }

    pub fn executor(&self) -> &ForegroundExecutor {
        &self.executor
    }
}

impl Default for AppleForegroundSession {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for AppleForegroundSession {
    fn drop(&mut self) {
        debug_assert!(NSThread::isMainThread_class());
        self.waker.invalidate_source();
        // SAFETY: `self.entry_observer` was created with `+1` ownership in `with_budget`
        // and has not been released yet; invalidating on the main thread detaches it from
        // all `CFRunLoop` modes synchronously before `CFRelease` and before `self._state` drops.
        unsafe {
            CFRunLoopObserverInvalidate(self.entry_observer);
            CFRelease(self.entry_observer.cast());
        }
        self.session.close();
    }
}

#[doc(hidden)]
pub struct AppleDispatcher;

impl AppleDispatcher {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self
    }

    #[doc(hidden)]
    pub fn background_executor() -> BackgroundExecutor {
        #[expect(
            deprecated,
            reason = "constructs a standalone background executor without a main-thread session"
        )]
        BackgroundExecutor::new(Arc::new(Self::new()))
    }
}

impl PlatformDispatcher for AppleDispatcher {
    fn is_main_thread(&self) -> bool {
        NSThread::isMainThread_class()
    }

    fn dispatch(&self, runnable: RunnableVariant, priority: Priority) {
        let context = runnable.into_raw().as_ptr() as *mut c_void;

        let queue_priority = match priority {
            #[allow(deprecated)]
            Priority::RealtimeAudio => unreachable!("realtime work uses a dedicated thread"),
            Priority::High => DispatchQueueGlobalPriority::High,
            Priority::Medium => DispatchQueueGlobalPriority::Default,
            Priority::Low => DispatchQueueGlobalPriority::Low,
        };

        unsafe {
            DispatchQueue::global_queue(GlobalQueueIdentifier::Priority(queue_priority))
                .exec_async_f(context, trampoline);
        }
    }

    fn dispatch_after(&self, duration: Duration, runnable: RunnableVariant) {
        let context = runnable.into_raw().as_ptr() as *mut c_void;
        let queue = DispatchQueue::global_queue(GlobalQueueIdentifier::Priority(
            DispatchQueueGlobalPriority::High,
        ));
        let when = DispatchTime::NOW.time(duration.as_nanos() as i64);
        unsafe {
            DispatchQueue::exec_after_f(when, &queue, context, trampoline);
        }
    }

    fn spawn_dedicated_thread(
        &self,
        name: String,
        priority: ThreadPriority,
        body: Box<dyn FnOnce() + Send>,
    ) -> anyhow::Result<()> {
        std::thread::Builder::new().name(name).spawn(move || {
            match priority {
                ThreadPriority::Normal => {}
                ThreadPriority::High => {
                    set_audio_thread_priority().log_err();
                }
                ThreadPriority::UserInteractive => {
                    set_qos(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE)
                }
                ThreadPriority::Utility => set_qos(libc::qos_class_t::QOS_CLASS_UTILITY),
            }
            body();
        })?;
        Ok(())
    }
}

pub struct AppleActivity {
    activity: Retained<ProtocolObject<dyn NSObjectProtocol>>,
}

// The activity token returned by NSProcessInfo is thread-safe
unsafe impl Send for AppleActivity {}

impl AppleActivity {
    /// Begin user-initiated work while allowing the system to sleep when idle.
    pub fn prevent_app_nap(reason: &str) -> ActivityGuard {
        Self::begin(
            reason,
            NSActivityOptions::UserInitiatedAllowingIdleSystemSleep,
        )
    }

    pub fn begin(reason: &str, options: NSActivityOptions) -> ActivityGuard {
        let activity = Self {
            activity: NSProcessInfo::processInfo()
                .beginActivityWithOptions_reason(options, &NSString::from_str(reason)),
        };
        ActivityGuard::new(move || drop(activity))
    }
}

impl Drop for AppleActivity {
    fn drop(&mut self) {
        unsafe { NSProcessInfo::processInfo().endActivity(&self.activity) };
    }
}

fn set_qos(qos: libc::qos_class_t) {
    // SAFETY: This changes only the calling thread's QoS with a valid relative priority.
    unsafe { libc::pthread_set_qos_class_self_np(qos, 0) };
}

fn set_audio_thread_priority() -> anyhow::Result<()> {
    // https://chromium.googlesource.com/chromium/chromium/+/master/base/threading/platform_thread_mac.mm#93

    // SAFETY: always safe to call
    let thread_id = unsafe { libc::pthread_self() };

    // SAFETY: thread_id is a valid thread id
    let thread_id = unsafe { libc::pthread_mach_thread_np(thread_id) };

    // Fixed priority thread
    let mut policy = thread_extended_policy_data_t { timeshare: 0 };

    // SAFETY: thread_id is a valid thread id
    // SAFETY: thread_extended_policy_data_t is passed as THREAD_EXTENDED_POLICY
    let result = unsafe {
        mach2::thread_policy::thread_policy_set(
            thread_id,
            THREAD_EXTENDED_POLICY,
            &mut policy as *mut _ as *mut _,
            THREAD_EXTENDED_POLICY_COUNT,
        )
    };

    if result != KERN_SUCCESS {
        anyhow::bail!("failed to set thread extended policy");
    }

    // relatively high priority
    let mut precedence = thread_precedence_policy_data_t { importance: 63 };

    // SAFETY: thread_id is a valid thread id
    // SAFETY: thread_precedence_policy_data_t is passed as THREAD_PRECEDENCE_POLICY
    let result = unsafe {
        mach2::thread_policy::thread_policy_set(
            thread_id,
            THREAD_PRECEDENCE_POLICY,
            &mut precedence as *mut _ as *mut _,
            THREAD_PRECEDENCE_POLICY_COUNT,
        )
    };

    if result != KERN_SUCCESS {
        anyhow::bail!("failed to set thread precedence policy");
    }

    const GUARANTEED_AUDIO_DUTY_CYCLE: f32 = 0.75;
    const MAX_AUDIO_DUTY_CYCLE: f32 = 0.85;

    // ~128 frames @ 44.1KHz
    const TIME_QUANTUM: f32 = 2.9;

    const AUDIO_TIME_NEEDED: f32 = GUARANTEED_AUDIO_DUTY_CYCLE * TIME_QUANTUM;
    const MAX_TIME_ALLOWED: f32 = MAX_AUDIO_DUTY_CYCLE * TIME_QUANTUM;

    let mut timebase_info = mach_timebase_info_data_t { numer: 0, denom: 0 };
    // SAFETY: timebase_info is a valid pointer to a mach_timebase_info_data_t struct
    unsafe { mach2::mach_time::mach_timebase_info(&mut timebase_info) };

    let ms_to_abs_time = ((timebase_info.denom as f32) / (timebase_info.numer as f32)) * 1000000f32;

    let mut time_constraints = thread_time_constraint_policy_data_t {
        period: (TIME_QUANTUM * ms_to_abs_time) as u32,
        computation: (AUDIO_TIME_NEEDED * ms_to_abs_time) as u32,
        constraint: (MAX_TIME_ALLOWED * ms_to_abs_time) as u32,
        preemptible: 0,
    };

    // SAFETY: thread_id is a valid thread id
    // SAFETY: thread_precedence_pthread_time_constraint_policy_data_t is passed as THREAD_TIME_CONSTRAINT_POLICY
    let result = unsafe {
        mach2::thread_policy::thread_policy_set(
            thread_id,
            THREAD_TIME_CONSTRAINT_POLICY,
            &mut time_constraints as *mut _ as *mut _,
            THREAD_TIME_CONSTRAINT_POLICY_COUNT,
        )
    };

    if result != KERN_SUCCESS {
        anyhow::bail!("failed to set thread time constraint policy");
    }

    Ok(())
}

fn run_turn(session: &ForegroundSession<Coalesced>) -> bool {
    // Drain each turn's temporary Objective-C objects before the next turn in a
    // coalesced burst runs, matching per-task GCD main-queue dispatch.
    autoreleasepool(|_| session.turn())
}

fn run_next_turn(session: &ForegroundSession<Coalesced>) -> bool {
    if run_turn(session) {
        return true;
    }
    match session.rearm_wake() {
        WakeStatus::Rearmed => false,
        WakeStatus::MoreWork => run_turn(session),
    }
}

extern "C" fn perform_foreground_turns(info: *const c_void) {
    debug_assert!(NSThread::isMainThread_class());
    // SAFETY: `CFRunLoop` only invokes `perform` while this source is valid, and
    // `AppleForegroundSession::drop` invalidates the source on the main thread
    // before dropping `_state`.
    let entry = unsafe { MainThreadSession::retain_from_info(info) };
    let Some(session) = entry.session() else {
        return;
    };

    entry.slice_depth.set(entry.slice_depth.get() + 1);
    let _slice_guard = gpui_util::defer({
        let entry = entry.clone();
        move || {
            entry.slice_depth.set(entry.slice_depth.get() - 1);
        }
    });

    let start = Instant::now();
    loop {
        if !run_next_turn(&session) {
            return;
        }
        if start.elapsed() >= entry.slice_budget {
            log::debug!("foreground task slice budget reached");
            session.rearm_or_wake();
            return;
        }
    }
}

/// When a foreground task synchronously enters a nested `CFRunLoop` (such as a
/// modal dialog, popup menu, or drag session), `perform_foreground_turns` is
/// still on the stack with `WakePending` set and its source already unsignaled.
/// Re-arming or re-signaling on nested run-loop entry lets queued and newly
/// woken foreground tasks keep running inside the nested loop.
extern "C" fn observe_run_loop_entry(
    _observer: CFRunLoopObserverRef,
    _activity: CFRunLoopActivity,
    info: *mut c_void,
) {
    debug_assert!(NSThread::isMainThread_class());
    // SAFETY: `CFRunLoop` only invokes this observer while valid, and
    // `AppleForegroundSession::drop` invalidates it on the main thread before
    // dropping `_state`.
    let entry = unsafe { MainThreadSession::retain_from_info(info.cast_const()) };
    if entry.slice_depth.get() > 0
        && let Some(session) = entry.session()
    {
        session.rearm_or_wake();
    }
}

extern "C" fn trampoline(context: *mut c_void) {
    // SAFETY: `context` came from `RunnableVariant::into_raw` in `dispatch` or `dispatch_after`.
    let runnable = unsafe { RunnableVariant::from_raw(NonNull::new_unchecked(context as *mut ())) };

    let location = runnable.metadata().location();
    let spawned = runnable.metadata().spawned();
    gpui::profiler::update_running_task(spawned, location);
    runnable.run();
    gpui::profiler::save_task_timing();
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    #[test]
    fn dedicated_thread_sets_user_interactive_qos() {
        let background = AppleDispatcher::background_executor();
        let task =
            background.spawn_dedicated_with_priority(ThreadPriority::UserInteractive, |_| async {
                let mut qos = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
                let mut relative = 0;
                // SAFETY: Queries the current thread's own QoS class into valid locals.
                let status = unsafe {
                    libc::pthread_get_qos_class_np(libc::pthread_self(), &mut qos, &mut relative)
                };
                assert_eq!(status, 0);
                qos
            });
        let qos = futures::executor::block_on(task);
        assert!(matches!(qos, libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE));
    }
}
