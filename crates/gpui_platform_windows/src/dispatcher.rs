use std::{
    ffi::c_void,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread::{ThreadId, current},
    time::{Duration, Instant},
};

use anyhow::Context;
use gpui_util::ResultExt;
use windows::Win32::{
    Foundation::{FILETIME, HWND, LPARAM, WPARAM},
    Media::{timeBeginPeriod, timeEndPeriod},
    System::Threading::{
        CloseThreadpoolTimer, CreateThreadpoolTimer, GetCurrentThread, PTP_CALLBACK_INSTANCE,
        PTP_TIMER, SetThreadPriority, SetThreadpoolTimer, THREAD_PRIORITY_TIME_CRITICAL,
        TP_CALLBACK_ENVIRON_V3, TP_CALLBACK_PRIORITY, TP_CALLBACK_PRIORITY_HIGH,
        TP_CALLBACK_PRIORITY_LOW, TP_CALLBACK_PRIORITY_NORMAL, TrySubmitThreadpoolCallback,
    },
    UI::WindowsAndMessaging::PostMessageW,
};

use crate::messages::WM_GPUI_TASK_DISPATCHED_ON_MAIN_THREAD;
use crate::wrapper::SafeHwnd;
use gpui::{
    Coalesced, ForegroundExecutor, ForegroundSession, PlatformDispatcher, Priority,
    RunnableVariant, ThreadPriority, WakeStatus, scheduler::ParkGuard,
};

/// UI-thread consumer of the dispatcher's foreground tasks.
pub(crate) struct ForegroundQueue {
    session: ForegroundSession<Coalesced>,
    executor: ForegroundExecutor,
    dispatcher: Arc<WindowsDispatcher>,
}

impl ForegroundQueue {
    pub(crate) fn new(hwnd: HWND, validation_number: usize) -> Self {
        let dispatcher = Arc::new(WindowsDispatcher {
            main_thread_id: current().id(),
            platform_window_handle: hwnd.into(),
            validation_number,
            wake_lost: AtomicBool::new(false),
        });
        let session = ForegroundSession::with_wake(dispatcher.clone(), {
            let dispatcher = dispatcher.clone();
            move || dispatcher.wake()
        });
        let executor = session.executor();
        Self {
            session,
            executor,
            dispatcher,
        }
    }

    /// Handles a wake that couldn't be posted, if there is one. The session
    /// stays pending after its wake, so nothing else would give it a turn.
    pub(crate) fn recover_lost_wake(&self, budget: Duration, pump_events: impl FnOnce()) {
        if self.dispatcher.wake_lost.swap(false, SeqCst) {
            self.handle_wake(budget, pump_events);
        }
    }

    /// Cancels every foreground task and drops its future.
    pub(crate) fn close(&self) {
        self.session.close();
    }

    pub(crate) fn executor(&self) -> &ForegroundExecutor {
        &self.executor
    }

    /// Handle one posted wake. Pump native events before reposting so another
    /// wake cannot take priority over the paint and input messages we yielded to.
    pub(crate) fn handle_wake(&self, budget: Duration, pump_events: impl FnOnce()) {
        self.handle_wake_with_idle_hook(budget, pump_events, || {});
    }

    pub(crate) fn handle_wake_with_idle_hook(
        &self,
        budget: Duration,
        pump_events: impl FnOnce(),
        after_empty_pop: impl FnOnce(),
    ) {
        let start = Instant::now();
        let mut after_empty_pop = Some(after_empty_pop);
        while start.elapsed() < budget {
            if !self.run_next_turn(&mut after_empty_pop) {
                return;
            }
        }

        log::debug!("foreground task timeout reached");
        pump_events();
        self.session.rearm_or_wake();
    }

    fn run_next_turn(&self, after_empty_pop: &mut Option<impl FnOnce()>) -> bool {
        if self.session.turn() {
            return true;
        }

        if let Some(enqueue) = after_empty_pop.take() {
            enqueue();
        }

        match self.session.rearm_wake() {
            WakeStatus::Rearmed => false,
            WakeStatus::MoreWork => self.session.turn(),
        }
    }

    /// The size/move timer does not consume the posted wake or own its flag.
    pub(crate) fn drain_during_resize(&self) {
        while self.session.turn() {}
    }
}

struct WindowsDispatcher {
    main_thread_id: ThreadId,
    platform_window_handle: SafeHwnd,
    validation_number: usize,
    /// Set when a wake couldn't be posted, for the UI thread to find before
    /// it next waits for a message.
    wake_lost: AtomicBool,
}

impl WindowsDispatcher {
    fn wake(&self) {
        if self.post_wake().is_ok() {
            return;
        }
        // The UI thread's message queue is most likely full. Post again after
        // setting the flag: if the queue is still full then, the UI thread has
        // messages left to take and sees the flag before it waits.
        self.wake_lost.store(true, SeqCst);
        self.post_wake().log_err();
    }

    fn post_wake(&self) -> windows::core::Result<()> {
        // SAFETY: The wake carries only scalar values, with no borrowed payload.
        unsafe {
            PostMessageW(
                Some(self.platform_window_handle.as_raw()),
                WM_GPUI_TASK_DISPATCHED_ON_MAIN_THREAD,
                WPARAM(self.validation_number),
                LPARAM(0),
            )
        }
    }

    fn dispatch_on_threadpool(&self, priority: TP_CALLBACK_PRIORITY, runnable: RunnableVariant) {
        let environ = TP_CALLBACK_ENVIRON_V3 {
            Version: 3,
            CallbackPriority: priority,
            Size: size_of::<TP_CALLBACK_ENVIRON_V3>() as u32,
            ..Default::default()
        };

        // If the thread pool never runs our callback, the matching `from_raw` is never called, which leaks the runnable.
        // Dropping the scheduled runnable would cancel its task and make the next poll of any awaiter panic. Since we expect
        // the scenario to usually happen during shutdown, this leak is acceptable.
        let context = runnable.into_raw().as_ptr() as *mut c_void;

        unsafe {
            TrySubmitThreadpoolCallback(Some(run_work_callback), Some(context), Some(&environ))
                .log_err();
        }
    }

    fn dispatch_on_threadpool_after(&self, runnable: RunnableVariant, duration: Duration) {
        let context = runnable.into_raw().as_ptr() as *mut c_void;

        unsafe {
            if let Ok(timer) = CreateThreadpoolTimer(Some(run_timer_callback), Some(context), None)
            {
                // Negative FILETIME expresses a relative delay in 100ns ticks
                let ticks = (duration.as_nanos() / 100).min(i64::MAX as u128) as i64;
                let due = (-ticks) as u64;
                let due_time = FILETIME {
                    dwLowDateTime: due as u32,
                    dwHighDateTime: (due >> 32) as u32,
                };
                SetThreadpoolTimer(timer, Some(&due_time), 0, None);
            }
        }
    }

    #[inline(always)]
    fn execute_runnable(runnable: RunnableVariant) {
        let location = runnable.metadata().location();
        let spawned = runnable.metadata().spawned();
        gpui::profiler::update_running_task(spawned, location);
        runnable.run();
        gpui::profiler::save_task_timing();
    }
}

impl PlatformDispatcher for WindowsDispatcher {
    fn is_main_thread(&self) -> bool {
        current().id() == self.main_thread_id
    }

    fn dispatch(&self, runnable: RunnableVariant, priority: Priority) {
        let priority = match priority {
            #[allow(deprecated)]
            Priority::RealtimeAudio => unreachable!("realtime work uses a dedicated thread"),
            Priority::High => TP_CALLBACK_PRIORITY_HIGH,
            Priority::Medium => TP_CALLBACK_PRIORITY_NORMAL,
            Priority::Low => TP_CALLBACK_PRIORITY_LOW,
        };
        self.dispatch_on_threadpool(priority, runnable);
    }

    fn dispatch_after(&self, duration: Duration, runnable: RunnableVariant) {
        self.dispatch_on_threadpool_after(runnable, duration);
    }

    fn spawn_dedicated_thread(
        &self,
        name: String,
        priority: ThreadPriority,
        body: Box<dyn FnOnce() + Send>,
    ) -> anyhow::Result<()> {
        std::thread::Builder::new().name(name).spawn(move || {
            match priority {
                ThreadPriority::Normal
                | ThreadPriority::UserInteractive
                | ThreadPriority::Utility => {}
                ThreadPriority::High => {
                    // SAFETY: The pseudo-handle refers to the calling thread.
                    unsafe { SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_TIME_CRITICAL) }
                        .context("thread priority")
                        .log_err();
                }
            }
            body();
        })?;
        Ok(())
    }

    fn increase_timer_resolution(&self) -> Option<ParkGuard> {
        struct WindowsTimerResolution;

        impl Drop for WindowsTimerResolution {
            fn drop(&mut self) {
                // SAFETY: Paired with the `timeBeginPeriod(1)` call that created `Self`.
                unsafe {
                    timeEndPeriod(1);
                }
            }
        }

        // SAFETY: `timeBeginPeriod(1)` is paired with `timeEndPeriod(1)` in
        // `WindowsTimerResolution::drop`.
        unsafe {
            timeBeginPeriod(1);
        }
        Some(ParkGuard::new(WindowsTimerResolution))
    }
}

unsafe extern "system" fn run_work_callback(
    _instance: PTP_CALLBACK_INSTANCE,
    context: *mut c_void,
) {
    let runnable = unsafe { RunnableVariant::from_raw(NonNull::new_unchecked(context as *mut ())) };
    WindowsDispatcher::execute_runnable(runnable);
}

unsafe extern "system" fn run_timer_callback(
    _instance: PTP_CALLBACK_INSTANCE,
    context: *mut c_void,
    timer: PTP_TIMER,
) {
    let runnable = unsafe { RunnableVariant::from_raw(NonNull::new_unchecked(context as *mut ())) };
    WindowsDispatcher::execute_runnable(runnable);
    unsafe { CloseThreadpoolTimer(timer) };
}
