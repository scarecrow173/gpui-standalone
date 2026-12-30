use crate::events::EventListenerHandle;
use crate::idle_timeout::idle_request_timeout_millis;
use futures::task::AtomicWaker;
use gpui::{
    ForegroundExecutor, ForegroundSession, LocalDispatch, NextIdleTurn, PlatformDispatcher,
    Priority, PriorityQueueReceiver, PriorityQueueSender, RunnableVariant, ThreadPriority,
    TurnKind,
};
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::rc::{Rc, Weak as RcWeak};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak as ArcWeak};
use std::task::Poll;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use web_time::Instant;

#[cfg(feature = "multithreaded")]
const MIN_BACKGROUND_THREADS: usize = 2;

fn shared_memory_supported() -> bool {
    let global = js_sys::global();
    let has_shared_array_buffer =
        js_sys::Reflect::has(&global, &JsValue::from_str("SharedArrayBuffer")).unwrap_or(false);
    let has_atomics = js_sys::Reflect::has(&global, &JsValue::from_str("Atomics")).unwrap_or(false);
    let memory = js_sys::WebAssembly::Memory::from(wasm_bindgen::memory());
    let buffer = memory.buffer();
    let is_shared_buffer = buffer.is_instance_of::<js_sys::SharedArrayBuffer>();
    has_shared_array_buffer && has_atomics && is_shared_buffer
}

fn wait_async_supported() -> bool {
    let global = js_sys::global();
    let Ok(atomics) = js_sys::Reflect::get(&global, &JsValue::from_str("Atomics")) else {
        return false;
    };
    let Ok(wait_async) = js_sys::Reflect::get(&atomics, &JsValue::from_str("waitAsync")) else {
        return false;
    };

    wait_async.is_function()
}

enum MainThreadItem {
    Runnable(RunnableVariant),
    Delayed {
        runnable: RunnableVariant,
        millis: i32,
    },
    ForegroundTurn {
        slot: Arc<WebSessionSlot>,
        dispatch: LocalDispatch,
    },
}

struct ActiveIdleRequest {
    handle: u32,
    target: NextIdleTurn,
}

struct WebSlotState {
    session: RcWeak<ForegroundSession>,
    idle_request: Option<ActiveIdleRequest>,
    idle_closure: Option<Closure<dyn Fn(web_sys::IdleDeadline)>>,
    in_idle_callback: bool,
    safari_idle_scheduled: bool,
}

struct WebSessionSlot {
    main_thread_id: std::thread::ThreadId,
    state: UnsafeCell<WebSlotState>,
}

// SAFETY: `state` is initialized, read, and cleared exclusively on
// `main_thread_id` (the browser window thread). Worker threads only clone and
// drop `Arc<WebSessionSlot>` without accessing `state`, and `!Send`
// `WebForegroundSession` holds `Arc<WebSessionSlot>` and resets `state.session`
// to `RcWeak::new()` (whose `Drop` touches no `Rc` allocation) and drops
// `idle_closure` on `main_thread_id` before any worker thread can drop the
// final `Arc<WebSessionSlot>`.
unsafe impl Send for WebSessionSlot {}
// SAFETY: See `Send` impl above.
unsafe impl Sync for WebSessionSlot {}

impl WebSessionSlot {
    fn run_normal_turn(self: &Arc<Self>, window: &web_sys::Window) {
        debug_assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`; the borrow of `self.state`
        // ends before `turn_kind` polls user code.
        let (session, had_idle_request) = unsafe {
            let state = &*self.state.get();
            (state.session.upgrade(), state.idle_request.is_some())
        };
        if let Some(session) = session {
            session.turn_kind(TurnKind::Normal);
            if had_idle_request {
                self.sync_idle_callback(window);
            }
        }
    }

    fn run_safari_idle_turn(self: &Arc<Self>, window: &web_sys::Window) {
        debug_assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`; borrow ends immediately.
        let session = unsafe {
            let state = &mut *self.state.get();
            state.safari_idle_scheduled = false;
            state.session.upgrade()
        };
        if let Some(session) = session {
            session.turn_kind(TurnKind::Idle);
            self.sync_idle_callback(window);
        }
    }

    fn run_idle_slice(self: &Arc<Self>, deadline: web_sys::IdleDeadline) {
        debug_assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`; borrow ends immediately.
        let session = unsafe {
            let state = &mut *self.state.get();
            state.idle_request = None;
            state.in_idle_callback = true;
            state.session.upgrade()
        };
        let slot_for_rearm = self.clone();
        let _finish_callback = gpui_util::defer(move || {
            // SAFETY: Only runs on `slot_for_rearm.main_thread_id`.
            let (is_open, deferred_closure) = unsafe {
                let state = &mut *slot_for_rearm.state.get();
                state.in_idle_callback = false;
                if state.session.strong_count() > 0 {
                    (true, None)
                } else {
                    (false, state.idle_closure.take())
                }
            };
            drop(deferred_closure);
            if is_open && let Some(window) = web_sys::window() {
                slot_for_rearm.sync_idle_callback(&window);
            }
        });

        let Some(session) = session else {
            return;
        };

        let max_turns = session.pending_idle_turns();
        if max_turns == 0 {
            return;
        }

        let previous = IDLE_DEADLINE.with(|current| current.replace(Some(deadline.clone())));
        let _restore_deadline = gpui_util::defer(move || {
            IDLE_DEADLINE.with(|current| *current.borrow_mut() = previous);
        });

        for turn_index in 0..max_turns {
            if turn_index > 0 && deadline.time_remaining() <= 0.0 {
                let now = Instant::now();
                let has_expired_deadline = match session.next_idle_turn() {
                    NextIdleTurn::Deadline(next_deadline) => next_deadline <= now,
                    NextIdleTurn::Empty | NextIdleTurn::Untimed => false,
                };
                if !has_expired_deadline {
                    break;
                }
            }
            if !session.turn_kind(TurnKind::Idle) {
                break;
            }
        }
    }

    /// Keeps at most one `requestIdleCallback` armed on `window`, configured for
    /// the session's earliest pending idle deadline. When the browser gives up
    /// waiting for idle time, that deadline has passed, and `TurnKind::Idle`
    /// takes the work it belongs to first.
    fn sync_idle_callback(self: &Arc<Self>, window: &web_sys::Window) {
        debug_assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`; borrow ends immediately.
        let session = unsafe {
            let state = &*self.state.get();
            if state.in_idle_callback {
                return;
            }
            state.session.upgrade()
        };
        let Some(session) = session else {
            return;
        };

        if !idle_callback_supported(window) {
            if session.pending_idle_turns() == 0 {
                return;
            }
            // SAFETY: Only called on `self.main_thread_id`; borrow ends immediately.
            let already_scheduled = unsafe {
                let state = &mut *self.state.get();
                std::mem::replace(&mut state.safari_idle_scheduled, true)
            };
            if !already_scheduled {
                let slot = self.clone();
                let callback_window = window.clone();
                let callback = Closure::once_into_js(move || {
                    slot.run_safari_idle_turn(&callback_window);
                });
                window
                    .set_timeout_with_callback_and_timeout_and_arguments_0(
                        callback.unchecked_ref(),
                        0,
                    )
                    .ok();
            }
            return;
        }

        let required = session.next_idle_turn();
        // SAFETY: Only called on `self.main_thread_id`; borrow ends before browser FFI.
        let (cancel_handle, callback_fn) = unsafe {
            let state = &mut *self.state.get();
            match (&state.idle_request, required) {
                (None, NextIdleTurn::Empty) => return,
                (Some(active), NextIdleTurn::Empty) => {
                    let handle = active.handle;
                    state.idle_request = None;
                    (Some(handle), None)
                }
                (Some(active), target) if active.target == target => return,
                (_, NextIdleTurn::Untimed | NextIdleTurn::Deadline(_)) => {
                    let previous = state.idle_request.take().map(|active| active.handle);
                    let weak_slot: ArcWeak<Self> = Arc::downgrade(self);
                    let closure = state.idle_closure.get_or_insert_with(move || {
                        Closure::new(move |deadline: web_sys::IdleDeadline| {
                            if let Some(slot) = weak_slot.upgrade() {
                                slot.run_idle_slice(deadline);
                            }
                        })
                    });
                    let function: js_sys::Function =
                        closure.as_ref().unchecked_ref::<js_sys::Function>().clone();
                    (previous, Some(function))
                }
            }
        };

        if let Some(handle) = cancel_handle {
            window.cancel_idle_callback(handle);
        }

        let Some(callback_fn) = callback_fn else {
            return;
        };

        let result = match required {
            NextIdleTurn::Empty => return,
            NextIdleTurn::Deadline(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let options = web_sys::IdleRequestOptions::new();
                options.set_timeout(idle_request_timeout_millis(remaining));
                window.request_idle_callback_with_options(&callback_fn, &options)
            }
            NextIdleTurn::Untimed => window.request_idle_callback(&callback_fn),
        };

        match result {
            Ok(handle) => {
                // SAFETY: Only called on `self.main_thread_id`.
                let closed = unsafe {
                    let state = &mut *self.state.get();
                    if state.session.strong_count() > 0 {
                        state.idle_request = Some(ActiveIdleRequest {
                            handle,
                            target: required,
                        });
                        false
                    } else {
                        true
                    }
                };
                if closed {
                    window.cancel_idle_callback(handle);
                }
            }
            Err(error) => {
                log::error!("requestIdleCallback failed: {error:?}");
            }
        }
    }
}

/// Owns the browser window thread's foreground task session.
pub struct WebForegroundSession {
    session: Rc<ForegroundSession>,
    slot: Arc<WebSessionSlot>,
    executor: ForegroundExecutor,
}

impl WebForegroundSession {
    pub fn executor(&self) -> &ForegroundExecutor {
        &self.executor
    }
}

impl Drop for WebForegroundSession {
    fn drop(&mut self) {
        assert_eq!(std::thread::current().id(), self.slot.main_thread_id);
        // SAFETY: `WebForegroundSession` is `!Send` (owns `Rc<ForegroundSession>`)
        // and bound to `main_thread_id`; resetting `state.session` to `RcWeak::new()`
        // releases the non-atomic weak count on `main_thread_id` before `self.slot` drops.
        let (idle_request, drop_closure) = unsafe {
            let state = &mut *self.slot.state.get();
            state.session = RcWeak::new();
            let idle_request = state.idle_request.take();
            let drop_closure = if state.in_idle_callback {
                None
            } else {
                state.idle_closure.take()
            };
            (idle_request, drop_closure)
        };
        if let Some(active) = idle_request
            && let Some(window) = web_sys::window()
        {
            window.cancel_idle_callback(active.handle);
        }
        drop(drop_closure);
        self.session.close();
    }
}

thread_local! {
    // Dispatchers can be dropped on workers, but DOM handles belong to the window thread.
    static LIFECYCLE_LISTENERS: RefCell<HashMap<*const MainThreadMailbox, [EventListenerHandle; 2]>> =
        RefCell::new(HashMap::new());
}

struct MainThreadMailbox {
    sender: PriorityQueueSender<MainThreadItem>,
    receiver: std::sync::Mutex<PriorityQueueReceiver<MainThreadItem>>,
    waker: AtomicWaker,
    suspended: AtomicBool,
    waker_running: AtomicBool,
}

impl MainThreadMailbox {
    fn new() -> Self {
        let (sender, receiver) = PriorityQueueReceiver::new();
        Self {
            sender,
            receiver: std::sync::Mutex::new(receiver),
            waker: AtomicWaker::new(),
            suspended: AtomicBool::new(false),
            waker_running: AtomicBool::new(false),
        }
    }

    fn post(&self, priority: Priority, item: MainThreadItem) {
        if self.sender.spin_send(priority, item).is_err() {
            log::error!("MainThreadMailbox::send failed: receiver disconnected");
        }

        self.waker.wake();
    }

    fn drain(&self, window: &web_sys::Window) {
        // Only the main thread accesses this receiver; never park if that changes.
        let mut receiver = self
            .receiver
            .try_lock()
            .expect("main-thread mailbox receiver must not be locked");
        loop {
            // We need these `spin` variants because we can't acquire a lock on the main thread.
            // TODO-WASM: Should we do something different?
            match receiver.spin_try_pop() {
                Ok(Some(item)) => execute_on_main_thread(window, item),
                Ok(None) => break,
                Err(_) => break,
            }
        }
    }

    fn listen(self: &Arc<Self>, window: &web_sys::Window) {
        let mailbox = Arc::downgrade(self);
        let on_hide = EventListenerHandle::add(window, "pagehide", move |_| {
            if let Some(mailbox) = mailbox.upgrade() {
                mailbox.suspended.store(true, Ordering::Relaxed);
                mailbox.waker.wake();
            }
        });

        let mailbox = Arc::downgrade(self);
        let target = window.clone();
        let on_show = EventListenerHandle::add(window, "pageshow", move |_| {
            let Some(mailbox) = mailbox.upgrade() else {
                // A worker dropped the last dispatcher while the page was suspended.
                Self::remove_listeners(mailbox.as_ptr());
                return;
            };
            mailbox.suspended.store(false, Ordering::Relaxed);
            mailbox.start_waker_loop(target.clone());
        });
        LIFECYCLE_LISTENERS.with_borrow_mut(|listeners| {
            listeners.insert(Arc::as_ptr(self), [on_hide, on_show]);
        });

        self.start_waker_loop(window.clone());
    }

    fn remove_listeners(mailbox: *const Self) {
        LIFECYCLE_LISTENERS.with_borrow_mut(|listeners| listeners.remove(&mailbox));
    }

    fn start_waker_loop(self: &Arc<Self>, window: web_sys::Window) {
        if self.waker_running.swap(true, Ordering::Relaxed) {
            return;
        }
        let mailbox = Arc::downgrade(self);
        // The threaded executor parks on waitAsync. Wake that wait directly:
        // navigation can discard the document before a second promise resolves.
        wasm_bindgen_futures::spawn_local(poll_fn(move |cx| {
            let Some(mailbox) = mailbox.upgrade() else {
                Self::remove_listeners(mailbox.as_ptr());
                return Poll::Ready(());
            };
            if mailbox.suspended.load(Ordering::Relaxed) {
                mailbox.waker_running.store(false, Ordering::Relaxed);
                return Poll::Ready(());
            }
            // A post before registration is picked up by the drain; a later post wakes us.
            mailbox.waker.register(cx.waker());
            mailbox.drain(&window);
            Poll::Pending
        }));
    }
}

impl Drop for MainThreadMailbox {
    fn drop(&mut self) {
        self.waker.wake();
        Self::remove_listeners(self);
    }
}

pub struct WebDispatcher {
    main_thread_id: std::thread::ThreadId,
    background_sender: PriorityQueueSender<RunnableVariant>,
    main_thread_mailbox: Arc<MainThreadMailbox>,
    supports_threads: bool,
    #[cfg(feature = "multithreaded")]
    _background_threads: Vec<wasm_thread::JoinHandle<()>>,
}

impl WebDispatcher {
    pub fn new(browser_window: web_sys::Window, allow_threads: bool) -> Self {
        #[cfg(feature = "multithreaded")]
        let (background_sender, background_receiver) = PriorityQueueReceiver::new();
        #[cfg(not(feature = "multithreaded"))]
        let (background_sender, _) = PriorityQueueReceiver::new();

        let main_thread_mailbox = Arc::new(MainThreadMailbox::new());

        let supports_threads = cfg!(feature = "multithreaded")
            && allow_threads
            && shared_memory_supported()
            && wait_async_supported();

        if supports_threads {
            main_thread_mailbox.listen(&browser_window);
        } else if cfg!(feature = "multithreaded") && allow_threads {
            log::warn!(
                "Required WebAssembly threading APIs are unavailable; falling back to single-threaded dispatcher"
            );
        }

        #[cfg(feature = "multithreaded")]
        let background_threads = if supports_threads {
            let thread_count = browser_window
                .navigator()
                .hardware_concurrency()
                .max(MIN_BACKGROUND_THREADS as f64) as usize;

            // TODO-Wasm: Is it bad to have web workers blocking for a long time like this?
            (0..thread_count)
                .map(|i| {
                    let mut receiver = background_receiver.clone();
                    wasm_thread::Builder::new()
                        .name(format!("background-worker-{i}"))
                        .spawn(move || {
                            loop {
                                let runnable: RunnableVariant = match receiver.pop() {
                                    Ok(runnable) => runnable,
                                    Err(_) => {
                                        log::info!(
                                            "background-worker-{i}: channel disconnected, exiting"
                                        );
                                        break;
                                    }
                                };

                                runnable.run();
                            }
                        })
                        .expect("failed to spawn background worker thread")
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        Self {
            main_thread_id: std::thread::current().id(),
            background_sender,
            main_thread_mailbox,
            supports_threads,
            #[cfg(feature = "multithreaded")]
            _background_threads: background_threads,
        }
    }

    fn on_main_thread(&self) -> bool {
        std::thread::current().id() == self.main_thread_id
    }

    /// Creates a [`WebForegroundSession`] bound to the browser window thread.
    pub fn foreground_session(self: &Arc<Self>) -> WebForegroundSession {
        assert!(
            self.on_main_thread(),
            "WebForegroundSession must be created on the browser window thread"
        );
        let slot = Arc::new(WebSessionSlot {
            main_thread_id: self.main_thread_id,
            state: UnsafeCell::new(WebSlotState {
                session: RcWeak::new(),
                idle_request: None,
                idle_closure: None,
                in_idle_callback: false,
                safari_idle_scheduled: false,
            }),
        });
        let main_thread_id = self.main_thread_id;
        let mailbox = self.main_thread_mailbox.clone();
        let session = Rc::new(ForegroundSession::new(self.clone(), {
            let slot = Arc::downgrade(&slot);
            move |dispatch| {
                let Some(slot) = slot.upgrade() else {
                    return;
                };
                if std::thread::current().id() == main_thread_id {
                    schedule_foreground_turn(&browser_window(), slot, dispatch);
                } else {
                    let priority = match dispatch {
                        LocalDispatch::Normal => Priority::Medium,
                        LocalDispatch::WhenIdle { timeout: _ } => Priority::Low,
                    };
                    mailbox.post(priority, MainThreadItem::ForegroundTurn { slot, dispatch });
                }
            }
        }));
        // SAFETY: We just verified `self.on_main_thread()`, and `slot` has not
        // been read yet while we are executing on the main thread.
        unsafe {
            (*slot.state.get()).session = Rc::downgrade(&session);
        }
        let executor = session.executor();
        WebForegroundSession {
            session,
            slot,
            executor,
        }
    }
}

impl PlatformDispatcher for WebDispatcher {
    fn is_main_thread(&self) -> bool {
        self.on_main_thread()
    }

    fn dispatch(&self, runnable: RunnableVariant, priority: Priority) {
        if !self.supports_threads {
            if self.on_main_thread() {
                schedule_runnable(&browser_window(), runnable);
            } else {
                self.main_thread_mailbox
                    .post(priority, MainThreadItem::Runnable(runnable));
            }
            return;
        }

        let result = if self.on_main_thread() {
            self.background_sender.spin_send(priority, runnable)
        } else {
            self.background_sender.send(priority, runnable)
        };

        if let Err(error) = result {
            log::error!("dispatch: failed to send to background queue: {error:?}");
        }
    }

    fn dispatch_after(&self, duration: Duration, runnable: RunnableVariant) {
        let millis = duration.as_millis().min(i32::MAX as u128) as i32;
        if self.on_main_thread() {
            let callback = Closure::once_into_js(move || {
                runnable.run();
            });
            browser_window()
                .set_timeout_with_callback_and_timeout_and_arguments_0(
                    callback.unchecked_ref(),
                    millis,
                )
                .ok();
        } else {
            self.main_thread_mailbox
                .post(Priority::High, MainThreadItem::Delayed { runnable, millis });
        }
    }

    fn spawn_dedicated_thread(
        &self,
        name: String,
        _priority: ThreadPriority,
        body: Box<dyn FnOnce() + Send>,
    ) -> anyhow::Result<()> {
        cfg_select! {
            feature = "multithreaded" => {
                anyhow::ensure!(self.supports_threads, "dedicated threads require WebAssembly threading support");
                wasm_thread::Builder::new().name(name).spawn(body)?;
                Ok(())
            }
            _ => {
                let _ = (name, body);
                anyhow::bail!("dedicated threads require the `multithreaded` feature")
            }
        }
    }

    fn idle_time_remaining(&self) -> Option<Duration> {
        if !self.on_main_thread() {
            return None;
        }
        IDLE_DEADLINE.with(|deadline| {
            deadline
                .borrow()
                .as_ref()
                .map(|deadline| Duration::from_secs_f64(deadline.time_remaining() / 1000.0))
        })
    }

    fn now(&self) -> Instant {
        Instant::now()
    }
}

fn browser_window() -> web_sys::Window {
    web_sys::window().expect("must be running in a browser window context")
}

fn execute_on_main_thread(window: &web_sys::Window, item: MainThreadItem) {
    match item {
        MainThreadItem::Runnable(runnable) => {
            runnable.run();
        }
        MainThreadItem::Delayed { runnable, millis } => {
            let callback = Closure::once_into_js(move || {
                runnable.run();
            });
            window
                .set_timeout_with_callback_and_timeout_and_arguments_0(
                    callback.unchecked_ref(),
                    millis,
                )
                .ok();
        }
        // A turn requested by a worker has already waited for the mailbox to
        // drain, so take it here instead of behind another timer, which the
        // browser also throttles in a hidden tab.
        MainThreadItem::ForegroundTurn { slot, dispatch } => match dispatch {
            LocalDispatch::Normal => slot.run_normal_turn(window),
            LocalDispatch::WhenIdle { timeout: _ } => slot.sync_idle_callback(window),
        },
    }
}

thread_local! {
    /// The deadline of the idle callback currently running; read by
    /// [`PlatformDispatcher::idle_time_remaining`] from inside the runnable.
    static IDLE_DEADLINE: RefCell<Option<web_sys::IdleDeadline>> = const { RefCell::new(None) };
    /// Whether `requestIdleCallback` exists (it is absent on Safari), probed
    /// on first use.
    static IDLE_CALLBACK_SUPPORTED: Cell<Option<bool>> = const { Cell::new(None) };
}

fn schedule_foreground_turn(
    window: &web_sys::Window,
    slot: Arc<WebSessionSlot>,
    dispatch: LocalDispatch,
) {
    match dispatch {
        LocalDispatch::Normal => {
            let callback_window = window.clone();
            let callback = Closure::once_into_js(move || {
                slot.run_normal_turn(&callback_window);
            });
            window
                .set_timeout_with_callback_and_timeout_and_arguments_0(callback.unchecked_ref(), 0)
                .ok();
        }
        LocalDispatch::WhenIdle { timeout: _ } => slot.sync_idle_callback(window),
    }
}

fn idle_callback_supported(window: &web_sys::Window) -> bool {
    IDLE_CALLBACK_SUPPORTED.with(|supported| {
        if let Some(supported) = supported.get() {
            return supported;
        }
        let probed =
            js_sys::Reflect::has(window.as_ref(), &JsValue::from_str("requestIdleCallback"))
                .unwrap_or(false);
        supported.set(Some(probed));
        probed
    })
}

fn schedule_runnable(window: &web_sys::Window, runnable: RunnableVariant) {
    let callback = Closure::once_into_js(move || {
        runnable.run();
    });
    let callback: &js_sys::Function = callback.unchecked_ref();

    window
        .set_timeout_with_callback_and_timeout_and_arguments_0(callback, 0)
        .ok();
}
