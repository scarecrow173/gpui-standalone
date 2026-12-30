//! Exercises document-owned foreground wake delivery with real browser workers.
//!
//! The browser harness hides and restores the document while background tasks
//! post foreground work through the production dispatcher. It also watches the
//! timers and idle callbacks that the dispatcher arms for those turns.

use gpui::{BackgroundExecutor, ForegroundExecutor};
use gpui_platform_web::{WebDispatcher, WebForegroundSession};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use wasm_bindgen::prelude::*;

fn main() {}

#[wasm_bindgen]
pub struct WakerLifecycle {
    _foreground_session: WebForegroundSession,
    foreground: ForegroundExecutor,
    background: BackgroundExecutor,
    submitted: Arc<AtomicUsize>,
    delivered: Arc<AtomicUsize>,
    idle_delivered: Arc<AtomicUsize>,
}

impl Default for WakerLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

#[wasm_bindgen]
impl WakerLifecycle {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        let window = web_sys::window().expect("browser window");
        let dispatcher = Arc::new(WebDispatcher::new(window, true));
        let foreground_session = dispatcher.foreground_session();
        let foreground = foreground_session.executor().clone();
        let background = foreground.background_executor();
        Self {
            _foreground_session: foreground_session,
            foreground,
            background,
            submitted: Arc::new(AtomicUsize::new(0)),
            delivered: Arc::new(AtomicUsize::new(0)),
            idle_delivered: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn post(&self, count: usize) {
        for _ in 0..count {
            let foreground = self.foreground.to_send();
            let submitted = self.submitted.clone();
            let delivered = self.delivered.clone();
            self.background
                .spawn(async move {
                    foreground
                        .spawn(async move {
                            assert!(
                                web_sys::window().is_some(),
                                "foreground task ran off-thread"
                            );
                            delivered.fetch_add(1, Ordering::SeqCst);
                        })
                        .detach();
                    submitted.fetch_add(1, Ordering::SeqCst);
                })
                .detach();
        }
    }

    pub fn submitted(&self) -> usize {
        self.submitted.load(Ordering::SeqCst)
    }

    pub fn delivered(&self) -> usize {
        self.delivered.load(Ordering::SeqCst)
    }

    /// Queues idle work on the window thread that stops waiting for idle
    /// time after `timeout_micros`.
    pub fn spawn_when_idle(&self, timeout_micros: u32) {
        let delivered = self.idle_delivered.clone();
        let timeout = Duration::from_micros(timeout_micros.into());
        self.foreground
            .spawn_when_idle(Some(timeout), async move {
                delivered.fetch_add(1, Ordering::SeqCst);
            })
            .detach();
    }

    pub fn idle_delivered(&self) -> usize {
        self.idle_delivered.load(Ordering::SeqCst)
    }
}
