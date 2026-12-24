use super::{is_invalidated, paint, window_hwnd};
use crate::{WindowsPlatform, graphics::GraphicsRenderer, messages::WM_GPUI_FORCE_UPDATE_WINDOW};
use anyhow::{Context as _, Result, ensure};
use futures::{FutureExt, channel::oneshot};
use gpui::{
    Application, AsyncApp, Context, Empty, QuitMode, Render, Window, WindowHandle, WindowOptions,
    prelude::*,
};
use std::{cell::Cell, rc::Rc, sync::atomic::Ordering, time::Duration};
use windows::Win32::{
    Foundation::{HWND, WPARAM},
    Graphics::Gdi::InvalidateRect,
    UI::WindowsAndMessaging::{GetForegroundWindow, IsWindowVisible, SendMessageW},
};

thread_local! {
    static TRACKED: Cell<HWND> = Cell::new(HWND::default());
    static DRAWS: Cell<usize> = const { Cell::new(0) };
}

pub(in crate::window) fn record_draw(hwnd: HWND) {
    if TRACKED.get() == hwnd {
        DRAWS.set(DRAWS.get() + 1);
    }
}

#[derive(Default)]
struct Trace {
    entries: Cell<usize>,
    returns: Cell<usize>,
    renders: Cell<usize>,
    callbacks: Cell<usize>,
    later: Cell<usize>,
    inside: Cell<bool>,
    nested: Cell<usize>,
    forced: Cell<usize>,
    during_render: Cell<Option<Box<dyn FnOnce() -> Result<()>>>>,
    result: Cell<Option<Result<()>>>,
}

struct View(Rc<Trace>);

impl Render for View {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        self.0.renders.set(self.0.renders.get() + 1);
        if let Some(action) = self.0.during_render.take() {
            self.0.result.set(Some(action()));
        }
        Empty
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Case {
    Ordinary,
    AppOnly,
    Mutable,
    Sibling,
    Shared,
    NativeDraw,
    CoreDraw,
    ForceControl,
    ForceBorrowed,
    ForceCoreDraw,
}

fn options() -> WindowOptions {
    WindowOptions {
        focus: false,
        inactive_frame_interval: None,
        low_power_frame_interval: None,
        thermal_frame_interval: None,
        ..Default::default()
    }
}

async fn barrier(cx: &mut AsyncApp, handle: WindowHandle<View>) -> Result<()> {
    let (send, receive) = oneshot::channel();
    handle.update(cx, |_, window, _| {
        window.on_next_frame(move |_, _| {
            let _ = send.send(());
        })
    })?;
    futures::select! {
        result = receive.fuse() => Ok(result?),
        _ = cx.background_executor().timer(Duration::from_secs(3)).fuse() => anyhow::bail!("vsync barrier timed out"),
    }
}

fn invalidate(hwnd: HWND) -> Result<()> {
    // SAFETY: Only the client area of a live, nonactivating test HWND is invalidated.
    unsafe { InvalidateRect(Some(hwnd), None, false) }.ok()?;
    ensure!(is_invalidated(hwnd));
    Ok(())
}

async fn exercise(cx: &mut AsyncApp, platform: Rc<WindowsPlatform>, case: Case) -> Result<()> {
    let trace = Rc::new(Trace::default());
    let outer = Rc::new(Trace::default());
    let sibling = cx
        .open_window(options(), {
            let outer = outer.clone();
            move |_, cx| cx.new(|_| View(outer))
        })
        .await?;
    let target = cx
        .open_window(options(), {
            let trace = trace.clone();
            move |_, cx| cx.new(|_| View(trace))
        })
        .await?;
    let hwnd = target.update(cx, |_, w, _| window_hwnd(w))?;
    let other = sibling.update(cx, |_, w, _| window_hwnd(w))?;
    let inner = platform.window_for_test(hwnd).context("missing target")?;
    ensure!(matches!(
        *inner.state.renderer.borrow(),
        GraphicsRenderer::D3D11(_)
    ));
    // SAFETY: Both HWNDs were created on this UI thread.
    unsafe {
        ensure!(IsWindowVisible(hwnd).as_bool() && IsWindowVisible(other).as_bool());
        ensure!(![hwnd, other].contains(&GetForegroundWindow()));
    }
    barrier(cx, target).await?;
    for step in 0..32 {
        barrier(cx, sibling).await?;
        if !is_invalidated(hwnd) && !inner.state.frame_requested.load(Ordering::Acquire) {
            eprintln!("idle after {} sibling barriers", step + 1);
            break;
        }
    }
    ensure!(!is_invalidated(hwnd) && !inner.state.frame_requested.load(Ordering::Acquire));
    eprintln!("case={case:?} target={hwnd:?} sibling={other:?} D3D11 idle");
    TRACKED.set(hwnd);
    trace.renders.set(0);
    let mut original = inner
        .state
        .callbacks
        .request_frame
        .take()
        .context("missing callback")?;
    inner.state.callbacks.request_frame.set(Some(Box::new({
        let trace = trace.clone();
        move |options| {
            trace.entries.set(trace.entries.get() + 1);
            if trace.inside.get() {
                trace.nested.set(trace.nested.get() + 1);
            }
            if options.force_render {
                trace.forced.set(trace.forced.get() + 1);
            }
            if trace.entries.get() <= 12 {
                eprintln!(
                    "entry={} inside={} invalid={} force={} require={} source={:?}",
                    trace.entries.get(),
                    trace.inside.get(),
                    is_invalidated(hwnd),
                    options.force_render,
                    options.require_presentation,
                    options.signal_source
                );
            }
            original(options);
            trace.returns.set(trace.returns.get() + 1);
        }
    })));
    let snapshot = |phase| {
        eprintln!(
            "{phase} invalid={} requested={} entries={} returns={} nested={} callbacks={} renders={} platform_draws={} later={}",
            is_invalidated(hwnd),
            inner.state.frame_requested.load(Ordering::Acquire),
            trace.entries.get(),
            trace.returns.get(),
            trace.nested.get(),
            trace.callbacks.get(),
            trace.renders.get(),
            DRAWS.get(),
            trace.later.get()
        )
    };
    let force = matches!(
        case,
        Case::ForceControl | Case::ForceBorrowed | Case::ForceCoreDraw
    );
    let validation = WPARAM(inner.resources.validation_number);
    let trigger = move || -> Result<()> {
        invalidate(hwnd)?;
        eprintln!("invalid before synchronous request=true");
        if force {
            // SAFETY: Scalar forced redraw for our own live target with its platform token.
            unsafe { SendMessageW(hwnd, WM_GPUI_FORCE_UPDATE_WINDOW, Some(validation), None) };
        } else {
            paint(hwnd)?;
        }
        Ok(())
    };
    let (send, receive) = oneshot::channel();
    let signal = Rc::new(Cell::new(Some(send)));
    target.update(cx, |_, window, _| {
        let signal = signal.clone();
        let trace = trace.clone();
        window.on_next_frame(move |_, _| {
            eprintln!("callback inside={}", trace.inside.get());
            trace.callbacks.set(trace.callbacks.get() + 1);
            if let Some(send) = signal.take() {
                let _ = send.send(());
            }
        });
    })?;
    snapshot("queued");
    let borrowed = !matches!(case, Case::Ordinary | Case::ForceControl);
    trace.inside.set(borrowed);
    match case {
        Case::Ordinary | Case::ForceControl => trigger()?,
        Case::AppOnly => cx.update(|_| trigger())?,
        Case::Mutable | Case::ForceBorrowed => target.update(cx, |_, _, _| trigger())??,
        Case::Sibling => sibling.update(cx, |_, _, _| trigger())??,
        Case::Shared => cx.try_read(|_| trigger())??,
        Case::NativeDraw | Case::CoreDraw | Case::ForceCoreDraw => {
            outer.during_render.set(Some(Box::new(trigger)));
            if case == Case::NativeDraw {
                sibling.update(cx, |_, w, _| w.refresh())?;
                invalidate(other)?;
                paint(other)?;
            } else {
                cx.update_window(sibling.into(), |_, w, cx| w.draw(cx).clear(cx))?;
            }
            outer.result.take().context("outer render did not run")??;
        }
    }
    trace.inside.set(false);
    snapshot("returned");
    let immediate = trace.callbacks.get();
    // Keep the sender alive even if GPUI drops the callback. Don't wake
    // either window while waiting for the original request.
    let natural = futures::select! {
        result = receive.fuse() => result.is_ok(),
        _ = cx.background_executor().timer(Duration::from_secs(2)).fuse() => false,
    };
    eprintln!(
        "original callback received={natural} dropped={}",
        Rc::strong_count(&signal) == 1 && !natural
    );
    snapshot("unassisted");
    for _ in 0..8 {
        barrier(cx, sibling).await?;
    }
    snapshot("natural");
    let delivered = trace.callbacks.get();
    let natural_draws = DRAWS.get();
    let idle = !is_invalidated(hwnd) && !inner.state.frame_requested.load(Ordering::Acquire);
    target.update(cx, |_, w, _| {
        let trace = trace.clone();
        w.on_next_frame(move |_, _| trace.later.set(trace.later.get() + 1));
        w.refresh();
    })?;
    for _ in 0..5 {
        barrier(cx, sibling).await?;
    }
    snapshot("later");
    ensure!(trace.later.get() == 1 && DRAWS.get() > natural_draws);
    ensure!(trace.entries.get() == trace.returns.get() && trace.entries.get() < 16 && idle);
    ensure!(!is_invalidated(hwnd) && !inner.state.frame_requested.load(Ordering::Acquire));
    ensure!(trace.nested.get() == usize::from(borrowed && case != Case::NativeDraw));
    ensure!(immediate == usize::from(!borrowed));
    ensure!(
        natural && delivered == 1 && trace.callbacks.get() == 1,
        "lost or repeated queued callback"
    );
    if force {
        ensure!(
            trace.forced.get() == 1 && natural_draws == 1,
            "forced presentation missing"
        );
    }
    Ok(())
}

fn run(case: Case) -> Result<()> {
    let _desktop = WindowsPlatform::lock_desktop_for_test();
    let platform = Rc::new(WindowsPlatform::new(false)?);
    let outcome = Rc::new(Cell::new(None));
    Application::with_platform(platform.clone())
        .with_quit_mode(QuitMode::Explicit)
        .run({
            let outcome = outcome.clone();
            move |cx| {
                cx.spawn(async move |cx| {
                    outcome.set(Some(exercise(cx, platform, case).await));
                    cx.update(|cx| cx.quit());
                })
                .detach();
            }
        });
    outcome.take().context("no probe outcome")?
}

macro_rules! probe {
    ($name:ident, $case:ident) => {
        #[test]
        #[ignore = "requires a Windows desktop and D3D11"]
        fn $name() -> Result<()> {
            run(Case::$case)
        }
    };
}

probe!(ordinary, Ordinary);
probe!(app_only, AppOnly);
probe!(mutable, Mutable);
probe!(sibling, Sibling);
probe!(shared, Shared);
probe!(native_draw, NativeDraw);
probe!(core_draw, CoreDraw);
probe!(force_control, ForceControl);
probe!(force_borrowed, ForceBorrowed);
probe!(force_core_draw, ForceCoreDraw);
