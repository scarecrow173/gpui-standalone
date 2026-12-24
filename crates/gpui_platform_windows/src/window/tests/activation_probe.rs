use super::{inspect_window_on, private_desktop, window_hwnd};
use crate::WindowsPlatform;
use anyhow::{Result, ensure};
use gpui::{
    AsyncWindowContext, Context, FocusHandle, MouseCaptureLostEvent, MouseDownEvent,
    MouseMoveEvent, MouseUpEvent, Window, WindowBounds, WindowHandle, WindowId, WindowOptions,
    canvas, div, prelude::*,
};
use std::{cell::RefCell, rc::Rc};
use windows::Win32::{
    Foundation::{HWND, LPARAM, LRESULT, WPARAM},
    UI::{
        Input::KeyboardAndMouse::{
            EnableWindow, GetActiveWindow, GetCapture, ReleaseCapture, SetCapture,
        },
        Shell::{DefSubclassProc, SetWindowSubclass},
        WindowsAndMessaging::*,
    },
};

unsafe extern "system" fn observe(
    hwnd: HWND,
    msg: u32,
    w: WPARAM,
    l: LPARAM,
    _: usize,
    _: usize,
) -> LRESULT {
    if matches!(msg, WM_ACTIVATE | WM_SETFOCUS | WM_KILLFOCUS) {
        eprintln!("native {hwnd:?} message={msg:#x} w={w:?} l={l:?}");
    }
    // SAFETY: Forward the original arguments without suppressing any message.
    unsafe { DefSubclassProc(hwnd, msg, w, l) }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Event {
    Activation,
    Modifiers,
    Down(bool),
    Lost,
    Move,
    Up,
}

#[derive(Clone, Default)]
struct Trace(Rc<RefCell<Vec<(WindowId, bool, Event)>>>);

impl Trace {
    fn record(&self, window: &Window, event: Event) {
        let id = window.window_handle().window_id();
        let active = window.is_window_active();
        eprintln!(
            "{id:?} active={active} {event:?} modifiers={:?} capslock={:?}",
            window.modifiers(),
            window.capslock()
        );
        self.0.borrow_mut().push((id, active, event));
    }

    fn sequence(&self) -> Vec<(WindowId, bool, Event)> {
        self.0
            .borrow()
            .iter()
            .copied()
            .filter(|(_, _, event)| *event != Event::Modifiers)
            .collect()
    }
}

struct View {
    trace: Trace,
    focus: FocusHandle,
    activate_next: Option<HWND>,
}

impl Render for View {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let modifiers = self.trace.clone();
        let trace = self.trace.clone();
        div()
            .track_focus(&self.focus)
            .size_full()
            .on_modifiers_changed(move |event, window, _| {
                eprintln!(
                    "modifier input={:?} capslock={:?}",
                    event.modifiers, event.capslock
                );
                modifiers.record(window, Event::Modifiers);
            })
            .child(canvas(
                |_, _, _| (),
                move |_, _, window, _| {
                    let down = trace.clone();
                    window.on_mouse_event(move |event: &MouseDownEvent, phase, window, _| {
                        if phase.capture() {
                            eprintln!(
                                "button={:?} first_mouse={} modifiers={:?}",
                                event.button, event.first_mouse, event.modifiers
                            );
                            down.record(window, Event::Down(event.first_mouse));
                        }
                    });
                    let loss = trace.clone();
                    window.on_mouse_event(move |_: &MouseCaptureLostEvent, phase, window, _| {
                        if phase.capture() {
                            loss.record(window, Event::Lost);
                        }
                    });
                    let movement = trace.clone();
                    window.on_mouse_event(move |_: &MouseMoveEvent, phase, window, _| {
                        if phase.capture() {
                            movement.record(window, Event::Move);
                        }
                    });
                    window.on_mouse_event(move |_: &MouseUpEvent, phase, window, _| {
                        if phase.capture() {
                            trace.record(window, Event::Up);
                        }
                    });
                },
            ))
    }
}

struct Target {
    handle: WindowHandle<View>,
    hwnd: HWND,
    id: WindowId,
}

impl Target {
    async fn open(cx: &mut AsyncWindowContext, trace: Trace) -> Result<Self> {
        let handle = cx
            .open_window(
                WindowOptions {
                    show: false,
                    focus: false,
                    titlebar: None,
                    ..Default::default()
                },
                move |window, cx| {
                    cx.new(|cx| {
                        cx.observe_window_activation(window, |view: &mut View, window, _| {
                            view.trace.record(window, Event::Activation);
                            if let Some(next) = view.activate_next.take() {
                                // SAFETY: The sibling is a live hidden test HWND on this thread.
                                unsafe {
                                    SendMessageW(
                                        next,
                                        WM_ACTIVATE,
                                        Some(WPARAM(WA_ACTIVE as usize)),
                                        None,
                                    );
                                }
                            }
                        })
                        .detach();
                        let focus = cx.focus_handle();
                        window.focus(&focus, cx);
                        View {
                            trace,
                            focus,
                            activate_next: None,
                        }
                    })
                },
            )
            .await?;
        let (hwnd, id, active) = cx.update_window(handle.into(), |_, window, cx| {
            window.draw(cx).clear(cx);
            (
                window_hwnd(window),
                window.window_handle().window_id(),
                window.is_window_active(),
            )
        })?;
        // SAFETY: Inspect only this test's hidden HWND on the private desktop.
        unsafe {
            ensure!(IsWindow(Some(hwnd)).as_bool() && !IsWindowVisible(hwnd).as_bool());
            ensure!(GetForegroundWindow() != hwnd && !active && GetCapture().is_invalid());
            SetWindowSubclass(hwnd, Some(observe), 1, 0).ok()?;
            // Prevent DefWindowProc from focusing an injected activation's target
            // and generating another WM_ACTIVATE that supersedes the test input.
            let _ = EnableWindow(hwnd, false);
        }
        eprintln!("opened {id:?} hwnd={hwnd:?} active={active}");
        Ok(Self { handle, hwnd, id })
    }

    fn activate(&self, state: u32, other: HWND) {
        eprintln!(
            "send {:?} WM_ACTIVATE state={state} other={other:?}",
            self.id
        );
        // SAFETY: Both handles are local to the private test desktop or null.
        unsafe {
            SendMessageW(
                self.hwnd,
                WM_ACTIVATE,
                Some(WPARAM(state as usize)),
                Some(LPARAM(other.0 as isize)),
            )
        };
    }

    fn click(&self, caption: bool) -> Result<()> {
        let (down, flags, up, hit) = if caption {
            (
                WM_NCLBUTTONDOWN,
                HTCLOSE as usize,
                WM_NCLBUTTONUP,
                HTCLIENT as usize,
            )
        } else {
            (WM_LBUTTONDOWN, 1, WM_LBUTTONUP, 0)
        };
        eprintln!("send {:?} click caption={caption}", self.id);
        // SAFETY: Scalar input to our own hidden HWND. Release off the caption button.
        unsafe {
            SendMessageW(
                self.hwnd,
                down,
                Some(WPARAM(flags)),
                Some(LPARAM(0x000c000c)),
            );
            let captured = GetCapture() == self.hwnd;
            SendMessageW(self.hwnd, up, Some(WPARAM(hit)), Some(LPARAM(0x000c000c)));
            ensure!(
                captured && GetCapture().is_invalid(),
                "capture not observed"
            );
            ensure!(GetForegroundWindow() != self.hwnd);
            ensure!(GetActiveWindow() != self.hwnd);
        }
        Ok(())
    }
}

async fn drain(cx: &mut AsyncWindowContext) {
    for _ in 0..3 {
        cx.spawn(async |_| ()).await;
    }
    eprintln!("foreground drained");
}

fn probe(
    run: impl AsyncFnOnce(&mut AsyncWindowContext, Target, Trace) -> Result<()> + 'static,
) -> Result<()> {
    let _desktop = private_desktop()?;
    inspect_window_on(
        Rc::new(WindowsPlatform::for_window_tests()?),
        WindowBounds::Windowed,
        None,
        async move |cx, sentinel, _| {
            let trace = Trace::default();
            let a = Target::open(cx, trace.clone()).await?;
            drain(cx).await;
            ensure!(trace.0.borrow().is_empty() && a.hwnd != sentinel);
            run(cx, a, trace).await
        },
    )?
}

fn focusing_click(caption: bool, yield_first: bool) -> Result<()> {
    probe(async move |cx, a, trace| {
        a.activate(WA_CLICKACTIVE, HWND::default());
        if yield_first {
            drain(cx).await;
        }
        a.click(caption)?;
        a.click(false)?;
        drain(cx).await;
        let id = a.id;
        let actual = trace.sequence();
        eprintln!("observed={actual:?}");
        ensure!(
            actual
                == [
                    (id, true, Event::Activation),
                    (id, true, Event::Down(true)),
                    (id, true, Event::Up),
                    (id, true, Event::Down(false)),
                    (id, true, Event::Up)
                ]
        );
        Ok(())
    })
}

#[test]
fn client_immediate() -> Result<()> {
    focusing_click(false, false)
}

#[test]
fn caption_immediate() -> Result<()> {
    focusing_click(true, false)
}

#[test]
fn client_after_yield() -> Result<()> {
    focusing_click(false, true)
}

#[test]
fn caption_after_yield() -> Result<()> {
    focusing_click(true, true)
}

#[test]
fn keyboard_control() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        a.click(false)?;
        ensure!(
            trace.sequence()
                == [
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Down(false)),
                    (a.id, true, Event::Up)
                ]
        );
        ensure!(
            trace
                .0
                .borrow()
                .iter()
                .any(|entry| entry.2 == Event::Modifiers)
        );
        Ok(())
    })
}

#[test]
fn keyboard_clears_click() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_CLICKACTIVE, HWND::default());
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        a.click(false)?;
        ensure!(
            trace.sequence()
                == [
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Down(false)),
                    (a.id, true, Event::Up)
                ]
        );
        Ok(())
    })
}

#[test]
fn modifiers_after_activation() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        ensure!(
            *trace.0.borrow()
                == [
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Modifiers)
                ]
        );
        Ok(())
    })
}

#[test]
fn inactive_clears_click() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_CLICKACTIVE, HWND::default());
        a.activate(WA_INACTIVE, HWND::default());
        drain(cx).await;
        a.click(false)?;
        ensure!(
            trace.sequence()
                == [
                    (a.id, true, Event::Activation),
                    (a.id, false, Event::Activation),
                    (a.id, false, Event::Down(false)),
                    (a.id, false, Event::Up)
                ]
        );
        Ok(())
    })
}

fn switch(yield_first: bool) -> Result<()> {
    probe(async move |cx, a, trace| {
        let b = Target::open(cx, trace.clone()).await?;
        ensure!(a.id != b.id && a.hwnd != b.hwnd);
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        ensure!(trace.sequence() == [(a.id, true, Event::Activation)]);
        trace.0.take();
        a.activate(WA_INACTIVE, b.hwnd);
        b.activate(WA_ACTIVE, a.hwnd);
        if yield_first {
            drain(cx).await;
        }
        b.click(false)?;
        drain(cx).await;
        ensure!(
            trace.sequence()
                == [
                    (a.id, false, Event::Activation),
                    (b.id, true, Event::Activation),
                    (b.id, true, Event::Down(false)),
                    (b.id, true, Event::Up)
                ]
        );
        Ok(())
    })
}

#[test]
fn switch_immediate() -> Result<()> {
    switch(false)
}

#[test]
fn switch_after_yield() -> Result<()> {
    switch(true)
}

#[test]
fn foreground_only() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        ensure!(trace.sequence() == [(a.id, true, Event::Activation)]);
        Ok(())
    })
}

#[test]
fn removed_target() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_ACTIVE, HWND::default());
        cx.update_window(a.handle.into(), |_, window, _| window.remove_window())?;
        drain(cx).await;
        ensure!(cx.update_window(a.handle.into(), |_, _, _| ()).is_err());
        // SAFETY: IsWindow accepts a handle after window destruction.
        ensure!(!unsafe { IsWindow(Some(a.hwnd)).as_bool() });
        ensure!(trace.sequence().is_empty());
        Ok(())
    })
}

fn capture_loss_before_modifiers(sibling_input: bool) -> Result<()> {
    probe(async move |cx, a, trace| {
        let b = Target::open(cx, trace.clone()).await?;
        let target = if sibling_input { &b } else { &a };
        // SAFETY: Both hidden windows belong to this thread on its private desktop.
        unsafe {
            SendMessageW(
                a.hwnd,
                WM_LBUTTONDOWN,
                Some(WPARAM(1)),
                Some(LPARAM(0x000c000c)),
            );
            ensure!(GetCapture() == a.hwnd);
            ensure!(SetCapture(b.hwnd) == a.hwnd && GetCapture() == b.hwnd);
            ensure!(*trace.0.borrow() == [(a.id, false, Event::Down(false))]);
            a.activate(WA_ACTIVE, HWND::default());
            SendMessageW(target.hwnd, WM_MOUSEMOVE, None, Some(LPARAM(0x00200020)));
            ensure!(GetCapture() == b.hwnd);
            ReleaseCapture()?;
        }
        let immediate = trace.0.borrow().clone();
        eprintln!("before drain: {immediate:?}");
        drain(cx).await;
        eprintln!("after drain: {:?}", trace.0.borrow());
        ensure!(
            immediate
                == [
                    (a.id, false, Event::Down(false)),
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Lost),
                    (a.id, true, Event::Modifiers),
                    (target.id, !sibling_input, Event::Move),
                ]
        );
        ensure!(*trace.0.borrow() == immediate);
        Ok(())
    })
}

#[test]
fn capture_loss_before_local_modifiers() -> Result<()> {
    capture_loss_before_modifiers(false)
}

#[test]
fn capture_loss_before_sibling_input() -> Result<()> {
    capture_loss_before_modifiers(true)
}

#[test]
fn observer_enqueues_sibling() -> Result<()> {
    probe(async |cx, a, trace| {
        let b = Target::open(cx, trace.clone()).await?;
        a.handle
            .update(cx, |view, _, _| view.activate_next = Some(b.hwnd))?;
        a.activate(WA_ACTIVE, HWND::default());
        drain(cx).await;
        ensure!(
            *trace.0.borrow()
                == [
                    (a.id, true, Event::Activation),
                    (a.id, true, Event::Modifiers),
                    (b.id, true, Event::Activation),
                    (b.id, true, Event::Modifiers),
                ]
        );
        Ok(())
    })
}

#[test]
fn native_destruction_before_delivery() -> Result<()> {
    probe(async |cx, a, trace| {
        a.activate(WA_ACTIVE, HWND::default());
        // SAFETY: Only destroy the disposable HWND opened on this private desktop.
        unsafe { DestroyWindow(a.hwnd)? };
        ensure!(cx.update_window(a.handle.into(), |_, _, _| ()).is_ok());
        drain(cx).await;
        ensure!(trace.0.borrow().is_empty());
        ensure!(cx.update_window(a.handle.into(), |_, _, _| ()).is_err());
        Ok(())
    })
}

#[test]
fn nested_update() -> Result<()> {
    probe(async |cx, a, trace| {
        cx.update_window(a.handle.into(), |_, _, _| {
            a.activate(WA_ACTIVE, HWND::default())
        })?;
        eprintln!("mutable update returned");
        drain(cx).await;
        ensure!(trace.sequence() == [(a.id, true, Event::Activation)]);
        ensure!(
            trace
                .0
                .borrow()
                .iter()
                .any(|entry| entry.2 == Event::Modifiers),
            "modifier input missing"
        );
        Ok(())
    })
}
