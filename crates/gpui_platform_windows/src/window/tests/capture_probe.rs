use super::{inspect_window_on, window_hwnd};
use crate::WindowsPlatform;
use anyhow::{Result, ensure};
use gpui::{
    AppContext, Context, IntoElement, MouseButton, MouseCaptureLostEvent, MouseDownEvent,
    MouseExitEvent, MouseUpEvent, NavigationDirection, Render, Window, WindowBounds, WindowOptions,
    canvas,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use windows::Win32::{
    Foundation::{HWND, LPARAM, WPARAM},
    UI::{Input::KeyboardAndMouse::*, WindowsAndMessaging::*},
};

#[derive(Debug, PartialEq)]
enum Event {
    Down(MouseButton),
    Up(MouseButton),
    Lost,
}

#[derive(Clone, Default)]
struct Listener {
    events: Rc<RefCell<Vec<Event>>>,
    exits: Rc<Cell<usize>>,
    transfer_on_down: Rc<Cell<Option<HWND>>>,
    transfer_on_up: Rc<Cell<Option<HWND>>>,
}

impl Render for Listener {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let events = self.events.clone();
        let exits = self.exits.clone();
        let transfer_on_down = self.transfer_on_down.clone();
        let transfer_on_up = self.transfer_on_up.clone();
        canvas(
            |_, _, _| (),
            move |_, _, window, _| {
                window.on_mouse_event(move |_: &MouseExitEvent, phase, _, _| {
                    if phase.capture() {
                        exits.set(exits.get() + 1);
                    }
                });
                let downs = events.clone();
                window.on_mouse_event(move |e: &MouseDownEvent, phase, _, _| {
                    if phase.capture() {
                        downs.borrow_mut().push(Event::Down(e.button));
                        if let Some(target) = transfer_on_down.take() {
                            // SAFETY: Transfer between our live windows during GPUI input dispatch.
                            unsafe { SetCapture(target) };
                        }
                    }
                });
                let ups = events.clone();
                window.on_mouse_event(move |e: &MouseUpEvent, phase, _, _| {
                    if phase.capture() {
                        ups.borrow_mut().push(Event::Up(e.button));
                        if let Some(target) = transfer_on_up.take() {
                            // SAFETY: The other hidden window is live on this UI thread.
                            unsafe { SetCapture(target) };
                        }
                    }
                });
                window.on_mouse_event(move |_: &MouseCaptureLostEvent, phase, _, _| {
                    if phase.capture() {
                        events.borrow_mut().push(Event::Lost);
                    }
                });
            },
        )
    }
}

fn owner() -> HWND {
    // SAFETY: Queries only this UI thread.
    unsafe { GetCapture() }
}

fn idle_desktop(a: HWND, b: HWND) -> Result<()> {
    let mut info = GUITHREADINFO {
        cbSize: size_of::<GUITHREADINFO>() as u32,
        ..Default::default()
    };
    // SAFETY: The output buffer is initialized and the two windows are live.
    unsafe {
        GetGUIThreadInfo(0, &mut info)?;
        ensure!(
            owner().is_invalid() && info.hwndCapture.is_invalid(),
            "capture busy"
        );
        ensure!(
            info.hwndMoveSize.is_invalid() && info.hwndMenuOwner.is_invalid(),
            "desktop busy"
        );
        for key in [VK_LBUTTON, VK_RBUTTON, VK_MBUTTON, VK_XBUTTON1, VK_XBUTTON2] {
            ensure!(GetAsyncKeyState(key.0.into()) >= 0, "physical button down");
        }
        for hwnd in [a, b] {
            ensure!(!IsWindowVisible(hwnd).as_bool() && GetForegroundWindow() != hwnd);
        }
    }
    Ok(())
}

fn send(hwnd: HWND, message: u32, flags: usize, position: isize) {
    // SAFETY: Only scalar messages to a live, hidden test HWND on its UI thread.
    unsafe { SendMessageW(hwnd, message, Some(WPARAM(flags)), Some(LPARAM(position))) };
}

fn button(button: MouseButton) -> (u32, u32, usize, usize) {
    match button {
        MouseButton::Left => (WM_LBUTTONDOWN, WM_LBUTTONUP, 1, 0),
        MouseButton::Right => (WM_RBUTTONDOWN, WM_RBUTTONUP, 2, 0),
        MouseButton::Middle => (WM_MBUTTONDOWN, WM_MBUTTONUP, 16, 0),
        MouseButton::Navigate(NavigationDirection::Back) => {
            (WM_XBUTTONDOWN, WM_XBUTTONUP, 32, 1 << 16)
        }
        MouseButton::Navigate(NavigationDirection::Forward) => {
            (WM_XBUTTONDOWN, WM_XBUTTONUP, 64, 2 << 16)
        }
    }
}

const INSIDE: isize = (12 << 16) | 12;
const OUTSIDE: isize = (180 << 16) | 0xffce;

fn probe(
    run: impl AsyncFnOnce(&mut gpui::AsyncWindowContext, HWND, HWND, Listener) -> Result<()> + 'static,
) -> Result<()> {
    let platform = Rc::new(WindowsPlatform::for_window_tests()?);
    inspect_window_on(
        platform,
        WindowBounds::Windowed,
        None,
        async move |cx, b, _| {
            let listener = Listener::default();
            let view = listener.clone();
            let handle = cx
                .open_window(
                    WindowOptions {
                        show: false,
                        focus: false,
                        titlebar: None,
                        ..Default::default()
                    },
                    move |_, cx| cx.new(|_| view),
                )
                .await?;
            let a = cx.update_window(handle.into(), |_, window, cx| {
                window.draw(cx).clear(cx);
                window_hwnd(window)
            })?;
            ensure!(a != b && !a.is_invalid() && !b.is_invalid());
            idle_desktop(a, b)?;
            eprintln!("hidden GPUI HWNDs A={a:?} B={b:?}");
            let result = run(cx, a, b, listener).await;
            if [a, b].contains(&owner()) {
                // SAFETY: Only release this test thread's own remaining capture.
                unsafe { ReleaseCapture()? };
            }
            result
        },
    )?
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn client_chords() -> Result<()> {
    probe(async |cx, a, b, listener| {
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        ensure!(owner() == a, "single down did not acquire capture");
        send(a, WM_LBUTTONUP, 0, OUTSIDE);
        ensure!(owner().is_invalid());
        cx.spawn(async |_| ()).await;
        let single = listener.events.take();
        eprintln!("single released=true events={single:?}");
        ensure!(single == [Event::Down(MouseButton::Left), Event::Up(MouseButton::Left)]);
        for first in MouseButton::all() {
            for second in MouseButton::all()
                .into_iter()
                .filter(|other| *other != first)
            {
                idle_desktop(a, b)?;
                let (down1, up1, mask1, x1) = button(first);
                let (down2, up2, mask2, x2) = button(second);
                send(a, down1, mask1 | x1, INSIDE);
                let acquired = owner() == a;
                send(a, down2, mask1 | mask2 | x2, INSIDE);
                let both = owner() == a;
                ensure!(
                    acquired && both,
                    "unobservable capture: {first:?}/{second:?}"
                );
                ensure!(*listener.events.borrow() == [Event::Down(first), Event::Down(second)]);
                send(a, WM_CAPTURECHANGED, 0, a.0 as isize);
                ensure!(owner() == a && listener.events.borrow().len() == 2);
                send(a, up1, mask2 | x1, INSIDE);
                let held = owner() == a;
                send(a, up2, x2, OUTSIDE);
                let released = owner().is_invalid();
                cx.spawn(async |_| ()).await;
                let events = listener.events.take();
                eprintln!(
                    "{first:?}/{second:?} acquired={acquired} both={both} self=ok held={held} released={released} events={events:?}"
                );
                ensure!(
                    held && released
                        && events
                            == [
                                Event::Down(first),
                                Event::Down(second),
                                Event::Up(first),
                                Event::Up(second)
                            ]
                );
                idle_desktop(a, b)?;
                send(a, down1, mask1 | x1, INSIDE);
                send(a, down2, mask1 | mask2 | x2, INSIDE);
                ensure!(owner() == a);
                send(a, up2, mask1 | x2, INSIDE);
                ensure!(owner() == a, "reverse release: {second:?} before {first:?}");
                send(a, up1, x1, OUTSIDE);
                ensure!(owner().is_invalid());
                cx.spawn(async |_| ()).await;
                ensure!(
                    listener.events.take()
                        == [
                            Event::Down(first),
                            Event::Down(second),
                            Event::Up(second),
                            Event::Up(first)
                        ]
                );
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn stale_client_releases() -> Result<()> {
    probe(async |_, a, b, listener| {
        send(a, WM_RBUTTONDOWN, 2, INSIDE);
        ensure!(owner() == a);
        send(a, WM_MBUTTONDOWN, 18, INSIDE);
        ensure!(owner() == a);
        ensure!(
            *listener.events.borrow()
                == [
                    Event::Down(MouseButton::Right),
                    Event::Down(MouseButton::Middle)
                ]
        );
        // SAFETY: Transfer between hidden test windows on this UI thread.
        unsafe { SetCapture(b) };
        ensure!(owner() == b, "capture transfer not observed");
        send(a, WM_RBUTTONUP, 16, OUTSIDE);
        let first = owner();
        send(a, WM_MBUTTONUP, 0, OUTSIDE);
        let last = owner();
        eprintln!(
            "acquired=true both=true transferred=true after_first={first:?} after_last={last:?} events={:?}",
            listener.events.borrow()
        );
        ensure!(first == b && last == b, "stale up released B");
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        ensure!(owner() == a);
        send(a, WM_RBUTTONUP, 1, OUTSIDE);
        ensure!(owner() == a, "stale up after reacquisition");
        send(a, WM_LBUTTONUP, 0, OUTSIDE);
        ensure!(owner().is_invalid());
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn repeated_and_unowned_buttons() -> Result<()> {
    probe(async |_, a, b, _| {
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        ensure!(owner() == a);
        send(a, WM_RBUTTONUP, 1, INSIDE);
        ensure!(owner() == a, "unowned release");
        send(a, WM_MBUTTONDOWN, 17, INSIDE);
        send(a, WM_LBUTTONUP, 16, INSIDE);
        send(a, WM_LBUTTONUP, 16, INSIDE);
        ensure!(owner() == a, "duplicate release");
        send(a, WM_NCMBUTTONUP, HTCLIENT as usize, OUTSIDE);
        ensure!(owner().is_invalid(), "nonclient final release");
        for (x, mask) in [(1 << 16, 32), (2 << 16, 64)] {
            idle_desktop(a, b)?;
            send(a, WM_XBUTTONDOWN, x | mask, INSIDE);
            ensure!(owner() == a);
            send(a, WM_NCXBUTTONUP, HTCLIENT as usize | x, OUTSIDE);
            ensure!(owner().is_invalid(), "nonclient X release");
        }
        idle_desktop(a, b)?;
        send(a, WM_RBUTTONDOWN, 2, INSIDE);
        ensure!(owner() == a);
        // SAFETY: Transfer between the two live HWNDs to discard the old right press.
        unsafe { SetCapture(b) };
        ensure!(owner() == b);
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        ensure!(owner() == a);
        send(a, WM_LBUTTONUP, 0, OUTSIDE);
        ensure!(owner().is_invalid(), "old right press survived transfer");
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn caption_and_client_share_capture() -> Result<()> {
    probe(async |_, a, b, _| {
        send(a, WM_RBUTTONDOWN, 2, INSIDE);
        ensure!(owner() == a);
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        send(a, WM_NCLBUTTONUP, HTCLIENT as usize, OUTSIDE);
        ensure!(owner() == a, "caption released a held client press");
        send(a, WM_RBUTTONUP, 0, OUTSIDE);
        ensure!(owner().is_invalid());
        idle_desktop(a, b)?;
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        ensure!(owner() == a);
        send(a, WM_RBUTTONDOWN, 3, INSIDE);
        send(a, WM_RBUTTONUP, 1, INSIDE);
        ensure!(owner() == a, "client released a held caption");
        send(a, WM_NCLBUTTONUP, HTCLIENT as usize, OUTSIDE);
        ensure!(owner().is_invalid());
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn caption_release_rechecks_owner_after_callback() -> Result<()> {
    probe(async |_, a, b, listener| {
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        ensure!(owner() == a);
        listener.transfer_on_up.set(Some(b));
        send(a, WM_LBUTTONUP, 0, OUTSIDE);
        ensure!(listener.transfer_on_up.get().is_none() && owner() == b);
        Ok(())
    })
}

fn transfer_loss(message: u32, flags: usize) -> Result<()> {
    probe(async move |cx, a, b, listener| {
        if message == WM_NCLBUTTONDOWN {
            send(a, WM_NCMOUSEMOVE, flags, INSIDE);
        }
        send(a, message, flags, INSIDE);
        ensure!(owner() == a && *listener.events.borrow() == [Event::Down(MouseButton::Left)]);
        // SAFETY: Transfer to another hidden test window on this UI thread.
        unsafe { SetCapture(b) };
        ensure!(owner() == b, "capture transfer not observed");
        // SAFETY: B owns this thread's capture. No release message is sent to A.
        unsafe { ReleaseCapture()? };
        ensure!(owner().is_invalid());
        ensure!(listener.exits.get() == 0, "mouse leave reentered input");
        cx.spawn(async |_| ()).await;
        if message == WM_NCLBUTTONDOWN {
            ensure!(listener.exits.get() > 0, "caption hover was not cleared");
        }
        eprintln!(
            "acquired=true transferred=true after foreground barrier: {:?}",
            listener.events.borrow()
        );
        ensure!(*listener.events.borrow() == [Event::Down(MouseButton::Left), Event::Lost]);
        send(a, WM_CAPTURECHANGED, 0, 0);
        send(a, WM_MOUSEMOVE, 0, OUTSIDE);
        cx.spawn(async |_| ()).await;
        let events = listener.events.take();
        eprintln!("after next input: {events:?}");
        ensure!(
            events == [Event::Down(MouseButton::Left), Event::Lost],
            "expected one terminal loss and no mouse up"
        );
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn client_transfer_loss() -> Result<()> {
    transfer_loss(WM_LBUTTONDOWN, 1)
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn caption_transfer_loss() -> Result<()> {
    transfer_loss(WM_NCLBUTTONDOWN, HTCLOSE as usize)
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn mixed_capture_loss_is_terminal_once() -> Result<()> {
    probe(async |cx, a, b, listener| {
        send(a, WM_RBUTTONDOWN, 2, INSIDE);
        send(a, WM_MBUTTONDOWN, 18, INSIDE);
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        ensure!(owner() == a);
        send(a, WM_CAPTURECHANGED, 0, a.0 as isize);
        ensure!(owner() == a);
        // SAFETY: B is another hidden window owned by the calling thread.
        unsafe { SetCapture(b) };
        ensure!(owner() == b);
        send(a, WM_CANCELMODE, 0, 0);
        ensure!(owner() == b);
        // SAFETY: B still owns the current UI thread's capture.
        unsafe { ReleaseCapture()? };
        cx.spawn(async |_| ()).await;
        send(a, WM_CAPTURECHANGED, 0, b.0 as isize);
        cx.spawn(async |_| ()).await;
        ensure!(
            listener.events.take()
                == [
                    Event::Down(MouseButton::Right),
                    Event::Down(MouseButton::Middle),
                    Event::Down(MouseButton::Left),
                    Event::Lost,
                ]
        );
        idle_desktop(a, b)?;
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        ensure!(owner() == a);
        send(a, WM_NCLBUTTONUP, HTCLIENT as usize, OUTSIDE);
        ensure!(owner().is_invalid());
        cx.spawn(async |_| ()).await;
        ensure!(
            listener.events.take()
                == [Event::Down(MouseButton::Left), Event::Up(MouseButton::Left)]
        );
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn nested_transfer_precedes_immediate_next_press() -> Result<()> {
    probe(async |cx, a, b, listener| {
        send(a, WM_NCMOUSEMOVE, HTCLOSE as usize, INSIDE);
        listener.transfer_on_down.set(Some(b));
        send(a, WM_NCLBUTTONDOWN, HTCLOSE as usize, INSIDE);
        ensure!(owner() == b && *listener.events.borrow() == [Event::Down(MouseButton::Left)]);
        send(a, WM_RBUTTONDOWN, 2, INSIDE);
        ensure!(owner() == a);
        ensure!(
            *listener.events.borrow()
                == [
                    Event::Down(MouseButton::Left),
                    Event::Lost,
                    Event::Down(MouseButton::Right)
                ]
        );
        cx.spawn(async |_| ()).await;
        ensure!(owner() == a);
        send(a, WM_RBUTTONUP, 0, OUTSIDE);
        ensure!(owner().is_invalid());
        cx.spawn(async |_| ()).await;
        ensure!(
            listener.events.take()
                == [
                    Event::Down(MouseButton::Left),
                    Event::Lost,
                    Event::Down(MouseButton::Right),
                    Event::Up(MouseButton::Right)
                ]
        );
        Ok(())
    })
}

#[test]
#[ignore = "native capture probe; run alone on an idle desktop"]
fn cancel_mode_releases_client_capture() -> Result<()> {
    probe(async |cx, a, _, listener| {
        send(a, WM_LBUTTONDOWN, 1, INSIDE);
        ensure!(owner() == a);
        send(a, WM_CANCELMODE, 0, 0);
        ensure!(owner().is_invalid());
        cx.spawn(async |_| ()).await;
        ensure!(listener.events.take() == [Event::Down(MouseButton::Left), Event::Lost]);
        Ok(())
    })
}
