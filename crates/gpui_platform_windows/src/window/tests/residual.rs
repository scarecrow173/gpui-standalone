use super::{inspect_window_on, private_desktop, window_hwnd};
use crate::WindowsPlatform;
use anyhow::{Result, ensure};
use gpui::{
    AsyncWindowContext, Context, Empty, MouseButton, MouseCaptureLostEvent, MouseDownEvent,
    MouseMoveEvent, MouseUpEvent, Pixels, Point, TitlebarOptions, Window, WindowBounds,
    WindowOptions, canvas, div, prelude::*,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use windows::Win32::{
    Foundation::*,
    Graphics::Gdi::{ClientToScreen, ScreenToClient},
    UI::{
        Input::KeyboardAndMouse::{EnableWindow, GetCapture, ReleaseCapture, SetCapture},
        Shell::{DefSubclassProc, SetWindowSubclass},
        WindowsAndMessaging::*,
    },
};

thread_local! {
    static COMMANDS: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
}

unsafe extern "system" fn record(
    hwnd: HWND,
    msg: u32,
    w: WPARAM,
    l: LPARAM,
    _: usize,
    _: usize,
) -> LRESULT {
    if msg == WM_SYSCOMMAND {
        eprintln!("WM_SYSCOMMAND {hwnd:?} {w:?} intercepted before modal loop");
        COMMANDS.with_borrow_mut(|v| v.push(w.0 as u32 & 0xfff0));
        return LRESULT(0);
    }
    // SAFETY: Forward the original arguments to this test window's subclass chain.
    unsafe { DefSubclassProc(hwnd, msg, w, l) }
}

#[derive(Debug, PartialEq)]
enum Event {
    Down(MouseButton, bool, i32, i32),
    Move(Option<MouseButton>, i32, i32),
    Up(MouseButton, i32, i32),
    Lost,
}

#[derive(Default)]
struct Trace {
    transfer: Cell<Option<HWND>>,
    replacement: Cell<Option<HWND>>,
    owner_at_down: Cell<HWND>,
    events: RefCell<Vec<Event>>,
    handle: Cell<bool>,
    clicks: Cell<usize>,
    drops: Cell<usize>,
}

struct View(Rc<Trace>);

fn physical(p: Point<Pixels>, w: &Window) -> (i32, i32) {
    let device = |v: Pixels| (f32::from(v) * w.scale_factor()).round() as i32;
    (device(p.x), device(p.y))
}

impl Render for View {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        let trace = self.0.clone();
        let clicks = trace.clone();
        let drops = trace.clone();
        div()
            .id("chrome")
            .size_full()
            .window_control_area(gpui::WindowControlArea::Drag)
            .on_click(move |_, _, _| clicks.clicks.set(clicks.clicks.get() + 1))
            .on_drag((), |_, _, _, cx| cx.new(|_| Empty))
            .on_drop(move |_: &(), _, _| drops.drops.set(drops.drops.get() + 1))
            .child(canvas(
                |_, _, _| (),
                move |_, _, w, _| {
                    let down = trace.clone();
                    w.on_mouse_event(move |e: &MouseDownEvent, phase, w, cx| {
                        if phase.capture() {
                            let (x, y) = physical(e.position, w);
                            down.events.borrow_mut().push(Event::Down(
                                e.button,
                                e.first_mouse,
                                x,
                                y,
                            ));
                            if down.handle.get() {
                                cx.stop_propagation();
                            }
                            if let Some(other) = down.transfer.take() {
                                down.owner_at_down.set(owner());
                                // SAFETY: Both HWNDs belong to this test thread.
                                unsafe { SetCapture(other) };
                                if let Some(original) = down.replacement.take() {
                                    // SAFETY: Re-press on our original HWND before its callback returns.
                                    unsafe {
                                        SendMessageW(
                                            original,
                                            WM_LBUTTONDOWN,
                                            Some(WPARAM(1)),
                                            Some(packed(40, 40)),
                                        )
                                    };
                                }
                            }
                        }
                    });
                    let movement = trace.clone();
                    w.on_mouse_event(move |e: &MouseMoveEvent, phase, w, _| {
                        if phase.capture() {
                            let (x, y) = physical(e.position, w);
                            movement
                                .events
                                .borrow_mut()
                                .push(Event::Move(e.pressed_button, x, y));
                        }
                    });
                    let up = trace.clone();
                    w.on_mouse_event(move |e: &MouseUpEvent, phase, w, _| {
                        if phase.capture() {
                            let (x, y) = physical(e.position, w);
                            up.events.borrow_mut().push(Event::Up(e.button, x, y));
                        }
                    });
                    w.on_mouse_event(move |_: &MouseCaptureLostEvent, phase, _, _| {
                        if phase.capture() {
                            trace.events.borrow_mut().push(Event::Lost);
                        }
                    });
                },
            ))
    }
}

struct Pair {
    a: HWND,
    b: HWND,
    trace: Rc<Trace>,
}

fn owner() -> HWND {
    // SAFETY: Query only this test thread's capture.
    unsafe { GetCapture() }
}

fn packed(x: i32, y: i32) -> LPARAM {
    LPARAM(((x as u16 as u32) | ((y as u16 as u32) << 16)) as isize)
}

impl Pair {
    fn screen(&self, x: i32, y: i32) -> Result<LPARAM> {
        let mut p = POINT { x, y };
        // SAFETY: A is live, and p is writable for the conversion.
        unsafe { ClientToScreen(self.a, &mut p) }.ok()?;
        Ok(packed(p.x, p.y))
    }

    fn send(&self, msg: u32, flags: u32, pos: LPARAM) {
        // SAFETY: Send scalar messages only to our disposable HWND on its UI thread.
        unsafe { SendMessageW(self.a, msg, Some(WPARAM(flags as usize)), Some(pos)) };
        eprintln!(
            "msg={msg:#x} flags={flags} capture={:?} events={:?}",
            owner(),
            self.trace.events.borrow()
        );
    }

    fn no_action(&self) -> Result<()> {
        eprintln!(
            "clicks={} drops={} commands={:?}",
            self.trace.clicks.get(),
            self.trace.drops.get(),
            COMMANDS.with_borrow(Clone::clone)
        );
        ensure!(self.trace.clicks.get() == 0 && self.trace.drops.get() == 0);
        Ok(())
    }
}

async fn drain(cx: &mut AsyncWindowContext) {
    for _ in 0..4 {
        cx.spawn(async |_| ()).await;
    }
}

fn probe(
    native: bool,
    run: impl AsyncFnOnce(&mut AsyncWindowContext, Pair) -> Result<()> + 'static,
) -> Result<()> {
    let _desktop = private_desktop()?;
    inspect_window_on(
        Rc::new(WindowsPlatform::for_window_tests()?),
        WindowBounds::Windowed,
        None,
        async move |cx, b, _| {
            let trace = Rc::new(Trace::default());
            let handle = cx
                .open_window(
                    WindowOptions {
                        show: false,
                        focus: false,
                        titlebar: native.then(TitlebarOptions::default),
                        ..Default::default()
                    },
                    {
                        let trace = trace.clone();
                        move |_, cx| cx.new(|_| View(trace))
                    },
                )
                .await?;
            let a = cx.update_window(handle.into(), |_, w, cx| {
                w.draw(cx).clear(cx);
                window_hwnd(w)
            })?;
            ensure!(a != b && owner().is_invalid());
            for hwnd in [a, b] {
                // SAFETY: Both windows are live and local; the static subclass borrows no state.
                unsafe {
                    ensure!(!IsWindowVisible(hwnd).as_bool() && GetForegroundWindow() != hwnd);
                    SetWindowSubclass(hwnd, Some(record), 1, 0).ok()?;
                }
            }
            eprintln!("A={a:?} B={b:?} native_title={native}");
            let result = run(cx, Pair { a, b, trace }).await;
            if [a, b].contains(&owner()) {
                // SAFETY: The remaining capture belongs to this test.
                unsafe { ReleaseCapture()? };
            }
            result
        },
    )?
}

#[test]
fn chord_across_nonclient() -> Result<()> {
    probe(false, async |_, p| {
        use MouseButton::{Left, Middle};
        let mut outside = POINT { x: -17, y: -23 };
        // SAFETY: Convert a negative screen position using our live HWND.
        unsafe { ScreenToClient(p.a, &mut outside) }.ok()?;
        let (x, y) = (outside.x, outside.y);
        let pos = packed(-17, -23);
        p.send(WM_LBUTTONDOWN, 1, packed(24, 24));
        p.send(WM_MBUTTONDOWN, 17, packed(24, 24));
        ensure!(owner() == p.a);
        p.send(WM_NCMOUSEMOVE, HTCAPTION, pos);
        p.send(WM_NCLBUTTONUP, HTCAPTION, pos);
        ensure!(owner() == p.a);
        p.send(WM_NCMOUSEMOVE, HTCAPTION, pos);
        p.send(WM_NCMBUTTONUP, HTCAPTION, pos);
        ensure!(owner().is_invalid());
        p.no_action()?;
        ensure!(
            *p.trace.events.borrow()
                == [
                    Event::Down(Left, false, 24, 24),
                    Event::Down(Middle, false, 24, 24),
                    Event::Move(Some(Left), x, y),
                    Event::Up(Left, x, y),
                    Event::Move(Some(Middle), x, y),
                    Event::Up(Middle, x, y)
                ]
        );
        Ok(())
    })
}

fn drag_hit(p: &Pair) -> Result<()> {
    p.send(WM_MOUSEMOVE, 0, packed(30, 30));
    let pos = p.screen(30, 30)?;
    // SAFETY: Synchronous scalar hit test on the fixture's own HWND.
    let hit = unsafe { SendMessageW(p.a, WM_NCHITTEST, None, Some(pos)) };
    eprintln!("WM_NCHITTEST inside={hit:?}");
    ensure!(hit.0 == HTCAPTION as isize);
    p.trace.events.borrow_mut().clear();
    Ok(())
}

fn handled_chrome(hit: u32, cancel: Option<bool>) -> Result<()> {
    probe(false, async move |cx, p| {
        if hit == HTCAPTION {
            drag_hit(&p)?;
        }
        p.trace.handle.set(true);
        p.send(WM_NCLBUTTONDOWN, hit, p.screen(30, 30)?);
        let captured = owner() == p.a;
        if let Some(transfer) = cancel {
            if transfer {
                // SAFETY: B is the test's other live HWND on this thread.
                unsafe { SetCapture(p.b) };
                ensure!(owner() == p.b);
            } else {
                p.send(WM_CANCELMODE, 0, LPARAM(0));
                ensure!(owner().is_invalid());
            }
            drain(cx).await;
            eprintln!("after cancellation: {:?}", p.trace.events.borrow());
            p.no_action()?;
            ensure!(
                *p.trace.events.borrow()
                    == [Event::Down(MouseButton::Left, false, 30, 30), Event::Lost]
            );
        } else {
            p.send(WM_NCLBUTTONUP, HTCLIENT, p.screen(-11, -9)?);
            ensure!(owner().is_invalid());
            p.no_action()?;
            ensure!(
                *p.trace.events.borrow()
                    == [
                        Event::Down(MouseButton::Left, false, 30, 30),
                        Event::Up(MouseButton::Left, -11, -9)
                    ]
            );
        }
        ensure!(captured, "app-handled down did not acquire capture");
        Ok(())
    })
}

#[test]
fn handled_caption_button() -> Result<()> {
    handled_chrome(HTCLOSE, None)
}
#[test]
fn handled_drag_region() -> Result<()> {
    handled_chrome(HTCAPTION, None)
}
#[test]
fn handled_drag_transfer() -> Result<()> {
    handled_chrome(HTCAPTION, Some(true))
}
#[test]
fn handled_drag_cancel() -> Result<()> {
    handled_chrome(HTCAPTION, Some(false))
}

fn outside_hit(p: &Pair, hit: u32) -> Result<LPARAM> {
    let mut rect = RECT::default();
    // SAFETY: The test owns the live window and the rectangle is writable.
    unsafe { GetWindowRect(p.a, &mut rect)? };
    for y in rect.top..rect.bottom {
        let mut point = POINT {
            x: (rect.left + rect.right) / 2,
            y,
        };
        let pos = packed(point.x, point.y);
        // SAFETY: Both calls use our own HWND, writable local POINT and scalar coordinates.
        let actual = unsafe {
            ScreenToClient(p.a, &mut point).ok()?;
            if point.y >= 0 {
                break;
            }
            SendMessageW(p.a, WM_NCHITTEST, None, Some(pos))
        };
        if actual.0 == hit as isize {
            eprintln!("WM_NCHITTEST outside={hit} client={point:?}");
            return Ok(pos);
        }
    }
    anyhow::bail!("no outside hit {hit} on this desktop")
}

fn native_gesture(native: bool, hit: u32, command: u32) -> Result<()> {
    probe(native, async move |cx, p| {
        let pos = outside_hit(&p, hit)?;
        p.send(WM_NCLBUTTONDOWN, hit, pos);
        drain(cx).await;
        p.no_action()?;
        ensure!(owner().is_invalid());
        ensure!(
            COMMANDS.with_borrow(|commands| commands.contains(&command)),
            "native command not observed"
        );
        ensure!(
            p.trace.events.borrow().is_empty(),
            "native operation left a GPUI press"
        );
        Ok(())
    })
}

#[test]
fn native_title_move() -> Result<()> {
    native_gesture(true, HTCAPTION, SC_MOVE)
}
#[test]
fn native_resize() -> Result<()> {
    native_gesture(true, HTTOP, SC_SIZE)
}
#[test]
fn custom_outside_resize() -> Result<()> {
    native_gesture(false, HTTOP, SC_SIZE)
}

#[test]
fn handled_close_transfer() -> Result<()> {
    handled_chrome(HTCLOSE, Some(true))
}
#[test]
fn handled_close_cancel() -> Result<()> {
    handled_chrome(HTCLOSE, Some(false))
}
#[test]
fn declined_inside_drag() -> Result<()> {
    probe(false, async |cx, p| {
        drag_hit(&p)?;
        p.send(WM_NCLBUTTONDOWN, HTCAPTION, p.screen(30, 30)?);
        drain(cx).await;
        eprintln!("before any later up: {:?}", p.trace.events.borrow());
        ensure!(COMMANDS.with_borrow(|v| v.contains(&SC_MOVE)) && owner().is_invalid());
        p.send(WM_LBUTTONUP, 0, packed(30, 30));
        p.no_action()?;
        ensure!(p.trace.events.borrow().contains(&Event::Lost));
        Ok(())
    })
}

#[test]
fn outside_must_not_be_claimed() -> Result<()> {
    probe(false, async |_, p| {
        p.trace.handle.set(true);
        p.send(WM_NCLBUTTONDOWN, HTTOP, outside_hit(&p, HTTOP)?);
        p.no_action()?;
        ensure!(COMMANDS.with_borrow(|v| v.contains(&SC_SIZE)) && owner().is_invalid());
        ensure!(p.trace.events.borrow().is_empty());
        Ok(())
    })
}

#[test]
fn cancelled_client_drag() -> Result<()> {
    probe(false, async |cx, p| {
        p.send(WM_LBUTTONDOWN, 1, packed(30, 30));
        p.send(WM_MOUSEMOVE, 1, packed(60, 60));
        ensure!(owner() == p.a);
        // SAFETY: Transfer between the two test-owned windows on this thread.
        unsafe { SetCapture(p.b) };
        ensure!(owner() == p.b);
        drain(cx).await;
        ensure!(p.trace.events.borrow().last() == Some(&Event::Lost));
        p.send(WM_NCLBUTTONUP, HTCAPTION, p.screen(60, 60)?);
        ensure!(owner() == p.b);
        p.no_action()
    })
}

#[test]
fn client_click_and_drop_control() -> Result<()> {
    probe(false, async |_, p| {
        p.send(WM_LBUTTONDOWN, 1, packed(30, 30));
        p.send(WM_LBUTTONUP, 0, packed(30, 30));
        p.send(WM_LBUTTONDOWN, 1, packed(60, 60));
        p.send(WM_MOUSEMOVE, 1, packed(85, 85));
        p.send(WM_LBUTTONUP, 0, packed(85, 85));
        eprintln!(
            "clicks={} drops={}",
            p.trace.clicks.get(),
            p.trace.drops.get()
        );
        ensure!(p.trace.clicks.get() == 1 && p.trace.drops.get() == 1);
        Ok(())
    })
}

#[test]
fn replacement_press_survives_original_decline() -> Result<()> {
    probe(false, async |cx, p| {
        drag_hit(&p)?;
        p.trace.transfer.set(Some(p.b));
        p.trace.replacement.set(Some(p.a));
        p.send(WM_NCLBUTTONDOWN, HTCAPTION, p.screen(30, 30)?);
        drain(cx).await;
        ensure!(owner() == p.a && COMMANDS.with_borrow(Vec::is_empty));
        ensure!(
            *p.trace.events.borrow()
                == [Event::Down(MouseButton::Left, false, 30, 30), Event::Lost]
        );
        p.send(WM_LBUTTONUP, 0, packed(40, 40));
        ensure!(owner().is_invalid());
        p.no_action()
    })
}

#[test]
fn captured_right_release_requests_menu() -> Result<()> {
    use crate::messages::WM_GPUI_SHOW_WINDOW_MENU;
    probe(false, async |_, p| {
        drag_hit(&p)?;
        p.send(WM_NCRBUTTONDOWN, HTCAPTION, p.screen(30, 30)?);
        ensure!(owner() == p.a);
        p.send(WM_RBUTTONUP, 0, packed(32, 32));
        let mut msg = MSG::default();
        // SAFETY: Remove the posted request before the UI thread can open a menu.
        unsafe {
            ensure!(
                PeekMessageW(
                    &mut msg,
                    Some(p.a),
                    WM_GPUI_SHOW_WINDOW_MENU,
                    WM_GPUI_SHOW_WINDOW_MENU,
                    PM_REMOVE
                )
                .as_bool()
            );
        }
        ensure!(msg.lParam == p.screen(32, 32)? && owner().is_invalid());
        Ok(())
    })
}

#[test]
fn transfer_during_offered_down() -> Result<()> {
    probe(false, async |cx, p| {
        drag_hit(&p)?;
        p.trace.transfer.set(Some(p.b));
        p.send(WM_NCLBUTTONDOWN, HTCAPTION, p.screen(30, 30)?);
        drain(cx).await;
        p.no_action()?;
        ensure!(p.trace.owner_at_down.get() == p.a && owner() == p.b);
        ensure!(COMMANDS.with_borrow(Vec::is_empty));
        ensure!(
            *p.trace.events.borrow()
                == [Event::Down(MouseButton::Left, false, 30, 30), Event::Lost]
        );
        Ok(())
    })
}

#[test]
fn native_resize_consumes_first_click() -> Result<()> {
    probe(true, async |_, p| {
        let pos = outside_hit(&p, HTTOP)?;
        // SAFETY: Avoid an extra activation from DefWindowProc on the hidden test window.
        unsafe {
            let _ = EnableWindow(p.a, false);
        }
        p.send(WM_ACTIVATE, WA_CLICKACTIVE, LPARAM(0));
        p.send(WM_NCLBUTTONDOWN, HTTOP, pos);
        p.send(WM_NCLBUTTONUP, HTTOP, pos);
        p.send(WM_LBUTTONDOWN, 1, packed(30, 30));
        p.send(WM_LBUTTONUP, 0, packed(30, 30));
        ensure!(
            *p.trace.events.borrow()
                == [
                    Event::Down(MouseButton::Left, false, 30, 30),
                    Event::Up(MouseButton::Left, 30, 30)
                ]
        );
        Ok(())
    })
}

#[test]
fn native_double_click_stays_native() -> Result<()> {
    probe(true, async |_, p| {
        let pos = outside_hit(&p, HTCAPTION)?;
        p.send(WM_NCLBUTTONDBLCLK, HTCAPTION, pos);
        p.send(WM_NCLBUTTONUP, HTCAPTION, pos);
        p.no_action()?;
        ensure!(COMMANDS.with_borrow(|v| v.contains(&SC_MAXIMIZE)));
        ensure!(p.trace.events.borrow().is_empty());
        Ok(())
    })
}

#[test]
fn ordinary_close_button() -> Result<()> {
    probe(false, async |_, p| {
        let pos = p.screen(40, 20)?;
        // SAFETY: Prevent a second focus-driven WM_ACTIVATE on the hidden test target.
        unsafe {
            let _ = EnableWindow(p.a, false);
        }
        p.send(WM_ACTIVATE, WA_CLICKACTIVE, LPARAM(0));
        p.send(WM_NCLBUTTONDOWN, HTCLOSE, pos);
        ensure!(owner() == p.a);
        p.send(WM_NCLBUTTONUP, HTCLOSE, pos);
        ensure!(owner().is_invalid());
        let mut msg = MSG::default();
        // SAFETY: Remove only this test window's posted close, never dispatch it.
        unsafe {
            ensure!(PeekMessageW(&mut msg, Some(p.a), WM_CLOSE, WM_CLOSE, PM_REMOVE).as_bool());
            ensure!(!PeekMessageW(&mut msg, Some(p.a), WM_CLOSE, WM_CLOSE, PM_REMOVE).as_bool());
        }
        ensure!(
            *p.trace.events.borrow()
                == [
                    Event::Down(MouseButton::Left, true, 40, 20),
                    Event::Up(MouseButton::Left, 40, 20)
                ]
        );
        Ok(())
    })
}
