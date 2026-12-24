//! Windows-only regression for the real native child paint path. Run the
//! ignored test in a desktop session in separate processes with
//! GPUI_DISABLE_DIRECT_COMPOSITION=0 and =1.
use super::{DrawCoordinator, validate_parent_frame};
use crate::WindowsPlatform;
use anyhow::{Context as _, Result, ensure};
use gpui::{
    Application, Bounds, Context, QuitMode, Render, Window, WindowBounds, WindowHandle,
    WindowOptions, div, prelude::*, px, rgb, size,
};
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::{Duration, Instant},
};
use windows::{
    Win32::{
        Foundation::*, Graphics::Gdi::*, System::LibraryLoader::GetModuleHandleW,
        UI::WindowsAndMessaging::*,
    },
    core::w,
};

const GREEN: COLORREF = COLORREF(0x0000ff00);
const RED: COLORREF = COLORREF(0x000000ff);
const BLUE: COLORREF = COLORREF(0x00ff0000);

#[derive(Default)]
struct PaintProbe {
    paints: usize,
    nested_paints: usize,
    color: COLORREF,
    coordinator: Option<Rc<DrawCoordinator>>,
}

thread_local! {
    static PROBE: RefCell<PaintProbe> = RefCell::new(PaintProbe::default());
}

unsafe extern "system" fn child_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    unsafe {
        if msg != WM_PAINT {
            return DefWindowProcW(hwnd, msg, wparam, lparam);
        }
        let dirty = GetUpdateRect(hwnd, None, false).as_bool();
        let color = PROBE.with(|probe| {
            let mut probe = probe.borrow_mut();
            if dirty {
                probe.paints += 1;
                if probe
                    .coordinator
                    .as_ref()
                    .is_some_and(|coordinator| coordinator.drawing.get())
                {
                    probe.nested_paints += 1;
                }
            }
            probe.color
        });
        let mut ps = PAINTSTRUCT::default();
        let dc = BeginPaint(hwnd, &mut ps);
        let brush = CreateSolidBrush(color);
        let _ = FillRect(dc, &ps.rcPaint, brush);
        let _ = DeleteObject(brush.into());
        let _ = EndPaint(hwnd, &ps);
        LRESULT(0)
    }
}

fn child_window(parent: HWND) -> Result<HWND> {
    unsafe {
        let instance: HINSTANCE = GetModuleHandleW(None)?.into();
        let class = WNDCLASSW {
            lpfnWndProc: Some(child_proc),
            hInstance: instance,
            lpszClassName: w!("GPUI Native Child Paint Regression"),
            ..Default::default()
        };
        ensure!(RegisterClassW(&class) != 0, "RegisterClassW failed");
        Ok(CreateWindowExW(
            WINDOW_EX_STYLE(0),
            class.lpszClassName,
            None,
            WS_CHILD | WS_VISIBLE,
            32,
            32,
            96,
            72,
            Some(parent),
            None,
            Some(instance),
            None,
        )?)
    }
}

fn paint_count() -> usize {
    PROBE.with(|probe| probe.borrow().paints)
}

fn screen_pixel(hwnd: HWND, x: i32, y: i32) -> Result<COLORREF> {
    unsafe {
        let mut position = POINT { x, y };
        ClientToScreen(hwnd, &mut position).ok()?;
        let dc = GetDC(None);
        ensure!(!dc.is_invalid(), "GetDC desktop failed");
        let pixel = GetPixel(dc, position.x, position.y);
        let _ = ReleaseDC(None, dc);
        ensure!(pixel.0 != u32::MAX, "GetPixel desktop failed");
        Ok(pixel)
    }
}

struct Parent;
impl Render for Parent {
    fn render(&mut self, window: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        // Real recurring GPUI presentations, not a synthetic parent paint pump.
        window.request_animation_frame();
        div().size_full().bg(rgb(0xff0000))
    }
}

async fn wait_for(cx: &gpui::AsyncApp, condition: impl Fn() -> bool, label: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(4);
    while !condition() {
        ensure!(Instant::now() < deadline, "timed out: {label}");
        cx.background_executor()
            .timer(Duration::from_millis(25))
            .await;
    }
    Ok(())
}

async fn dirty_during_frame(
    cx: &mut gpui::AsyncApp,
    handle: WindowHandle<Parent>,
    child: HWND,
    clip: bool,
) -> Result<usize> {
    let result = Rc::new(Cell::new(None));
    handle.update(cx, |_, window, _| {
        let result = result.clone();
        window.on_next_frame(move |window, _| {
            let mut operation = || -> Result<usize> {
                if clip {
                    unsafe {
                        // Move and clip without forcing any synchronous paint.
                        SetWindowPos(
                            child,
                            None,
                            52,
                            48,
                            0,
                            0,
                            SWP_NOSIZE | SWP_NOZORDER | SWP_NOACTIVATE | SWP_NOREDRAW,
                        )?;
                        let region = CreateRectRgn(0, 0, 48, 72);
                        ensure!(!region.is_invalid(), "CreateRectRgn failed");
                        if SetWindowRgn(child, Some(region), false) == 0 {
                            let _ = DeleteObject(region.into());
                            anyhow::bail!("SetWindowRgn failed");
                        }
                        let mut bounds = RECT::default();
                        ensure!(
                            GetWindowRgnBox(child, &mut bounds) == SIMPLEREGION,
                            "expected clip"
                        );
                        ensure!(
                            (bounds.left, bounds.top, bounds.right, bounds.bottom)
                                == (0, 0, 48, 72)
                        );
                    }
                }
                PROBE.with(|probe| probe.borrow_mut().color = if clip { GREEN } else { BLUE });
                let before = paint_count();
                unsafe {
                    InvalidateRect(Some(child), None, false).ok()?;
                    ensure!(
                        GetUpdateRect(child, None, false).as_bool(),
                        "child never became dirty"
                    );
                }
                window.refresh();
                Ok(before)
            };
            result.set(Some(operation()));
        });
    })?;
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if let Some(result) = result.take() {
            return result;
        }
        ensure!(Instant::now() < deadline, "GPUI did not deliver a frame");
        cx.background_executor()
            .timer(Duration::from_millis(25))
            .await;
    }
}

async fn run_probe(
    cx: &mut gpui::AsyncApp,
    handle: WindowHandle<Parent>,
    platform: Rc<WindowsPlatform>,
    disable_composition: bool,
) -> Result<()> {
    let parent = handle.update(cx, |_, window, _| -> Result<HWND> {
        let RawWindowHandle::Win32(raw) = HasWindowHandle::window_handle(window)
            .map_err(|error| anyhow::anyhow!("native window handle unavailable: {error:?}"))?
            .as_raw()
        else {
            anyhow::bail!("not a Win32 window");
        };
        Ok(HWND(raw.hwnd.get() as *mut _))
    })??;
    let inner = platform
        .window_from_hwnd(parent)
        .context("missing native parent")?;
    ensure!(
        inner.state.renderer.borrow().uses_direct_composition() != disable_composition,
        "requested renderer mode was not selected"
    );
    PROBE.with(|probe| {
        *probe.borrow_mut() = PaintProbe {
            color: GREEN,
            coordinator: Some(inner.state.draw_coordinator.clone()),
            ..Default::default()
        };
    });
    drop(inner);
    unsafe {
        SetWindowPos(
            parent,
            Some(HWND_TOPMOST),
            0,
            0,
            0,
            0,
            SWP_NOMOVE | SWP_NOSIZE | SWP_NOACTIVATE,
        )?;
    }
    let child = child_window(parent)?;
    // Verify that the helper preserves a real pending region before the owner's
    // message loop resumes. This is the immediate, no-timing oracle.
    unsafe {
        InvalidateRect(Some(parent), None, false).ok()?;
        InvalidateRect(Some(child), None, false).ok()?;
        validate_parent_frame(parent);
        ensure!(
            !GetUpdateRect(parent, None, false).as_bool(),
            "parent stayed dirty"
        );
        ensure!(
            GetUpdateRect(child, None, false).as_bool(),
            "child update region was erased"
        );
    }
    wait_for(
        cx,
        || paint_count() > 0,
        "initial asynchronous native child paint",
    )
    .await?;
    wait_for(
        cx,
        || unsafe { !GetUpdateRect(child, None, false).as_bool() },
        "initial child update settled",
    )
    .await?;
    cx.background_executor()
        .timer(Duration::from_millis(150))
        .await;

    for clip in [false, true] {
        let before = dirty_during_frame(cx, handle, child, clip).await?;
        wait_for(
            cx,
            || paint_count() > before,
            "native child paint after GPUI frame",
        )
        .await?;
        wait_for(
            cx,
            || {
                let expected = if clip { GREEN } else { BLUE };
                screen_pixel(child, 16, 16).is_ok_and(|pixel| pixel == expected)
                    && screen_pixel(child, 72, 16)
                        .is_ok_and(|pixel| pixel == if clip { RED } else { BLUE })
            },
            "desktop child/parent pixel split",
        )
        .await?;
        let settled = paint_count();
        // Additional GPUI presentations must not force a storm of child paints.
        cx.background_executor()
            .timer(Duration::from_millis(300))
            .await;
        ensure!(
            paint_count() == settled,
            "clean child was repainted on parent frames"
        );
        ensure!(
            unsafe { !GetUpdateRect(child, None, false).as_bool() },
            "child update did not settle"
        );
        println!(
            "async child repaint: clip={clip}, paints={}, DComp={}",
            settled - before,
            !disable_composition
        );
    }
    ensure!(
        PROBE.with(|probe| probe.borrow().nested_paints) == 0,
        "child painted inside GPUI draw"
    );
    unsafe { DestroyWindow(child)? };
    Ok(())
}

#[test]
#[ignore = "requires an actual Windows desktop and D3D11; run each DComp mode in a fresh process"]
fn native_child_async_repaint() -> Result<()> {
    let disable_composition = std::env::var("GPUI_DISABLE_DIRECT_COMPOSITION")
        .is_ok_and(|value| value == "true" || value == "1");
    let platform = Rc::new(WindowsPlatform::new(false)?);
    let outcome = Rc::new(Cell::new(None));
    Application::with_platform(platform.clone())
        .with_quit_mode(QuitMode::LastWindowClosed)
        .run({
            let outcome = outcome.clone();
            move |cx| {
                let bounds = Bounds::centered(None, size(px(320.), px(240.)), cx);
                let opening = cx.open_window(
                    WindowOptions {
                        window_bounds: Some(WindowBounds::Windowed(bounds)),
                        ..Default::default()
                    },
                    |_, cx| cx.new(|_| Parent),
                );
                cx.spawn(async move |cx| {
                    let result = match opening.await {
                        Ok(handle) => run_probe(cx, handle, platform, disable_composition).await,
                        Err(error) => Err(error),
                    };
                    outcome.set(Some(result));
                    cx.update(|cx| cx.quit());
                })
                .detach();
            }
        });
    outcome
        .take()
        .context("GPUI exited before proof completed")?
}
