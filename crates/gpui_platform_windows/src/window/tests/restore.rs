use super::window_hwnd;
use crate::{WindowsPlatform, graphics::GraphicsRenderer};
use anyhow::{Context as _, Result, ensure};
use futures::{FutureExt, channel::oneshot};
use gpui::{
    Application, Bounds, Context, QuitMode, Render, Window, WindowBounds, WindowHandle,
    WindowOptions, div, prelude::*, px, rgb, size,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::Duration,
};
use windows::Win32::{
    Foundation::*,
    Graphics::Gdi::*,
    UI::{
        Shell::{DefSubclassProc, SetWindowSubclass},
        WindowsAndMessaging::*,
    },
};

thread_local! {
    static SIZES: RefCell<Vec<(usize, bool, i32, i32)>> = const { RefCell::new(Vec::new()) };
}

unsafe extern "system" fn trace_size(
    hwnd: HWND,
    msg: u32,
    w: WPARAM,
    l: LPARAM,
    _: usize,
    _: usize,
) -> LRESULT {
    // SAFETY: Observe this live test window on its own thread, then forward unchanged.
    unsafe {
        if msg == WM_SIZE {
            let mut rect = RECT::default();
            if GetClientRect(hwnd, &mut rect).is_ok() {
                SIZES.with_borrow_mut(|sizes| {
                    sizes.push((w.0, IsIconic(hwnd).as_bool(), rect.right, rect.bottom))
                });
            }
        }
        DefSubclassProc(hwnd, msg, w, l)
    }
}

struct Markers;

impl Render for Markers {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        div().size_full().bg(rgb(0x00ff00)).child(
            div()
                .absolute()
                .bottom_0()
                .right_0()
                .size(px(36.))
                .bg(rgb(0xff00ff)),
        )
    }
}

fn client(hwnd: HWND) -> Result<(i32, i32)> {
    let mut rect = RECT::default();
    // SAFETY: The test keeps this HWND alive and rect is writable.
    unsafe {
        ensure!(
            GetForegroundWindow() != hwnd,
            "test window became foreground"
        );
        ensure!(!IsIconic(hwnd).as_bool() && IsWindowVisible(hwnd).as_bool());
        GetClientRect(hwnd, &mut rect)?;
    }
    ensure!(rect.right > 48 && rect.bottom > 48);
    Ok((rect.right, rect.bottom))
}

fn pixels(hwnd: HWND, (width, height): (i32, i32)) -> Result<[COLORREF; 2]> {
    // SAFETY: Only sample points belonging to our visible window. Release the desktop DC here.
    unsafe {
        let mut origin = POINT::default();
        ClientToScreen(hwnd, &mut origin).ok()?;
        let points = [
            POINT {
                x: origin.x + 24,
                y: origin.y + 24,
            },
            POINT {
                x: origin.x + width - 16,
                y: origin.y + height - 16,
            },
        ];
        ensure!(
            points.iter().all(|p| WindowFromPoint(*p) == hwnd),
            "sample occluded"
        );
        let dc = GetDC(None);
        ensure!(!dc.is_invalid());
        let colors = points.map(|p| GetPixel(dc, p.x, p.y));
        let _ = ReleaseDC(None, dc);
        ensure!(
            colors.iter().all(|c| c.0 != u32::MAX),
            "desktop read failed"
        );
        Ok(colors)
    }
}

async fn frame<V: Render + 'static>(
    cx: &mut gpui::AsyncApp,
    handle: WindowHandle<V>,
    label: &str,
) -> Result<()> {
    let (send, receive) = oneshot::channel();
    handle.update(cx, |_, window, _| {
        window.refresh();
        window.on_next_frame(move |_, _| {
            let _ = send.send(());
        });
    })?;
    futures::select! {
        result = receive.fuse() => Ok(result?),
        _ = cx.background_executor().timer(Duration::from_secs(4)).fuse() =>
            anyhow::bail!("{label}: fresh GPUI frame not delivered"),
    }
}

#[derive(Debug, PartialEq)]
struct Geometry {
    frame: Bounds<gpui::DevicePixels>,
    viewport: gpui::Size<gpui::DevicePixels>,
    client: (i32, i32),
}

fn geometry(window: &Window) -> Geometry {
    let scale = window.scale_factor();
    let mut rect = RECT::default();
    // SAFETY: The root and first draw run on the owner thread before the HWND is shown.
    unsafe { GetClientRect(window_hwnd(window), &mut rect) }.unwrap();
    Geometry {
        frame: window.bounds().to_device_pixels(scale),
        viewport: window.viewport_size().to_device_pixels(scale),
        client: (rect.right, rect.bottom),
    }
}

struct InitialView(Geometry, Option<Geometry>);

impl Render for InitialView {
    fn render(&mut self, window: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        self.1.get_or_insert_with(|| geometry(window));
        div().size_full()
    }
}

#[test]
#[ignore = "requires a Windows desktop and D3D11; run in a separate process"]
fn initial_client_size() -> Result<()> {
    let _desktop = WindowsPlatform::lock_desktop_for_test();
    let platform = Rc::new(WindowsPlatform::new(false)?);
    let outcome = Rc::new(Cell::new(None));
    Application::with_platform(platform.clone())
        .with_quit_mode(QuitMode::Explicit)
        .run({
            let outcome = outcome.clone();
            move |cx| {
                cx.spawn(async move |cx| {
                    outcome.set(Some(check_initial_sizes(cx, platform).await));
                    cx.update(|cx| cx.quit());
                })
                .detach();
            }
        });
    outcome.take().context("GPUI exited before observation")?
}

async fn check_initial_sizes(cx: &mut gpui::AsyncApp, platform: Rc<WindowsPlatform>) -> Result<()> {
    let failed = cx
        .update(|cx| {
            cx.open_window_with_client_size(
                WindowOptions {
                    focus: false,
                    ..Default::default()
                },
                size(px(f32::MAX), px(560.)),
                |_, _| -> gpui::Entity<InitialView> { panic!("unexpected root on sizing failure") },
            )
        })
        .await;
    ensure!(failed.is_err() && cx.update(|cx| cx.windows().is_empty()));
    let mut failures = Vec::new();
    for (label, width, height, custom, opt_in, minimum) in [
        ("outer", 840., 560., false, false, None),
        ("normal", 1280., 800., false, true, None),
        ("positioned", 840., 560., false, true, None),
        ("custom", 840., 560., true, true, None),
        (
            "minimum",
            400.,
            300.,
            false,
            true,
            Some(size(px(480.), px(360.))),
        ),
    ] {
        let requested = size(px(width), px(height));
        let bounds = Bounds::new(gpui::point(px(47.), px(53.)), requested);
        let options = WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(bounds)),
            titlebar: (!custom).then(gpui::TitlebarOptions::default),
            window_min_size: minimum,
            focus: false,
            ..Default::default()
        };
        let build = move |window: &mut Window, cx: &mut gpui::App| {
            cx.new(|_| InitialView(geometry(window), None))
        };
        let handle = cx
            .update(|cx| {
                if opt_in {
                    cx.open_window_with_client_size(options, requested, build)
                } else {
                    cx.open_window(options, build)
                }
            })
            .await?;
        let (hwnd, scale) = handle.update(cx, |_, w, _| (window_hwnd(w), w.scale_factor()))?;
        let inner = platform.window_for_test(hwnd).context("missing HWND")?;
        ensure!(matches!(
            *inner.state.renderer.borrow(),
            GraphicsRenderer::D3D11(_)
        ));
        let expected = bounds.to_device_pixels(scale);
        let expected_client = minimum.unwrap_or(requested).to_device_pixels(scale);
        for phase in ["stable", "restore1", "restore2"] {
            if phase != "stable" {
                // SAFETY: Only minimize and restore our own nonactivating HWND.
                unsafe {
                    let _ = ShowWindow(hwnd, SW_SHOWMINNOACTIVE);
                    ensure!(IsIconic(hwnd).as_bool());
                    let _ = ShowWindow(hwnd, SW_SHOWNOACTIVATE);
                }
            }
            frame(cx, handle, phase).await?;
            ensure!(
                client(hwnd)?
                    == (
                        inner.state.client_size.get().width.0,
                        inner.state.client_size.get().height.0
                    )
            );
            let ok = handle.update(cx, |view, w, _| {
                let now = geometry(w);
                eprintln!(
                    "{label} {phase} scale={scale} root={:?} first={:?} now={now:?}",
                    view.0, view.1
                );
                view.1.as_ref() == Some(&view.0)
                    && now == view.0
                    && now.frame.origin == expected.origin
                    && now.client == (now.viewport.width.0, now.viewport.height.0)
                    && if opt_in {
                        now.viewport == expected_client
                    } else {
                        now.frame.size == expected.size
                    }
            })?;
            if !ok {
                failures.push((label, phase));
            }
        }
        handle.update(cx, |_, w, _| w.remove_window())?;
    }
    ensure!(failures.is_empty(), "geometry mismatch: {failures:?}");
    Ok(())
}

async fn check_scene(
    cx: &mut gpui::AsyncApp,
    handle: WindowHandle<Markers>,
    hwnd: HWND,
    label: &str,
) -> Result<(i32, i32)> {
    frame(cx, handle, label).await?;
    let extent = client(hwnd)?;
    let layout = handle.update(cx, |_, window, _| {
        let size = window
            .viewport_size()
            .to_device_pixels(window.scale_factor());
        (size.width.0, size.height.0)
    })?;
    eprintln!("{label}: fresh frame delivered; client={extent:?} layout={layout:?}");
    ensure!(layout == extent);
    let mut colors = pixels(hwnd, extent)?;
    let expected = [COLORREF(0x00ff00), COLORREF(0xff00ff)];
    for _ in 0..30 {
        if colors == expected {
            break;
        }
        frame(cx, handle, label).await?;
        colors = pixels(hwnd, extent)?;
    }
    eprintln!("{label}: desktop interior/edge={colors:?} expected={expected:?}");
    #[cfg(feature = "test-support")]
    {
        // Read the window's existing D3D11 target; do not create or resize a surface.
        let image = handle.update(cx, |_, window, _| window.render_to_image())??;
        let target = (image.size().width.0, image.size().height.0);
        eprintln!("{label}: D3D11 target={target:?}");
        ensure!(target == extent, "{label}: stale D3D11 target");
        let index = ((target.1 - 16) * target.0 + target.0 - 16) as usize;
        ensure!(image.pixels()[index] == [255, 0, 255, 255]);
    }
    ensure!(colors == expected, "{label}: desktop markers not presented");
    Ok(extent)
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Ordinary,
    Duplicate,
    Changed,
}

async fn exercise(
    cx: &mut gpui::AsyncApp,
    handle: WindowHandle<Markers>,
    platform: Rc<WindowsPlatform>,
    case: Case,
) -> Result<()> {
    let hwnd = handle.update(cx, |_, window, _| window_hwnd(window))?;
    let inner = platform.window_for_test(hwnd).context("missing HWND")?;
    ensure!(matches!(
        *inner.state.renderer.borrow(),
        GraphicsRenderer::D3D11(_)
    ));
    frame(cx, handle, "open").await?;
    let initial = client(hwnd)?;
    // SAFETY: Subclass only our own UI-thread HWND. The static procedure has
    // no borrowed state and remains valid until the window is destroyed.
    unsafe {
        SetWindowSubclass(hwnd, Some(trace_size), 1, 0).ok()?;
        SetWindowPos(
            hwnd,
            Some(HWND_TOPMOST),
            0,
            0,
            0,
            0,
            SWP_NOMOVE | SWP_NOSIZE | SWP_NOACTIVATE,
        )?;
    }
    check_scene(cx, handle, hwnd, "initial").await?;
    if matches!(case, Case::Ordinary) {
        let mut rect = RECT::default();
        // SAFETY: Resize only the live test window, without activating it.
        unsafe {
            GetWindowRect(hwnd, &mut rect)?;
            SetWindowPos(
                hwnd,
                None,
                0,
                0,
                rect.right - rect.left + 64,
                rect.bottom - rect.top + 48,
                SWP_NOMOVE | SWP_NOZORDER | SWP_NOACTIVATE,
            )?;
        }
        ensure!(check_scene(cx, handle, hwnd, "ordinary resize").await? != initial);
    }
    for cycle in 1..=2 {
        let before = client(hwnd)?;
        SIZES.with_borrow_mut(Vec::clear);
        // SAFETY: All placement operations run on the owning thread and use
        // nonactivating commands. Only the duplicate case adds a notification.
        unsafe {
            let _ = ShowWindow(hwnd, SW_SHOWMINNOACTIVE);
            ensure!(IsIconic(hwnd).as_bool() && GetForegroundWindow() != hwnd);
            match case {
                Case::Ordinary => {}
                Case::Duplicate => {
                    eprintln!("injecting one extra SIZE_MINIMIZED while iconic");
                    SendMessageW(hwnd, WM_SIZE, Some(WPARAM(SIZE_MINIMIZED as usize)), None);
                }
                Case::Changed => {
                    let mut placement = inner.state.placement()?;
                    placement.showCmd = SW_SHOWMINNOACTIVE.0 as u32;
                    placement.rcNormalPosition.right += 96;
                    placement.rcNormalPosition.bottom += 72;
                    SetWindowPlacement(hwnd, &placement)?;
                    ensure!(
                        inner.state.placement()?.rcNormalPosition == placement.rcNormalPosition
                    );
                }
            }
            ensure!(IsIconic(hwnd).as_bool());
            let _ = ShowWindow(hwnd, SW_SHOWNOACTIVATE);
        }
        let after = client(hwnd)?;
        eprintln!(
            "{case:?} cycle={cycle} before={before:?} restored={after:?} WM_SIZE(kind,iconic,w,h)={:?}",
            SIZES.with_borrow(Clone::clone)
        );
        ensure!(
            (after != before) == matches!(case, Case::Changed),
            "unexpected restore extent"
        );
        let result = check_scene(cx, handle, hwnd, "restored").await;
        eprintln!(
            "through observation WM_SIZE={:?}",
            SIZES.with_borrow(Clone::clone)
        );
        ensure!(result? == after);
    }
    Ok(())
}

fn run(case: Case) -> Result<()> {
    let _desktop = WindowsPlatform::lock_desktop_for_test();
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
                        focus: false,
                        window_bounds: Some(WindowBounds::Windowed(bounds)),
                        ..Default::default()
                    },
                    |_, cx| cx.new(|_| Markers),
                );
                cx.spawn(async move |cx| {
                    let result = match opening.await {
                        Ok(handle) => exercise(cx, handle, platform, case).await,
                        Err(error) => Err(error),
                    };
                    outcome.set(Some(result));
                    cx.update(|cx| cx.quit());
                })
                .detach();
            }
        });
    outcome.take().context("GPUI exited before observation")?
}

#[test]
#[ignore = "requires a Windows desktop and D3D11; run in a separate process"]
fn ordinary_resize_and_restore() -> Result<()> {
    run(Case::Ordinary)
}

#[test]
#[ignore = "requires a Windows desktop and D3D11; run in a separate process"]
fn duplicate_minimize_delivers_frame() -> Result<()> {
    run(Case::Duplicate)
}

#[test]
#[ignore = "requires a Windows desktop and D3D11; run in a separate process"]
fn changed_placement_resizes_drawable() -> Result<()> {
    run(Case::Changed)
}
