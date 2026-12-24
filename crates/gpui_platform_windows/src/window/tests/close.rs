use super::{inspect_window_on, window_hwnd};
use crate::WindowsPlatform;
use anyhow::{Result, ensure};
use gpui::{AppContext, AsyncWindowContext, Empty, WindowBounds, WindowHandle, WindowOptions};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use windows::Win32::{
    Foundation::*,
    UI::{
        Shell::{DefSubclassProc, SetWindowSubclass},
        WindowsAndMessaging::*,
    },
};

thread_local! {
    static DESTROYED: RefCell<Vec<HWND>> = const { RefCell::new(Vec::new()) };
}

unsafe extern "system" fn observe_destroy(
    hwnd: HWND,
    message: u32,
    w: WPARAM,
    l: LPARAM,
    _: usize,
    _: usize,
) -> LRESULT {
    if message == WM_NCDESTROY {
        DESTROYED.with_borrow_mut(|windows| windows.push(hwnd));
    }
    // SAFETY: Forward the original message to the live subclass chain.
    unsafe { DefSubclassProc(hwnd, message, w, l) }
}

fn request(hwnd: HWND) {
    // SAFETY: Only called for a disposable test window on its owning UI thread.
    unsafe { SendMessageW(hwnd, WM_CLOSE, None, None) };
}

struct Target {
    handle: WindowHandle<Empty>,
    hwnd: HWND,
    decisions: Rc<Cell<usize>>,
    closed: Rc<Cell<usize>>,
}

impl Target {
    async fn open(cx: &mut AsyncWindowContext) -> Result<Self> {
        let handle = cx
            .open_window(
                WindowOptions {
                    show: false,
                    focus: false,
                    ..Default::default()
                },
                |_, cx| cx.new(|_| Empty),
            )
            .await?;
        let closed = Rc::new(Cell::new(0));
        let hwnd = cx.update_window(handle.into(), |_, window, cx| {
            let id = window.window_handle().window_id();
            let count = closed.clone();
            cx.on_window_closed(move |_, removed| {
                if removed == id {
                    count.set(count.get() + 1);
                }
            })
            .detach();
            window_hwnd(window)
        })?;
        // SAFETY: No borrowed data escapes; the static subclass observes this hidden HWND only.
        unsafe {
            ensure!(IsWindow(Some(hwnd)).as_bool() && !IsWindowVisible(hwnd).as_bool());
            ensure!(GetForegroundWindow() != hwnd);
            SetWindowSubclass(hwnd, Some(observe_destroy), 1, 0).ok()?;
        }
        Ok(Self {
            handle,
            hwnd,
            decisions: Rc::default(),
            closed,
        })
    }

    fn veto_once(&self, cx: &mut AsyncWindowContext, nested: bool) -> Result<()> {
        let decisions = self.decisions.clone();
        let hwnd = self.hwnd;
        cx.update_window(self.handle.into(), |_, window, cx| {
            window.on_window_should_close(cx, move |_, _| {
                let first = decisions.get() == 0;
                decisions.set(decisions.get() + 1);
                if first && nested {
                    request(hwnd);
                }
                !first
            });
        })
    }

    async fn check(
        &self,
        cx: &mut AsyncWindowContext,
        decisions: usize,
        alive: bool,
    ) -> Result<()> {
        // Cross the decision, GPUI removal and native destruction turns.
        for _ in 0..4 {
            cx.spawn(async |_| ()).await;
        }
        let gpui = cx.update_window(self.handle.into(), |_, _, _| ()).is_ok();
        // SAFETY: IsWindow accepts a handle whose window may already be destroyed.
        let native = unsafe { IsWindow(Some(self.hwnd)).as_bool() };
        let destroyed =
            DESTROYED.with_borrow(|list| list.iter().filter(|h| **h == self.hwnd).count());
        let closed = self.closed.get();
        eprintln!(
            "{:?}: decisions={} gpui={gpui} native={native} closed={closed} destroyed={destroyed}",
            self.hwnd,
            self.decisions.get()
        );
        ensure!(
            gpui == alive && native == alive,
            "unexpected window lifetime"
        );
        ensure!(self.decisions.get() == decisions, "unexpected veto count");
        ensure!(closed == usize::from(!alive) && destroyed == closed);
        Ok(())
    }
}

fn probe(
    test: impl AsyncFnOnce(&mut AsyncWindowContext, Target) -> Result<()> + 'static,
) -> Result<()> {
    inspect_window_on(
        Rc::new(WindowsPlatform::for_window_tests()?),
        WindowBounds::Windowed,
        None,
        async move |cx, sentinel, _| {
            let target = Target::open(cx).await?;
            ensure!(target.hwnd != sentinel);
            test(cx, target).await?;
            cx.update(|window, _| ensure_sentinel(window_hwnd(window), sentinel))?
        },
    )?
}

fn ensure_sentinel(actual: HWND, expected: HWND) -> Result<()> {
    // SAFETY: Query the sentinel owned by inspect_window_on.
    ensure!(actual == expected && unsafe { IsWindow(Some(expected)).as_bool() });
    Ok(())
}

async fn approve(cx: &mut AsyncWindowContext, target: &Target) -> Result<()> {
    request(target.hwnd);
    target.check(cx, 2, false).await
}

#[test]
fn veto_then_approve() -> Result<()> {
    probe(async |cx, target| {
        target.veto_once(cx, false)?;
        request(target.hwnd);
        target.check(cx, 1, true).await?;
        approve(cx, &target).await
    })
}

#[test]
fn during_mutable_update() -> Result<()> {
    probe(async |cx, target| {
        target.veto_once(cx, false)?;
        cx.update_window(target.handle.into(), |_, _, _| request(target.hwnd))?;
        target.check(cx, 1, true).await?;
        approve(cx, &target).await
    })
}

#[test]
fn nested_veto() -> Result<()> {
    probe(async |cx, target| {
        target.veto_once(cx, true)?;
        request(target.hwnd);
        target.check(cx, 1, true).await?;
        approve(cx, &target).await
    })
}

#[test]
fn duplicate_before_drain() -> Result<()> {
    probe(async |cx, target| {
        target.veto_once(cx, false)?;
        request(target.hwnd);
        request(target.hwnd);
        target.check(cx, 1, true).await?;
        approve(cx, &target).await
    })
}

#[test]
fn removed_before_decision() -> Result<()> {
    probe(async |cx, target| {
        target.veto_once(cx, false)?;
        request(target.hwnd);
        cx.update_window(target.handle.into(), |_, window, _| window.remove_window())?;
        target.check(cx, 0, false).await
    })
}

#[test]
fn independent_siblings() -> Result<()> {
    probe(async |cx, target| {
        let sibling = Target::open(cx).await?;
        let unguarded = Target::open(cx).await?;
        target.veto_once(cx, false)?;
        sibling.veto_once(cx, false)?;
        request(target.hwnd);
        request(sibling.hwnd);
        request(unguarded.hwnd);
        request(unguarded.hwnd);
        target.check(cx, 1, true).await?;
        sibling.check(cx, 1, true).await?;
        unguarded.check(cx, 0, false).await?;
        approve(cx, &target).await?;
        sibling.check(cx, 1, true).await?;
        approve(cx, &sibling).await
    })
}

#[test]
fn replacement_during_veto() -> Result<()> {
    probe(async |cx, target| {
        let decisions = target.decisions.clone();
        cx.update_window(target.handle.into(), |_, window, cx| {
            window.on_window_should_close(cx, move |window, cx| {
                decisions.set(decisions.get() + 1);
                let next = decisions.clone();
                window.on_window_should_close(cx, move |_, _| {
                    next.set(next.get() + 1);
                    true
                });
                false
            });
        })?;
        request(target.hwnd);
        target.check(cx, 1, true).await?;
        approve(cx, &target).await
    })
}
