//! Foreground work of an app started with [`gpui_platform::headless`], which
//! runs on the platform's own event loop.

use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    rc::Rc,
    task::Poll,
};

use futures::channel::oneshot;
use gpui::{AsyncApp, QuitMode};

/// Enough for the event loop to go to sleep between many of the rounds.
const ROUNDS: usize = 500;
/// More than the event loop runs before it returns to the platform.
const BURST: usize = 50_000;

pub(crate) fn run_child(completed: &'static str) {
    gpui_platform::headless()
        .with_quit_mode(QuitMode::Explicit)
        .run(move |cx| {
            cx.spawn(async move |cx| {
                exercise(cx).await;
                cx.update(|cx| {
                    cx.on_app_quit(move |_| async move { println!("{completed}") })
                        .detach();
                    cx.quit();
                });
            })
            .detach();
        });
}

async fn exercise(cx: &mut AsyncApp) {
    let foreground = cx.foreground_executor().clone();
    let background = cx.background_executor().clone();
    let main_thread = std::thread::current().id();

    // A wake from another thread reaches a task the event loop has parked.
    for round in 0..ROUNDS {
        let (send, received) = oneshot::channel();
        background
            .spawn(async move {
                send.send(round).ok();
            })
            .detach();
        assert_eq!(received.await, Ok(round));
        assert_eq!(std::thread::current().id(), main_thread);
    }

    // So does work that another thread spawns.
    let sender = foreground.to_send();
    let threads = background
        .spawn(async move {
            let mut threads = Vec::new();
            for _ in 0..ROUNDS {
                threads.push(sender.spawn(async { std::thread::current().id() }).await);
            }
            threads
        })
        .await;
    assert_eq!(threads, vec![main_thread; ROUNDS]);

    // A burst that outlasts one pass of the event loop runs to the end, in order.
    let order = Rc::new(RefCell::new(Vec::with_capacity(BURST)));
    let tasks = (0..BURST)
        .map(|ix| {
            let order = order.clone();
            foreground.spawn(async move { order.borrow_mut().push(ix) })
        })
        .collect::<Vec<_>>();
    for task in tasks {
        task.await;
    }
    assert!(order.borrow().iter().copied().eq(0..BURST));

    // Idle work gets its turn while ordinary work never stops arriving.
    let idle_ran = Rc::new(Cell::new(false));
    let idle = foreground.spawn_when_idle(None, {
        let idle_ran = idle_ran.clone();
        async move { idle_ran.set(true) }
    });
    let mut yields = 0;
    while !idle_ran.get() {
        yields += 1;
        assert!(yields < 64, "idle work was starved by ordinary work");
        let mut yielded = false;
        poll_fn(|cx| {
            if std::mem::replace(&mut yielded, true) {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
    idle.await;
}
