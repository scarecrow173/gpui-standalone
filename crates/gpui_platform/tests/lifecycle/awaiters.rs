//! Work on other threads that awaits a foreground task across quit.

use std::{
    future::{pending, poll_fn},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc,
    },
    task::{Context, Poll, Waker},
};

use futures::{FutureExt, channel::oneshot};
use gpui::{AppContext, FallibleTask, QuitMode, SendForegroundExecutor, Task};

/// What the app hands to `main` for use after [`gpui::Application::run`] returns.
struct Survivors {
    foreground: SendForegroundExecutor,
    parked_future_dropped: Arc<AtomicBool>,
    /// Whether each poll of a background task awaiting a parked foreground task was pending.
    awaiter_polls: mpsc::Receiver<bool>,
    fallible_awaiter: Task<Option<()>>,
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

pub(crate) fn run_child(completed: &'static str) {
    let (survivors, survived) = mpsc::channel();
    gpui_platform::headless()
        .with_quit_mode(QuitMode::Explicit)
        .run(move |cx| {
            let parked_future_dropped = Arc::new(AtomicBool::new(false));
            let mut parked = cx.foreground_executor().spawn({
                let dropped = SetOnDrop(parked_future_dropped.clone());
                async move {
                    let _dropped = dropped;
                    pending::<()>().await
                }
            });
            let fallible: FallibleTask<()> =
                cx.foreground_executor().spawn(pending::<()>()).fallible();

            let (polls, awaiter_polls) = mpsc::channel();
            let (registered, on_registered) = oneshot::channel();
            let mut registered = Some(registered);
            cx.background_spawn(poll_fn(move |cx| {
                // Like `parked.await`, but reports each poll that returns.
                let poll = parked.poll_unpin(cx);
                polls.send(poll.is_pending()).ok();
                if let Some(registered) = registered.take() {
                    registered.send(()).ok();
                }
                poll
            }))
            .detach();
            let fallible_awaiter = cx.background_spawn(fallible);

            survivors
                .send(Survivors {
                    foreground: cx.foreground_executor().to_send(),
                    parked_future_dropped,
                    awaiter_polls,
                    fallible_awaiter,
                })
                .unwrap();
            cx.spawn(async move |cx| {
                // Quit only once the background task is waiting on the parked one.
                on_registered.await.unwrap();
                cx.update(|cx| cx.quit());
            })
            .detach();
        });

    // The platform is gone, and its foreground tasks with it. The background
    // pool keeps running until the process exits. Each wait below ends when
    // the pool polls a task, or with a closed channel if that poll panicked.
    let Survivors {
        foreground,
        parked_future_dropped,
        awaiter_polls,
        fallible_awaiter,
    } = survived.recv().unwrap();
    assert!(
        parked_future_dropped.load(SeqCst),
        "quit must drop unfinished foreground futures"
    );
    assert_eq!(
        awaiter_polls.recv(),
        Ok(true),
        "the awaiter must wait on the parked task before quit"
    );
    assert_eq!(
        awaiter_polls.recv(),
        Ok(true),
        "awaiting a foreground task that quit dropped must stay pending"
    );
    assert_eq!(async_io::block_on(fallible_awaiter), None);

    // A foreground spawn that arrives after quit behaves the same way.
    let mut late = foreground.spawn(async {});
    assert!(
        late.poll_unpin(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(
        foreground
            .spawn(async {})
            .fallible()
            .poll_unpin(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(None)
    );
    println!("{completed}");
}
