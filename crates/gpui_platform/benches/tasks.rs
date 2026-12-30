//! Task-heavy workloads on a real `App`, where spawning, waking and polling
//! tasks is most of the work.
//!
//! Each workload applies its results to an entity on the foreground thread, as
//! an application would, and asserts afterwards that every result arrived
//! exactly once. The work inside each task is trivial on purpose, so that the
//! cost of scheduling it dominates.
//!
//! Background tasks run on the benchmark's thread pool, so wall time and the
//! process-wide metrics include its scheduling noise. Compare revisions with
//! `BENCH_MEASUREMENT=foreground-instructions` as well.

use std::hint::black_box;

use futures::{SinkExt as _, StreamExt as _, channel::mpsc};
use gpui::{
    AppContext as _, AsyncApp, BenchAppContext, Context, Entity, IntoElement, ParentElement as _,
    Render, Styled as _, Task, Window, div, px, relative, rgb,
};

/// How many messages a bounded channel holds before its sender has to wait.
/// Every stream is longer than this, so the producer and the consumer take
/// turns instead of the consumer draining one burst.
const CHANNEL_CAPACITY: usize = 64;

/// How many times a stream redraws its progress bar.
const PROGRESS_FRAMES: usize = 32;

fn sizes() -> [usize; 3] {
    [100, 1_000, 10_000]
}

/// What the foreground thread has received.
#[derive(Default)]
struct Applied {
    count: usize,
    sum: u64,
}

impl Applied {
    fn apply(&mut self, value: u64) {
        self.count += 1;
        self.sum += value;
    }

    /// Checks that each of `0..count` was applied once.
    fn assert_complete(&self, count: usize) {
        let count_u64 = count as u64;
        assert_eq!(self.count, count);
        assert_eq!(self.sum, count_u64 * count_u64.saturating_sub(1) / 2);
    }
}

fn apply(applied: &Entity<Applied>, value: u64, cx: &AsyncApp) {
    cx.update(|cx| applied.update(cx, |applied, _| applied.apply(value)));
}

/// Measures `run` against an entity that starts every iteration empty.
fn measure(
    count: usize,
    cx: &mut BenchAppContext,
    run: impl AsyncFn(Entity<Applied>, usize, &mut AsyncApp) + Clone + 'static,
) {
    let applied = cx.update(|cx| cx.new(|_| Applied::default()));
    cx.bench_batched_task(
        |cx| cx.update(|cx| applied.update(cx, |applied, _| *applied = Applied::default())),
        |(), cx| {
            let applied = applied.clone();
            let run = run.clone();
            cx.read(|cx| {
                cx.spawn(async move |cx| {
                    run(applied.clone(), count, cx).await;
                    cx.update(|cx| applied.read(cx).assert_complete(count));
                })
            })
        },
    );
}

/// One task spawns many foreground tasks and waits for all of them.
#[gpui::bench(inputs = sizes(), input_name = "tasks", group = "Tasks/foreground fan-out")]
fn foreground_fan_out(tasks: &usize, cx: &mut BenchAppContext) {
    measure(*tasks, cx, async |applied, tasks, cx| {
        let children = (0..tasks)
            .map(|index| {
                let applied = applied.clone();
                cx.spawn(async move |cx| apply(&applied, index as u64, cx))
            })
            .collect::<Vec<Task<()>>>();
        for child in children {
            child.await;
        }
    });
}

/// Many foreground tasks each wait for their own background task, then apply
/// its result. Every result wakes a different foreground task from another thread.
#[gpui::bench(inputs = sizes(), input_name = "tasks", group = "Tasks/background round trips")]
fn background_round_trips(tasks: &usize, cx: &mut BenchAppContext) {
    measure(*tasks, cx, async |applied, tasks, cx| {
        let children = (0..tasks)
            .map(|index| {
                let applied = applied.clone();
                cx.spawn(async move |cx| {
                    let value = cx
                        .background_executor()
                        .spawn(async move { black_box(index as u64) })
                        .await;
                    apply(&applied, value, cx);
                })
            })
            .collect::<Vec<Task<()>>>();
        for child in children {
            child.await;
        }
    });
}

/// A background task streams messages to one foreground task through a
/// bounded channel. The two mostly run side by side, with the consumer taking
/// many messages in each poll, so this measures the throughput of a pipeline
/// more than its wakes. [`background_ping_pong`] has a wake for every message.
#[gpui::bench(inputs = sizes(), input_name = "messages", group = "Tasks/background stream")]
fn background_stream(messages: &usize, cx: &mut BenchAppContext) {
    measure(*messages, cx, async |applied, messages, cx| {
        let (mut sender, mut receiver) = mpsc::channel(CHANNEL_CAPACITY);
        let producer = cx.background_executor().spawn(async move {
            for message in 0..messages {
                sender.send(message as u64).await.unwrap();
            }
        });
        while let Some(message) = receiver.next().await {
            apply(&applied, message, cx);
        }
        producer.await;
    });
}

/// Two foreground tasks hand one message back and forth, so every hop is a
/// wake and a poll on the foreground thread.
#[gpui::bench(inputs = sizes(), input_name = "round trips", group = "Tasks/foreground ping-pong")]
fn foreground_ping_pong(round_trips: &usize, cx: &mut BenchAppContext) {
    measure(*round_trips, cx, async |applied, round_trips, cx| {
        let (requests, mut received_requests) = mpsc::unbounded();
        let (replies, mut received_replies) = mpsc::unbounded();
        let echo = cx.spawn(async move |cx| {
            while let Some(request) = received_requests.next().await {
                apply(&applied, request, cx);
                replies.unbounded_send(request).unwrap();
            }
        });
        for request in 0..round_trips as u64 {
            requests.unbounded_send(request).unwrap();
            assert_eq!(received_replies.next().await, Some(request));
        }
        drop(requests);
        echo.await;
    });
}

/// A background task and a foreground task hand one message back and forth,
/// so every hop wakes a task on the other thread.
#[gpui::bench(inputs = sizes(), input_name = "round trips", group = "Tasks/background ping-pong")]
fn background_ping_pong(round_trips: &usize, cx: &mut BenchAppContext) {
    measure(*round_trips, cx, async |applied, round_trips, cx| {
        let (requests, mut received_requests) = mpsc::unbounded();
        let (replies, mut received_replies) = mpsc::unbounded();
        let requester = cx.background_executor().spawn(async move {
            for request in 0..round_trips as u64 {
                requests.unbounded_send(request).unwrap();
                assert_eq!(received_replies.next().await, Some(request));
            }
        });
        while let Some(request) = received_requests.next().await {
            apply(&applied, request, cx);
            replies.unbounded_send(request).unwrap();
        }
        requester.await;
    });
}

/// The progress of a stream, drawn as a bar.
struct Progress {
    applied: Applied,
    expected: usize,
    renders: usize,
}

impl Render for Progress {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        self.renders += 1;
        let fraction = self.applied.count as f32 / self.expected.max(1) as f32;
        div()
            .size_full()
            .bg(rgb(0xf8fafc))
            .child(div().h(px(8.)).w(relative(fraction)).bg(rgb(0x2563eb)))
    }
}

/// [`background_stream`] into a view that redraws its progress bar as the
/// stream advances, so frames compete with the stream for the foreground thread.
#[gpui::bench(
    inputs = sizes(),
    input_name = "messages",
    group = "Tasks/background stream with progress",
    fps = 120
)]
fn background_stream_with_progress(messages: &usize, cx: &mut BenchAppContext) {
    let messages = *messages;
    let redraw_every = (messages / PROGRESS_FRAMES).max(1);
    let mut window = cx.add_empty_window();
    let progress = window.update(|window, cx| {
        window.replace_root(cx, |_, _| Progress {
            applied: Applied::default(),
            expected: messages,
            renders: 0,
        })
    });
    cx.run_until_idle();

    cx.bench_batched_task(
        |cx| {
            cx.update(|cx| {
                progress.update(cx, |progress, cx| {
                    progress.applied = Applied::default();
                    cx.notify();
                })
            });
        },
        |(), cx| {
            let progress = progress.clone();
            cx.read(|cx| {
                cx.spawn(async move |cx| {
                    let (mut sender, mut receiver) = mpsc::channel(CHANNEL_CAPACITY);
                    let producer = cx.background_executor().spawn(async move {
                        for message in 0..messages {
                            sender.send(message as u64).await.unwrap();
                        }
                    });
                    while let Some(message) = receiver.next().await {
                        cx.update(|cx| {
                            progress.update(cx, |progress, cx| {
                                progress.applied.apply(message);
                                if progress.applied.count % redraw_every == 0 {
                                    cx.notify();
                                }
                            })
                        });
                    }
                    producer.await;
                    cx.update(|cx| progress.read(cx).applied.assert_complete(messages));
                })
            })
        },
    );

    let renders = cx.read(|cx| progress.read(cx).renders);
    assert!(renders > 1, "the progress bar never redrew");
}

gpui::bench_group!(
    benches,
    foreground_fan_out,
    background_round_trips,
    background_stream,
    foreground_ping_pong,
    background_ping_pong,
    background_stream_with_progress
);
gpui::bench_main!(benches);
