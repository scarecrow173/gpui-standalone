use bench_metrics::{BenchMeasurement, CountingAllocator, MetricReport};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use futures::FutureExt;
use gpui_scheduler::{
    Clock, DedicatedExecutor, DedicatedOptions, Instant, LocalSession, Priority, Runnable,
    RunnableMeta, Scheduler, SystemTime, Timer, WakeStatus,
};
use std::{
    cell::Cell,
    future,
    hint::black_box,
    rc::Rc,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    task::{Poll, Waker},
    thread,
    time::Duration,
};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator::new(std::alloc::System);

struct BenchClock;

impl Clock for BenchClock {
    fn utc_now(&self) -> SystemTime {
        SystemTime::now()
    }

    fn now(&self) -> Instant {
        Instant::now()
    }
}

struct BenchScheduler {
    clock: Arc<BenchClock>,
}

impl BenchScheduler {
    fn new() -> Arc<dyn Scheduler> {
        Arc::new(Self {
            clock: Arc::new(BenchClock),
        })
    }
}

impl Scheduler for BenchScheduler {
    fn is_main_thread(&self) -> bool {
        true
    }

    fn num_cpus(&self) -> usize {
        1
    }

    fn schedule_background_with_priority(&self, _: Runnable<RunnableMeta>, _: Priority) {
        unimplemented!("local_session benchmark only exercises local tasks")
    }

    fn schedule_blocking(&self, _: Runnable<RunnableMeta>) {
        unimplemented!("local_session benchmark only exercises local tasks")
    }

    fn timer(&self, _: Duration) -> Timer {
        unimplemented!("local_session benchmark does not use timers")
    }

    fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }

    fn start_dedicated_session(self: Arc<Self>, _: DedicatedOptions) -> DedicatedExecutor {
        unimplemented!("local_session benchmark drives sessions on the benchmark thread")
    }
}

fn bench_spawn_and_finish(c: &mut Criterion<BenchMeasurement>) {
    let mut group = c.benchmark_group("spawn_and_finish");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    {
        let session = LocalSession::new(BenchScheduler::new(), |_| {});
        let executor = session.executor();
        let local_value = Rc::new(42usize);
        let warmup = executor.spawn(async { 0usize });
        session.turn();
        assert_eq!(warmup.now_or_never(), Some(0));

        let report = MetricReport::new();
        group.bench_function("local", |b| {
            report.iter(b, || {
                let value = local_value.clone();
                let task = executor.spawn(async move { black_box(*value) });
                session.turn();
                assert_eq!(task.now_or_never(), Some(42));
            });
        });
        println!("spawn_and_finish/local:");
        report.print("  ");
    }

    {
        let session = LocalSession::new(BenchScheduler::new(), |_| {});
        let send_executor = session.executor().to_send();
        let warmup = send_executor.spawn(async { 0usize });
        session.turn();
        assert_eq!(warmup.now_or_never(), Some(0));

        let report = MetricReport::new();
        group.bench_function("send_local", |b| {
            report.iter(b, || {
                let input = black_box(42usize);
                let task = send_executor.spawn(async move { black_box(input) });
                session.turn();
                assert_eq!(task.now_or_never(), Some(42));
            });
        });
        println!("spawn_and_finish/send_local:");
        report.print("  ");
    }

    group.finish();
}

fn bench_wake_and_poll(c: &mut Criterion<BenchMeasurement>) {
    let mut group = c.benchmark_group("wake_and_poll");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    for live_tasks in [1usize, 100, 10_000] {
        let session = LocalSession::new(BenchScheduler::new(), |_| {});
        let executor = session.executor();

        let mut parked = Vec::with_capacity(live_tasks.saturating_sub(1));
        for _ in 0..live_tasks.saturating_sub(1) {
            parked.push(executor.spawn(future::pending::<()>()));
            session.turn();
        }

        let polls = Rc::new(Cell::new(0u64));
        let polls_for_task = polls.clone();
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();
        let mut waker_tx = Some(waker_tx);
        let _active = executor.spawn(future::poll_fn(move |cx| {
            polls_for_task.set(polls_for_task.get() + 1);
            if let Some(tx) = waker_tx.take() {
                tx.send(cx.waker().clone()).unwrap();
            }
            Poll::<()>::Pending
        }));
        session.turn();
        let waker = waker_rx.recv().unwrap();
        drop(waker_rx);

        let report = MetricReport::new();
        let ran = Cell::new(false);
        group.bench_with_input(
            BenchmarkId::new("wake_by_ref", live_tasks),
            &live_tasks,
            |b, _| {
                ran.set(true);
                report.iter(b, || {
                    let before = polls.get();
                    waker.wake_by_ref();
                    session.turn();
                    debug_assert_eq!(polls.get(), before + 1);
                });
            },
        );
        // A Criterion filter can skip the routine.
        assert!(!ran.get() || polls.get() > 1);
        println!("wake_and_poll/wake_by_ref/{live_tasks}:");
        report.print("  ");
        drop((_active, waker));
        session.turn();

        let polls = Rc::new(Cell::new(0u64));
        let slot: Rc<Cell<Option<Waker>>> = Rc::new(Cell::new(None));
        let polls_for_task = polls.clone();
        let slot_for_task = slot.clone();
        let _rearm = executor.spawn(future::poll_fn(move |cx| {
            polls_for_task.set(polls_for_task.get() + 1);
            slot_for_task.set(Some(cx.waker().clone()));
            Poll::<()>::Pending
        }));
        session.turn();

        let report = MetricReport::new();
        let ran = Cell::new(false);
        group.bench_with_input(
            BenchmarkId::new("rearm_and_wake", live_tasks),
            &live_tasks,
            |b, _| {
                ran.set(true);
                report.iter(b, || {
                    let before = polls.get();
                    slot.take()
                        .expect("poll must have stored a fresh waker")
                        .wake();
                    session.turn();
                    debug_assert_eq!(polls.get(), before + 1);
                });
            },
        );
        // A Criterion filter can skip the routine.
        assert!(!ran.get() || polls.get() > 1);
        println!("wake_and_poll/rearm_and_wake/{live_tasks}:");
        report.print("  ");
        drop((_rearm, slot, parked));
    }

    group.finish();
}

/// A task that wakes itself while it is being polled, as a yield does, so
/// every turn finds it queued again.
fn bench_self_wake(c: &mut Criterion<BenchMeasurement>) {
    let mut group = c.benchmark_group("wake_and_poll");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let session = LocalSession::new(BenchScheduler::new(), |_| {});
    let executor = session.executor();
    let polls = Rc::new(Cell::new(0u64));
    let polls_for_task = polls.clone();
    let _task = executor.spawn(future::poll_fn(move |cx| {
        polls_for_task.set(polls_for_task.get() + 1);
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    }));
    session.turn();
    assert_eq!(polls.get(), 1);

    let report = MetricReport::new();
    group.bench_function("self_wake", |b| {
        report.iter(b, || {
            let before = polls.get();
            session.turn();
            assert_eq!(polls.get(), before + 1);
        });
    });
    println!("wake_and_poll/self_wake:");
    report.print("  ");

    group.finish();
}

/// Wakes that arrive from other threads while the session takes turns. Each
/// waker thread wakes its own task in a loop, and an iteration ends once the
/// session has polled a task one of them woke.
///
/// The waker threads spin, so only wall time and the foreground metrics mean
/// anything here. The process-wide ones count the spinning.
fn bench_cross_thread_wake(c: &mut Criterion<BenchMeasurement>) {
    let mut group = c.benchmark_group("cross_thread_wake");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    for waker_threads in [1usize, 4] {
        let session = LocalSession::new(BenchScheduler::new(), |_| {});
        let executor = session.executor();

        let polls = Rc::new(Cell::new(0u64));
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();
        let tasks = (0..waker_threads)
            .map(|_| {
                let polls = polls.clone();
                let mut waker_tx = Some(waker_tx.clone());
                let task = executor.spawn(future::poll_fn(move |cx| {
                    polls.set(polls.get() + 1);
                    if let Some(tx) = waker_tx.take() {
                        tx.send(cx.waker().clone()).unwrap();
                    }
                    Poll::<()>::Pending
                }));
                session.turn();
                task
            })
            .collect::<Vec<_>>();
        drop(waker_tx);
        let wakers = waker_rx.try_iter().collect::<Vec<Waker>>();
        assert_eq!(wakers.len(), waker_threads);

        let report = MetricReport::new();
        group.bench_with_input(
            BenchmarkId::new("wake_by_ref", waker_threads),
            &waker_threads,
            |b, _| {
                // Started here so that a filtered-out routine spins nothing.
                let stop = Arc::new(AtomicBool::new(false));
                let started = Arc::new(Barrier::new(waker_threads + 1));
                let threads = wakers
                    .iter()
                    .cloned()
                    .map(|waker| {
                        let stop = stop.clone();
                        let started = started.clone();
                        thread::spawn(move || {
                            started.wait();
                            while !stop.load(Relaxed) {
                                waker.wake_by_ref();
                                std::hint::spin_loop();
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                started.wait();

                report.iter(b, || {
                    let before = polls.get();
                    while polls.get() == before {
                        session.turn();
                    }
                });

                stop.store(true, Relaxed);
                for thread in threads {
                    thread.join().unwrap();
                }
            },
        );
        println!("cross_thread_wake/wake_by_ref/{waker_threads}:");
        report.print("  ");
        drop((tasks, wakers));
    }

    group.finish();
}

/// A session whose event loop is woken once for a burst of work, as on the
/// native platforms and on dedicated threads, instead of once for each turn.
/// Every iteration ends the way such a loop does: it rearms the wake.
fn bench_coalesced(c: &mut Criterion<BenchMeasurement>) {
    let mut group = c.benchmark_group("coalesced");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let wakes = Arc::new(AtomicU64::new(0));
    let new_session = || {
        let wakes = wakes.clone();
        LocalSession::with_wake(BenchScheduler::new(), move || {
            wakes.fetch_add(1, Relaxed);
        })
    };

    {
        let session = new_session();
        let executor = session.executor();
        let local_value = Rc::new(42usize);
        let warmup = executor.spawn(async { 0usize });
        session.turn();
        assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
        assert_eq!(warmup.now_or_never(), Some(0));

        let report = MetricReport::new();
        group.bench_function("spawn_and_finish", |b| {
            report.iter(b, || {
                let value = local_value.clone();
                let task = executor.spawn(async move { black_box(*value) });
                session.turn();
                assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
                assert_eq!(task.now_or_never(), Some(42));
            });
        });
        println!("coalesced/spawn_and_finish:");
        report.print("  ");
    }

    // Each burst wakes every task. A quarter of the tasks in `mixed_lanes` asked
    // for idle time, which a coalesced session interleaves with the others.
    for (name, idle_every) in [("slice", None), ("mixed_lanes", Some(4))] {
        let burst = 64usize;
        let session = new_session();
        let executor = session.executor();
        let polls = Rc::new(Cell::new(0u64));
        let (waker_tx, waker_rx) = std::sync::mpsc::channel();
        let tasks = (0..burst)
            .map(|ix| {
                let polls = polls.clone();
                let mut waker_tx = Some(waker_tx.clone());
                let future = future::poll_fn(move |cx| {
                    polls.set(polls.get() + 1);
                    if let Some(tx) = waker_tx.take() {
                        tx.send(cx.waker().clone()).unwrap();
                    }
                    Poll::<()>::Pending
                });
                if idle_every.is_some_and(|idle_every| ix % idle_every == 0) {
                    executor.spawn_when_idle(None, future)
                } else {
                    executor.spawn(future)
                }
            })
            .collect::<Vec<_>>();
        drop(waker_tx);
        while session.turn() {}
        assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
        let wakers = waker_rx.try_iter().collect::<Vec<Waker>>();
        assert_eq!(wakers.len(), burst);

        let report = MetricReport::new();
        let wakes_before = wakes.load(Relaxed);
        let bursts = Cell::new(0u64);
        group.bench_with_input(BenchmarkId::new(name, burst), &burst, |b, _| {
            report.iter(b, || {
                let before = polls.get();
                for waker in &wakers {
                    waker.wake_by_ref();
                }
                while session.turn() {}
                assert_eq!(session.rearm_wake(), WakeStatus::Rearmed);
                debug_assert_eq!(polls.get(), before + burst as u64);
                bursts.set(bursts.get() + 1);
            });
        });
        // Only the first wake of a burst reaches the event loop.
        assert_eq!(wakes.load(Relaxed) - wakes_before, bursts.get());
        println!("coalesced/{name}/{burst}:");
        report.print("  ");
        drop((tasks, wakers));
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .with_measurement(BenchMeasurement::from_env_or_exit());
    targets = bench_spawn_and_finish,
        bench_wake_and_poll,
        bench_self_wake,
        bench_cross_thread_wake,
        bench_coalesced
}
criterion_main!(benches);
