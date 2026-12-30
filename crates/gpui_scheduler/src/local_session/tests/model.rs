//! Checks a [`LocalSession`] driven from its own thread against an executable
//! model.
//!
//! Each case applies one generated sequence of operations to a real session and
//! to [`Model`]. Scripted futures, their factories, their outputs, the notifier
//! and the awaiters all record what happens to them, and after every operation
//! the session must have produced exactly the events the model predicts, in
//! order. That covers which task a turn picks, when a future is polled or
//! dropped, where its output goes, who is woken and which turns are requested.
//!
//! Scripted futures also apply operations of their own while they are polled
//! and while they are dropped, which is how the session is re-entered: turns
//! nested in a poll, a session closed by one of its tasks, destructors that
//! spawn, wake and cancel. Factories and outputs do the same.

use crate::{
    Clock, Coalesced, Instant, LocalDispatch, LocalExecutor, LocalSession, NextIdleTurn, PerTurn,
    Scheduler, SessionId, TestClock, TestRuntime, WakeStatus,
    local_session::{
        Cancelled, Lifetime, PanicTarget, SessionHandle, SessionSeed, SessionState, SessionTask,
        ThreadHost, TurnKind,
        inbox::{Inbox, PopKind},
    },
};
use proptest::{collection::vec, prelude::*, sample::Index};
use std::{
    cell::{Cell, OnceCell, RefCell, UnsafeCell},
    collections::VecDeque,
    future::{Future, poll_fn},
    marker::PhantomPinned,
    mem,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    ptr,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

type TaskId = usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    /// The session asked for a turn.
    Notify(LocalDispatch),
    /// A coalesced session fired its wake callback.
    Woken,
    /// What [`LocalSession::rearm_wake`] returned.
    Rearmed(WakeStatus),
    NotifyDropped,
    /// A remote task's factory built its future.
    FactoryCalled(TaskId),
    /// A remote task's factory was dropped without building its future.
    FactoryDropped(TaskId),
    Polled(TaskId),
    FutureDropped(TaskId),
    /// A polled `!Unpin` future was moved or had its self-reference corrupted.
    PinViolated(TaskId),
    OutputDropped(TaskId),
    AwaiterWoken(TaskId),
    /// What polling a task's handle returned.
    HandlePolled(TaskId, HandlePoll),
    /// What [`LocalSession::turn`] or [`LocalSession::turn_kind`] returned.
    TurnRan(bool),
    /// A task's panic left the turn that polled it.
    TurnUnwound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandlePoll {
    Pending,
    Output,
    Panicked,
    Cancelled(Cancelled),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NotifyStyle {
    PerTurn,
    Coalesced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// The session stays open without work.
    Owner,
    /// The session closes when it runs out of work.
    Work,
    /// Like [`Self::Work`], but the session starts from a seed, which takes
    /// work from the test's handle before that.
    Seeded,
}

#[derive(Clone, Copy, Debug)]
enum SpawnKind {
    Local(LocalDispatch),
    Remote { panic_to_awaiter: bool },
}

#[derive(Clone, Copy, Debug)]
enum WakerOp {
    WakeByRef,
    Wake,
    Clone,
    Drop,
}

/// Operations that name a task pick it among those the operation applies to,
/// and do nothing if there is none. Likewise for those that need a session
/// while there is only a seed, or none at all because the seed was dropped.
#[derive(Clone, Debug)]
enum Op {
    /// Starts the session from its seed.
    Start,
    /// Remote tasks are spawned through the session, or else the test's handle.
    Spawn(SpawnKind, Script),
    Turn(PopKind),
    Waker(Index, WakerOp),
    PollTask(Index),
    DropTask(Index),
    DetachTask(Index),
    AdvanceClock(Duration),
    AcquireHandle,
    DropHandle,
    CancelAll,
    /// Keeps the session from running out of work.
    AcquireExecutor,
    DropExecutor,
    RearmWake,
    RearmOrWake,
    /// Closes the session, or drops its seed.
    Close(Cancelled),
}

/// What a scripted future does.
#[derive(Clone, Debug, Default)]
struct Script {
    /// Applied while a remote task's factory builds the future.
    on_start: Vec<Op>,
    steps: VecDeque<PollStep>,
    /// Applied while the future is dropped, or the factory that never built it.
    on_drop: Vec<Op>,
    /// Applied while the future's output is dropped.
    on_output_drop: Vec<Op>,
}

/// What a scripted future does in one poll. Without a step left it is ready.
#[derive(Clone, Debug)]
struct PollStep {
    acts: Vec<Act>,
    outcome: Outcome,
}

#[derive(Clone, Debug)]
enum Act {
    /// Hands a clone of the future's waker to the test.
    KeepWaker,
    WakeSelf(SelfWake),
    Apply(Op),
}

#[derive(Clone, Copy, Debug)]
enum SelfWake {
    ByRef,
    ByValue,
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Pending,
    Ready,
    Panic,
}

fn pick(index: &Index, tasks: Vec<TaskId>) -> Option<TaskId> {
    if tasks.is_empty() {
        None
    } else {
        Some(tasks[index.index(tasks.len())])
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// The factory of a remote task waits for the task's first turn.
    Unstarted,
    Running,
    /// The future or its factory is being dropped, which can't be seen from
    /// the handle yet.
    Dropping,
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Open,
    CancelRequested,
    /// The session is dropping its futures, and rejects local ones.
    Closing,
    Closed,
}

/// Written out, not derived from the priority weights, so that changing the
/// ratio is a decision.
const NORMAL_TURNS_PER_IDLE_TURN: u32 = 3;

#[derive(Clone, Copy)]
enum Lane {
    Normal,
    Idle { deadline: Option<Duration> },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stored {
    Output,
    Panic,
}

struct ModelTask {
    dispatch: LocalDispatch,
    panic_to_awaiter: bool,
    script: Script,
    stage: Stage,
    /// Whether a poll of the future is in progress.
    polling: bool,
    /// Whether a turn nested in that poll was for this task.
    woken_while_polling: bool,
    /// Whether the queue holds the task.
    queued: bool,
    cancelled: bool,
    /// Whether the test still holds the task's handle.
    handle: bool,
    /// Whether the handle is waiting to be woken.
    awaiter: bool,
    /// What the handle can still take.
    stored: Option<Stored>,
    /// How many of the task's wakers the test holds.
    wakers: usize,
}

impl ModelTask {
    /// Whether the session still means to poll or drop the future.
    fn is_live(&self) -> bool {
        match self.stage {
            Stage::Unstarted | Stage::Running => true,
            Stage::Dropping | Stage::Finished => false,
        }
    }

    /// Whether nothing can wake the task or wait for it anymore.
    fn is_unreachable(&self) -> bool {
        !self.queued && !self.handle && self.wakers == 0
    }
}

struct Model {
    mode: Mode,
    notify_style: NotifyStyle,
    wake_armed: bool,
    phase: Phase,
    /// Time since the session was created.
    now: Duration,
    queue: VecDeque<(TaskId, Lane)>,
    /// Normal turns a coalesced session took in a row while idle work waited.
    normal_streak: u32,
    /// Started tasks whose futures the session holds, oldest first.
    started: Vec<TaskId>,
    tasks: Vec<ModelTask>,
    /// What awaiting a cancelled task does, which is settled when the session
    /// starts to close.
    cancelled: Cancelled,
    /// Whether the session is still a seed.
    seed: bool,
    /// Whether the session exists, which it never does if its seed is dropped.
    session: bool,
    /// Whether the test holds a handle that can submit work.
    handle: bool,
    /// Whether the test holds an executor of the session.
    executor: bool,
    /// How many turns are running, each nested in the one before.
    running_turns: usize,
    events: Vec<Event>,
}

impl Model {
    fn new(mode: Mode, notify_style: NotifyStyle) -> Self {
        let seed = match mode {
            Mode::Owner | Mode::Work => false,
            Mode::Seeded => true,
        };
        Self {
            mode,
            notify_style,
            wake_armed: true,
            phase: Phase::Open,
            now: Duration::ZERO,
            queue: VecDeque::new(),
            normal_streak: 0,
            started: Vec::new(),
            tasks: Vec::new(),
            cancelled: Cancelled::AwaitPanics,
            seed,
            session: !seed,
            // A seed comes with a handle.
            handle: seed,
            executor: false,
            running_turns: 0,
            events: Vec::new(),
        }
    }

    fn tasks_where(&self, applies: impl Fn(&ModelTask) -> bool) -> Vec<TaskId> {
        let tasks = self.tasks.iter().enumerate();
        tasks
            .filter(|(_, task)| applies(task))
            .map(|(id, _)| id)
            .collect()
    }

    fn is_out_of_work(&self) -> bool {
        self.started.is_empty() && !self.handle && self.queue.is_empty()
    }

    fn close_when_unused(&self) -> bool {
        let closes = match self.mode {
            Mode::Owner => false,
            Mode::Work | Mode::Seeded => true,
        };
        closes && self.running_turns == 0 && !self.executor && self.started.is_empty()
    }

    fn request_turn(&mut self, dispatch: LocalDispatch) {
        match (self.notify_style, self.phase) {
            (NotifyStyle::PerTurn, Phase::Open | Phase::CancelRequested) => {
                self.events.push(Event::Notify(dispatch));
            }
            (NotifyStyle::Coalesced, Phase::Open) if mem::take(&mut self.wake_armed) => {
                self.events.push(Event::Woken);
            }
            (NotifyStyle::PerTurn, Phase::Closing | Phase::Closed)
            | (NotifyStyle::Coalesced, _) => {}
        }
    }

    fn is_closed(&self) -> bool {
        match self.phase {
            Phase::Open | Phase::CancelRequested => false,
            Phase::Closing | Phase::Closed => true,
        }
    }

    fn apply(&mut self, op: &Op) {
        let with_handle = |model: &Self| model.tasks_where(|task| task.handle);
        match op {
            Op::Start => {
                if mem::take(&mut self.seed) {
                    self.session = true;
                }
            }
            Op::Spawn(kind, script) => {
                let can_spawn = match kind {
                    SpawnKind::Local(_) => self.session,
                    SpawnKind::Remote { .. } => self.session || self.handle,
                };
                if can_spawn {
                    self.spawn(*kind, script.clone());
                }
            }
            Op::Turn(kind) if self.session => self.turn(*kind),
            Op::Turn(_) => {}
            Op::Waker(index, op) => {
                if let Some(id) = pick(index, self.tasks_where(|task| task.wakers > 0)) {
                    self.waker(id, *op);
                }
            }
            Op::PollTask(index) => {
                if let Some(id) = pick(index, with_handle(self)) {
                    self.poll_task(id);
                }
            }
            Op::DropTask(index) => {
                if let Some(id) = pick(index, with_handle(self)) {
                    self.release_task(id, true);
                }
            }
            Op::DetachTask(index) => {
                if let Some(id) = pick(index, with_handle(self)) {
                    self.release_task(id, false);
                }
            }
            Op::AdvanceClock(duration) => self.now += *duration,
            Op::AcquireHandle => self.handle |= self.session,
            Op::DropHandle => self.drop_handle(),
            Op::CancelAll => self.cancel_all(),
            Op::AcquireExecutor => self.executor |= self.session,
            Op::DropExecutor => {
                if mem::take(&mut self.executor) {
                    self.end_turn();
                }
            }
            Op::RearmWake => self.rearm_wake(),
            Op::RearmOrWake => self.rearm_or_wake(),
            Op::Close(cancelled) => {
                // A dropped seed closes without a session to say how.
                let cancelled = if mem::take(&mut self.seed) {
                    Cancelled::AwaitPanics
                } else {
                    *cancelled
                };
                self.close(cancelled);
            }
        }
    }

    /// Queues a task behind the others and requests a turn for it.
    fn enqueue(&mut self, id: TaskId) {
        if self.phase == Phase::Closed {
            // Only reached for a task that is being polled, which notices
            // that the session closed when that poll returns.
            return;
        }
        let dispatch = if self.tasks[id].cancelled {
            LocalDispatch::Normal
        } else {
            self.tasks[id].dispatch
        };
        self.request_turn(dispatch);
        self.tasks[id].queued = true;
        let lane = match dispatch {
            LocalDispatch::Normal => Lane::Normal,
            LocalDispatch::WhenIdle { timeout } => match self.notify_style {
                NotifyStyle::PerTurn => Lane::Idle {
                    deadline: timeout.map(|timeout| self.now + timeout),
                },
                NotifyStyle::Coalesced => {
                    if self.first_in_lane(false).is_none() {
                        self.normal_streak = 0;
                    }
                    Lane::Idle { deadline: None }
                }
            },
        };
        self.queue.push_back((id, lane));
    }

    fn first_in_lane(&self, normal: bool) -> Option<usize> {
        self.queue.iter().position(|(_, lane)| match lane {
            Lane::Normal => normal,
            Lane::Idle { deadline: _ } => !normal,
        })
    }

    /// A coalesced session takes normal work first, but lets idle work in
    /// after every few normal turns it waited for.
    fn pop_coalesced(&mut self) -> Option<(TaskId, Lane)> {
        let index = match (self.first_in_lane(true), self.first_in_lane(false)) {
            (normal, None) => normal?,
            (Some(normal), Some(_)) if self.normal_streak < NORMAL_TURNS_PER_IDLE_TURN => {
                self.normal_streak += 1;
                normal
            }
            (_, Some(idle)) => {
                self.normal_streak = 0;
                idle
            }
        };
        self.queue.remove(index)
    }

    fn pop(&mut self, kind: PopKind) -> Option<(TaskId, Lane)> {
        let lanes = self.queue.iter().map(|(_, lane)| *lane).enumerate();
        let index = match kind {
            PopKind::Any => 0,
            PopKind::Normal => lanes
                .filter_map(|(index, lane)| match lane {
                    Lane::Normal => Some(index),
                    Lane::Idle { deadline: _ } => None,
                })
                .next()?,
            PopKind::Idle => {
                let idle = lanes.filter_map(|(index, lane)| match lane {
                    Lane::Normal => None,
                    Lane::Idle { deadline } => Some((index, deadline)),
                });
                // The earliest deadline that has passed, then the one queued first.
                let expired = idle
                    .clone()
                    .filter_map(|(index, deadline)| Some((index, deadline?)))
                    .filter(|(_, deadline)| *deadline <= self.now)
                    .min_by_key(|(_, deadline)| *deadline);
                match expired {
                    Some((index, _)) => index,
                    None => idle.map(|(index, _)| index).next()?,
                }
            }
        };
        self.queue.remove(index)
    }

    /// The session drops a future, which can use the session while it is
    /// dropped.
    fn drop_future(&mut self, id: TaskId) {
        self.started.retain(|started| *started != id);
        let task = &mut self.tasks[id];
        task.stage = Stage::Dropping;
        task.polling = false;
        self.events.push(Event::FutureDropped(id));
        for op in mem::take(&mut task.script.on_drop) {
            self.apply(&op);
        }
    }

    /// The handle can see that the future is gone.
    fn finish(&mut self, id: TaskId) {
        let task = &mut self.tasks[id];
        task.stage = Stage::Finished;
        if mem::take(&mut task.awaiter) {
            self.events.push(Event::AwaiterWoken(id));
        }
    }

    /// A factory that never built its future is dropped, on whichever thread
    /// that happens.
    fn drop_factory(&mut self, id: TaskId) {
        let task = &mut self.tasks[id];
        task.stage = Stage::Dropping;
        self.events.push(Event::FactoryDropped(id));
        for op in mem::take(&mut task.script.on_drop) {
            self.apply(&op);
        }
    }

    fn drop_output(&mut self, id: TaskId) {
        self.events.push(Event::OutputDropped(id));
        for op in mem::take(&mut self.tasks[id].script.on_output_drop) {
            self.apply(&op);
        }
    }

    fn cancel(&mut self, id: TaskId) {
        match self.tasks[id].stage {
            Stage::Unstarted => self.drop_factory(id),
            Stage::Running => self.drop_future(id),
            Stage::Dropping | Stage::Finished => unreachable!("only live tasks are cancelled"),
        }
        self.finish(id);
    }

    /// A future produced something, which only a handle on an open session can
    /// receive.
    fn complete(&mut self, id: TaskId, stored: Stored) {
        self.drop_future(id);
        let task = &mut self.tasks[id];
        if task.handle && self.phase == Phase::Open {
            task.stored = Some(stored);
        } else if stored == Stored::Output {
            self.drop_output(id);
        }
        self.finish(id);
    }

    fn spawn(&mut self, kind: SpawnKind, script: Script) {
        let id = self.tasks.len();
        let (dispatch, panic_to_awaiter, stage) = match kind {
            SpawnKind::Local(dispatch) => (dispatch, false, Stage::Running),
            SpawnKind::Remote { panic_to_awaiter } => {
                (LocalDispatch::Normal, panic_to_awaiter, Stage::Unstarted)
            }
        };
        self.tasks.push(ModelTask {
            dispatch,
            panic_to_awaiter,
            script,
            stage,
            polling: false,
            woken_while_polling: false,
            queued: false,
            cancelled: false,
            // The test gets the handle when the spawn returns.
            handle: false,
            awaiter: false,
            stored: None,
            wakers: 0,
        });
        // Work from other threads is only rejected once it can't be queued.
        let rejected = match kind {
            SpawnKind::Local(_) => self.is_closed(),
            SpawnKind::Remote { .. } => self.phase == Phase::Closed,
        };
        if rejected {
            self.cancel(id);
        } else {
            match kind {
                SpawnKind::Local(_) => self.started.push(id),
                SpawnKind::Remote { .. } => {}
            }
            self.enqueue(id);
        }
        self.tasks[id].handle = true;
    }

    fn turn(&mut self, kind: PopKind) {
        let kind = match self.notify_style {
            NotifyStyle::PerTurn => kind,
            NotifyStyle::Coalesced => PopKind::Any,
        };
        match self.phase {
            Phase::Open => {}
            Phase::CancelRequested => {
                self.close(Cancelled::AwaitPanics);
                self.events.push(Event::TurnRan(false));
                return;
            }
            Phase::Closing | Phase::Closed => {
                self.events.push(Event::TurnRan(false));
                return;
            }
        }
        let popped = match self.notify_style {
            NotifyStyle::PerTurn => self.pop(kind),
            NotifyStyle::Coalesced => self.pop_coalesced(),
        };
        let Some((id, _lane)) = popped else {
            self.end_turn();
            self.events.push(Event::TurnRan(false));
            return;
        };
        self.tasks[id].queued = false;
        self.running_turns += 1;
        let unwound = self.run(id);
        self.running_turns -= 1;
        if unwound {
            self.events.push(Event::TurnUnwound);
        } else {
            self.end_turn();
            self.events.push(Event::TurnRan(true));
        }
    }

    fn end_turn(&mut self) {
        // Turns and executors share the session, which keeps it open.
        if self.close_when_unused() && !self.handle && self.queue.is_empty() {
            self.close(Cancelled::AwaitPanics);
        }
    }

    fn rearm_wake(&mut self) {
        if self.notify_style != NotifyStyle::Coalesced || !self.session {
            return;
        }
        let status = match self.phase {
            Phase::Open => {
                if !self.queue.is_empty() {
                    self.wake_armed = false;
                    WakeStatus::MoreWork
                } else if self.close_when_unused() && !self.handle {
                    self.close(Cancelled::AwaitPanics);
                    WakeStatus::Rearmed
                } else {
                    self.wake_armed = true;
                    WakeStatus::Rearmed
                }
            }
            Phase::CancelRequested => WakeStatus::MoreWork,
            Phase::Closing | Phase::Closed => WakeStatus::Rearmed,
        };
        self.events.push(Event::Rearmed(status));
    }

    fn rearm_or_wake(&mut self) {
        if self.notify_style != NotifyStyle::Coalesced || !self.session {
            return;
        }
        match self.phase {
            Phase::Open => {
                if !self.queue.is_empty() {
                    self.wake_armed = false;
                    self.events.push(Event::Woken);
                } else if self.close_when_unused() && !self.handle {
                    self.close(Cancelled::AwaitPanics);
                } else {
                    self.wake_armed = true;
                }
            }
            Phase::CancelRequested => self.events.push(Event::Woken),
            Phase::Closing | Phase::Closed => {}
        }
    }

    /// Returns whether the task's panic unwinds out of the turn.
    fn run(&mut self, id: TaskId) -> bool {
        let closed = self.is_closed();
        let task = &mut self.tasks[id];
        if task.polling {
            task.woken_while_polling = true;
            return false;
        }
        match (task.stage, task.cancelled || closed) {
            // A task can finish while a wake from its last poll is still queued.
            (Stage::Dropping | Stage::Finished, _) => return false,
            (Stage::Unstarted | Stage::Running, true) => {
                self.cancel(id);
                return false;
            }
            (Stage::Unstarted, false) => {
                task.stage = Stage::Running;
                task.polling = true;
                task.woken_while_polling = false;
                self.started.push(id);
                self.events.push(Event::FactoryCalled(id));
                for op in mem::take(&mut task.script.on_start) {
                    self.apply(&op);
                }
                if self.tasks[id].cancelled || self.is_closed() {
                    self.cancel(id);
                    return false;
                }
            }
            (Stage::Running, false) => {
                task.polling = true;
                task.woken_while_polling = false;
            }
        }

        self.events.push(Event::Polled(id));
        let task = &mut self.tasks[id];
        let (acts, outcome) = match task.script.steps.pop_front() {
            Some(PollStep { acts, outcome }) => (acts, outcome),
            None => (Vec::new(), Outcome::Ready),
        };
        for act in acts {
            match act {
                Act::KeepWaker => self.tasks[id].wakers += 1,
                Act::WakeSelf(SelfWake::ByRef | SelfWake::ByValue) => self.wake(id),
                Act::Apply(op) => self.apply(&op),
            }
        }

        let closed = self.is_closed();
        let task = &mut self.tasks[id];
        match outcome {
            Outcome::Pending => {
                task.polling = false;
                if task.cancelled || closed {
                    self.cancel(id);
                } else if mem::take(&mut task.woken_while_polling) {
                    self.wake(id);
                } else if task.is_unreachable() {
                    self.cancel(id);
                }
                false
            }
            Outcome::Ready => {
                self.complete(id, Stored::Output);
                false
            }
            Outcome::Panic if task.panic_to_awaiter => {
                self.complete(id, Stored::Panic);
                false
            }
            Outcome::Panic => {
                self.cancel(id);
                true
            }
        }
    }

    fn wake(&mut self, id: TaskId) {
        let task = &self.tasks[id];
        if task.is_live() && !task.queued {
            self.enqueue(id);
        }
    }

    /// Cancels a task that nothing can reach anymore, unless it is being
    /// polled, which checks for that when the poll returns.
    fn abandon_if_unreachable(&mut self, id: TaskId) {
        let task = &mut self.tasks[id];
        if task.is_live() && !task.polling && task.is_unreachable() {
            task.cancelled = true;
            self.enqueue(id);
        }
    }

    fn waker(&mut self, id: TaskId, op: WakerOp) {
        let task = &mut self.tasks[id];
        match op {
            WakerOp::WakeByRef => self.wake(id),
            WakerOp::Wake => {
                task.wakers -= 1;
                self.wake(id);
            }
            WakerOp::Clone => task.wakers += 1,
            WakerOp::Drop => {
                task.wakers -= 1;
                self.abandon_if_unreachable(id);
            }
        }
    }

    fn poll_task(&mut self, id: TaskId) {
        let task = &mut self.tasks[id];
        let (polled, output) = match task.stage {
            Stage::Unstarted | Stage::Running | Stage::Dropping => {
                task.awaiter = true;
                (HandlePoll::Pending, false)
            }
            Stage::Finished => {
                task.handle = false;
                match task.stored.take() {
                    Some(Stored::Output) => (HandlePoll::Output, true),
                    Some(Stored::Panic) => (HandlePoll::Panicked, false),
                    None => (HandlePoll::Cancelled(self.cancelled), false),
                }
            }
        };
        self.events.push(Event::HandlePolled(id, polled));
        if output {
            self.drop_output(id);
        }
    }

    /// The test gives up a task's handle, with or without cancelling the task.
    fn release_task(&mut self, id: TaskId, cancel: bool) {
        let task = &mut self.tasks[id];
        task.handle = false;
        task.awaiter = false;
        match task.stage {
            Stage::Unstarted | Stage::Running if cancel => {
                task.cancelled = true;
                if !task.queued {
                    self.enqueue(id);
                } else if self.phase == Phase::Open
                    && let Some((_, lane @ Lane::Idle { .. })) = self
                        .queue
                        .iter_mut()
                        .find(|(queued_id, _)| *queued_id == id)
                {
                    *lane = Lane::Normal;
                    self.request_turn(LocalDispatch::Normal);
                }
            }
            Stage::Unstarted | Stage::Running => self.abandon_if_unreachable(id),
            Stage::Dropping => {}
            Stage::Finished => match task.stored.take() {
                Some(Stored::Output) => self.drop_output(id),
                Some(Stored::Panic) | None => {}
            },
        }
    }

    fn drop_handle(&mut self) {
        if !mem::take(&mut self.handle) {
            return;
        }
        let closes_without_work = match self.mode {
            Mode::Owner => false,
            Mode::Work | Mode::Seeded => true,
        };
        if closes_without_work && self.phase == Phase::Open && self.queue.is_empty() {
            // The session may be out of work, which it finds out in a turn.
            self.request_turn(LocalDispatch::Normal);
        }
    }

    fn cancel_all(&mut self) {
        if !mem::take(&mut self.handle) {
            return;
        }
        if self.phase == Phase::Open {
            self.request_turn(LocalDispatch::Normal);
            self.phase = Phase::CancelRequested;
        }
    }

    fn close(&mut self, cancelled: Cancelled) {
        if self.is_closed() {
            return;
        }
        self.cancelled = cancelled;
        self.phase = Phase::Closing;
        while !self.started.is_empty() {
            let id = self.started.remove(0);
            let task = &mut self.tasks[id];
            task.cancelled = true;
            // A future that is being polled is dropped when that poll returns.
            if !task.polling {
                self.cancel(id);
            }
        }
        // What is dropped can queue more, until nothing is left.
        while !self.queue.is_empty() {
            for (id, _) in mem::take(&mut self.queue) {
                let task = &mut self.tasks[id];
                task.queued = false;
                match task.stage {
                    Stage::Unstarted => self.cancel(id),
                    Stage::Running | Stage::Dropping | Stage::Finished => {}
                }
            }
        }
        self.phase = Phase::Closed;
        self.events.push(Event::NotifyDropped);
    }
}

thread_local! {
    /// The case that is running, which the session's futures look up because
    /// those made on another thread can't capture it.
    static ENV: RefCell<Option<Rc<Env>>> = const { RefCell::new(None) };
}

/// Does nothing once the case is over, when what it leaked is dropped.
fn with_env(f: impl FnOnce(&Rc<Env>)) {
    let env = ENV.with_borrow(Clone::clone);
    if let Some(env) = env {
        f(&env);
    }
}

fn record(event: Event) {
    with_env(|env| env.events.borrow_mut().push(event));
}

/// Counts as alive in [`Env::alive`] until it is dropped.
struct Alive<T>(T);

impl<T> Alive<T> {
    fn new(value: T) -> Self {
        with_env(|env| env.alive.set(env.alive.get() + 1));
        Self(value)
    }
}

impl<T> Drop for Alive<T> {
    fn drop(&mut self) {
        with_env(|env| env.alive.set(env.alive.get() - 1));
    }
}

struct ScriptedPanic;

/// Compiler-generated self-referential `async` state machine that holds a live
/// `&Cell<u64>` borrow into its own coroutine frame across every suspension
/// point and verifies it on resume and when dropped while suspended.
fn self_referential_coroutine(id: TaskId) -> impl Future<Output = ()> {
    async move {
        let seed = (id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xfeed_face_cafe_beef;
        let local = Cell::new(seed);
        let expected = Cell::new(seed);
        let borrowed: &Cell<u64> = &local;
        let expected_ref: &Cell<u64> = &expected;
        let pinned_addr = ptr::from_ref(&local).addr();
        let _verify_on_drop = mem::DropGuard::new((), |()| {
            if ptr::from_ref(borrowed).addr() != pinned_addr || borrowed.get() != expected_ref.get()
            {
                record(Event::PinViolated(id));
            }
            borrowed.set(!expected_ref.get());
        });
        loop {
            let mut yield_now = true;
            poll_fn(|_| {
                if mem::take(&mut yield_now) {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            if ptr::from_ref(borrowed).addr() != pinned_addr || borrowed.get() != expected_ref.get()
            {
                record(Event::PinViolated(id));
                return;
            }
            let next = expected_ref.get().rotate_left(11) ^ 0xa5a5_a5a5_a5a5_a5a5;
            borrowed.set(next);
            expected_ref.set(next);
        }
    }
}

struct Scripted<C: Future<Output = ()>> {
    id: TaskId,
    script: Script,
    anchor: UnsafeCell<u64>,
    self_ptr: Option<*mut u64>,
    expected_magic: u64,
    coroutine: C,
    _alive: Alive<()>,
    _pin: PhantomPinned,
}

fn new_scripted(id: TaskId, script: Script) -> Scripted<impl Future<Output = ()>> {
    Scripted {
        id,
        script,
        anchor: UnsafeCell::new(0),
        self_ptr: None,
        expected_magic: (id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xd6e8_feb8_6659_fd93,
        coroutine: self_referential_coroutine(id),
        _alive: Alive::new(()),
        _pin: PhantomPinned,
    }
}

impl<C: Future<Output = ()>> Future for Scripted<C> {
    type Output = Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Output> {
        // SAFETY: `self` is never moved out of; `coroutine` is structurally pinned.
        let this = unsafe { self.get_unchecked_mut() };
        let id = this.id;
        let anchor_ptr = this.anchor.get();
        let ptr = match this.self_ptr {
            Some(ptr) => ptr,
            None => {
                // SAFETY: `anchor` is exclusively owned by this pinned future.
                unsafe { anchor_ptr.write(this.expected_magic) };
                this.self_ptr = Some(anchor_ptr);
                anchor_ptr
            }
        };
        if ptr != anchor_ptr {
            record(Event::PinViolated(id));
        } else {
            // SAFETY: `ptr == anchor_ptr` points to `this.anchor` in place.
            let actual = unsafe { ptr.read() };
            if actual != this.expected_magic {
                record(Event::PinViolated(id));
            }
            this.expected_magic = this.expected_magic.rotate_left(13) ^ 0x55aa_55aa_55aa_55aa;
            // SAFETY: `ptr == anchor_ptr` points to `this.anchor` in place.
            unsafe { ptr.write(this.expected_magic) };
        }
        // SAFETY: `coroutine` is structurally pinned inside `Self` and never moved.
        let poll_coroutine = unsafe { Pin::new_unchecked(&mut this.coroutine) }.poll(cx);
        debug_assert_eq!(poll_coroutine, Poll::Pending);

        record(Event::Polled(id));
        let (acts, outcome) = match this.script.steps.pop_front() {
            Some(PollStep { acts, outcome }) => (acts, outcome),
            None => (Vec::new(), Outcome::Ready),
        };
        for act in acts {
            match act {
                Act::KeepWaker => {
                    let waker = cx.waker().clone();
                    with_env(|env| env.wakers.borrow_mut()[id].push(waker));
                }
                Act::WakeSelf(SelfWake::ByRef) => cx.waker().wake_by_ref(),
                Act::WakeSelf(SelfWake::ByValue) => {
                    let waker = cx.waker().clone();
                    waker.wake();
                }
                Act::Apply(op) => with_env(|env| env.apply(&op)),
            }
        }
        match outcome {
            Outcome::Pending => Poll::Pending,
            Outcome::Ready => {
                let on_drop = mem::take(&mut this.script.on_output_drop);
                Poll::Ready(Output(Alive::new(id), on_drop))
            }
            // Doesn't run the panic hook, which would print for every case.
            Outcome::Panic => panic::resume_unwind(Box::new(ScriptedPanic)),
        }
    }
}

impl<C: Future<Output = ()>> Drop for Scripted<C> {
    fn drop(&mut self) {
        if let Some(ptr) = self.self_ptr {
            let anchor_ptr = self.anchor.get();
            if ptr != anchor_ptr {
                record(Event::PinViolated(self.id));
            } else {
                // SAFETY: `ptr == anchor_ptr` points to `self.anchor` in place.
                let actual = unsafe { ptr.read() };
                if actual != self.expected_magic {
                    record(Event::PinViolated(self.id));
                }
                // SAFETY: `ptr == anchor_ptr` points to `self.anchor` in place.
                unsafe { ptr.write(0) };
            }
        }
        record(Event::FutureDropped(self.id));
        for op in mem::take(&mut self.script.on_drop) {
            with_env(|env| env.apply(&op));
        }
    }
}

struct Output(Alive<TaskId>, Vec<Op>);

impl Drop for Output {
    fn drop(&mut self) {
        record(Event::OutputDropped(self.0.0));
        for op in mem::take(&mut self.1) {
            with_env(|env| env.apply(&op));
        }
    }
}

struct Factory {
    id: TaskId,
    script: Option<Script>,
    _alive: Alive<()>,
}

impl Factory {
    fn start(mut self) -> Scripted<impl Future<Output = ()>> {
        let mut script = self.script.take().unwrap();
        record(Event::FactoryCalled(self.id));
        for op in mem::take(&mut script.on_start) {
            with_env(|env| env.apply(&op));
        }
        new_scripted(self.id, script)
    }
}

impl Drop for Factory {
    fn drop(&mut self) {
        if let Some(mut script) = self.script.take() {
            record(Event::FactoryDropped(self.id));
            for op in mem::take(&mut script.on_drop) {
                with_env(|env| env.apply(&op));
            }
        }
    }
}

struct Notifier(Alive<()>);

impl Drop for Notifier {
    fn drop(&mut self) {
        record(Event::NotifyDropped);
    }
}

struct Awaiter(TaskId);

impl Wake for Awaiter {
    fn wake(self: Arc<Self>) {
        record(Event::AwaiterWoken(self.0));
    }
}

enum EnvSeed {
    PerTurn(SessionSeed<PerTurn>),
    Coalesced(SessionSeed<Coalesced>),
}

impl EnvSeed {
    fn start(self) -> EnvSession {
        match self {
            Self::PerTurn(seed) => EnvSession::PerTurn(seed.start()),
            Self::Coalesced(seed) => EnvSession::Coalesced(seed.start()),
        }
    }
}

enum EnvSession {
    PerTurn(LocalSession<PerTurn>),
    Coalesced(LocalSession<Coalesced>),
}

impl EnvSession {
    fn state(&self) -> &Rc<SessionState> {
        match self {
            Self::PerTurn(session) => &session.0,
            Self::Coalesced(session) => &session.0,
        }
    }

    fn executor(&self) -> LocalExecutor {
        match self {
            Self::PerTurn(session) => session.executor(),
            Self::Coalesced(session) => session.executor(),
        }
    }

    fn turn(&self, kind: PopKind) -> bool {
        match (self, kind) {
            (Self::PerTurn(session), PopKind::Any) => session.turn(),
            (Self::PerTurn(session), PopKind::Normal) => session.turn_kind(TurnKind::Normal),
            (Self::PerTurn(session), PopKind::Idle) => session.turn_kind(TurnKind::Idle),
            (Self::Coalesced(session), _) => session.turn(),
        }
    }

    fn pending_turns(&self) -> usize {
        match self {
            Self::PerTurn(session) => session.pending_turns(),
            Self::Coalesced(session) => session.pending_turns(),
        }
    }

    fn is_finished(&self) -> bool {
        match self {
            Self::PerTurn(session) => session.is_finished(),
            Self::Coalesced(session) => session.is_finished(),
        }
    }

    fn close(&self, cancelled: Cancelled) {
        match (self, cancelled) {
            (Self::PerTurn(session), Cancelled::AwaitPanics) => session.close(),
            (Self::PerTurn(session), Cancelled::AwaitPends) => session.close_at_exit(),
            (Self::Coalesced(session), Cancelled::AwaitPanics) => session.close(),
            (Self::Coalesced(session), Cancelled::AwaitPends) => session.close_at_exit(),
        }
    }
}

/// The session under test and everything the test holds on to. Nothing here
/// stays borrowed while the session is used, because its futures use it too.
struct Env {
    events: RefCell<Vec<Event>>,
    /// How many futures, factories, outputs and notifiers exist.
    alive: Cell<usize>,
    clock: Arc<TestClock>,
    epoch: Instant,
    seed: RefCell<Option<EnvSeed>>,
    session: OnceCell<EnvSession>,
    /// Keeps the session available for work from other threads.
    handle: RefCell<Option<SessionHandle>>,
    executor: RefCell<Option<LocalExecutor>>,
    tasks: RefCell<Vec<Option<SessionTask<Output>>>>,
    /// The wakers that each task's future handed out.
    wakers: RefCell<Vec<Vec<Waker>>>,
}

impl Env {
    /// Makes itself the running case until the returned guard is dropped.
    fn install(mode: Mode, notify_style: NotifyStyle) -> (Rc<Self>, impl Drop) {
        let runtime = TestRuntime::new(Default::default());
        let clock = runtime.scheduler().clock();
        let epoch = clock.now();
        let scheduler: Arc<dyn Scheduler> = runtime.scheduler().clone();
        let notifier = Notifier(Alive(()));
        let session_id = SessionId::next();
        let (seed, session, handle) = match notify_style {
            NotifyStyle::PerTurn => {
                let notify = move |dispatch| {
                    let Notifier(_) = &notifier;
                    record(Event::Notify(dispatch));
                };
                let owned = |lifetime, notify| {
                    let host = Box::new(ThreadHost);
                    EnvSession::PerTurn(LocalSession::with_host(
                        session_id,
                        scheduler.clone(),
                        host,
                        lifetime,
                        notify,
                    ))
                };
                match mode {
                    Mode::Owner => (None, Some(owned(Lifetime::Owner, notify)), None),
                    Mode::Work => (None, Some(owned(Lifetime::Work, notify)), None),
                    Mode::Seeded => {
                        let (handle, seed) =
                            SessionSeed::new(session_id, scheduler.clone(), notify);
                        (Some(EnvSeed::PerTurn(seed)), None, Some(handle))
                    }
                }
            }
            NotifyStyle::Coalesced => {
                let wake = move || {
                    let Notifier(_) = &notifier;
                    record(Event::Woken);
                };
                let owned = |lifetime, wake| {
                    let inbox = Inbox::with_wake(lifetime, wake);
                    let host = Box::new(ThreadHost);
                    EnvSession::Coalesced(LocalSession::from_inbox(
                        session_id,
                        scheduler.clone(),
                        host,
                        inbox,
                    ))
                };
                match mode {
                    Mode::Owner => (
                        None,
                        Some(EnvSession::Coalesced(LocalSession::with_wake(
                            scheduler.clone(),
                            wake,
                        ))),
                        None,
                    ),
                    Mode::Work => (None, Some(owned(Lifetime::Work, wake)), None),
                    Mode::Seeded => {
                        let (handle, seed) =
                            SessionSeed::with_wake(session_id, scheduler.clone(), wake);
                        (Some(EnvSeed::Coalesced(seed)), None, Some(handle))
                    }
                }
            }
        };
        let env = Rc::new(Self {
            events: RefCell::new(Vec::new()),
            alive: Cell::new(1),
            clock,
            epoch,
            seed: RefCell::new(seed),
            session: session.map(OnceCell::from).unwrap_or_default(),
            handle: RefCell::new(handle),
            executor: RefCell::new(None),
            tasks: RefCell::new(Vec::new()),
            wakers: RefCell::new(Vec::new()),
        });
        ENV.set(Some(env.clone()));
        (env, mem::DropGuard::new((), |()| drop(ENV.take())))
    }

    fn tasks_with_handle(&self) -> Vec<TaskId> {
        let tasks = self.tasks.borrow();
        let tasks = tasks.iter().enumerate();
        tasks
            .filter(|(_, task)| task.is_some())
            .map(|(id, _)| id)
            .collect()
    }

    fn tasks_with_wakers(&self) -> Vec<TaskId> {
        let wakers = self.wakers.borrow();
        let wakers = wakers.iter().enumerate();
        wakers
            .filter(|(_, wakers)| !wakers.is_empty())
            .map(|(id, _)| id)
            .collect()
    }

    fn take_task(&self, id: TaskId) -> SessionTask<Output> {
        self.tasks.borrow_mut()[id].take().unwrap()
    }

    fn apply(&self, op: &Op) {
        match op {
            Op::Start => {
                let seed = self.seed.take();
                if let Some(seed) = seed {
                    let started = self.session.set(seed.start());
                    assert!(started.is_ok());
                }
            }
            Op::Spawn(kind, script) => self.spawn(*kind, script.clone()),
            Op::Turn(kind) => self.turn(*kind),
            Op::Waker(index, op) => {
                if let Some(id) = pick(index, self.tasks_with_wakers()) {
                    self.waker(id, *op);
                }
            }
            Op::PollTask(index) => {
                if let Some(id) = pick(index, self.tasks_with_handle()) {
                    self.poll_task(id);
                }
            }
            Op::DropTask(index) => {
                if let Some(id) = pick(index, self.tasks_with_handle()) {
                    drop(self.take_task(id));
                }
            }
            Op::DetachTask(index) => {
                if let Some(id) = pick(index, self.tasks_with_handle()) {
                    self.take_task(id).detach();
                }
            }
            Op::AdvanceClock(duration) => self.clock.advance(*duration),
            Op::AcquireHandle => {
                if let Some(session) = self.session.get() {
                    let previous = self.handle.replace(Some(session.state().handle()));
                    drop(previous);
                }
            }
            Op::DropHandle => {
                let handle = self.handle.take();
                drop(handle);
            }
            Op::CancelAll => {
                let handle = self.handle.take();
                if let Some(handle) = handle {
                    handle.cancel_all();
                }
            }
            Op::AcquireExecutor => {
                if let Some(session) = self.session.get() {
                    let previous = self.executor.replace(Some(session.executor()));
                    drop(previous);
                }
            }
            Op::DropExecutor => {
                let executor = self.executor.take();
                drop(executor);
            }
            Op::RearmWake => {
                if let Some(EnvSession::Coalesced(session)) = self.session.get() {
                    let status = session.rearm_wake();
                    record(Event::Rearmed(status));
                }
            }
            Op::RearmOrWake => {
                if let Some(EnvSession::Coalesced(session)) = self.session.get() {
                    session.rearm_or_wake();
                }
            }
            Op::Close(cancelled) => {
                let seed = self.seed.take();
                drop(seed);
                if let Some(session) = self.session.get() {
                    session.close(*cancelled);
                }
            }
        }
    }

    fn spawn(&self, kind: SpawnKind, script: Script) {
        let session = self.session.get();
        let handle = match (kind, session) {
            (SpawnKind::Local(_), Some(_)) => None,
            (SpawnKind::Local(_), None) => return,
            (SpawnKind::Remote { .. }, Some(session)) => Some(session.state().handle()),
            (SpawnKind::Remote { .. }, None) => match self.handle.borrow().clone() {
                Some(handle) => Some(handle),
                None => return,
            },
        };
        // A future that is rejected applies its operations before the spawn
        // returns, so the task has to exist by then.
        let id = {
            let mut tasks = self.tasks.borrow_mut();
            tasks.push(None);
            self.wakers.borrow_mut().push(Vec::new());
            tasks.len() - 1
        };
        let task = match kind {
            SpawnKind::Local(dispatch) => {
                let future = new_scripted(id, script);
                session.unwrap().state().spawn(future, dispatch)
            }
            SpawnKind::Remote { panic_to_awaiter } => {
                let panic_target = if panic_to_awaiter {
                    PanicTarget::Awaiter
                } else {
                    PanicTarget::Session
                };
                let factory = Factory {
                    id,
                    script: Some(script),
                    _alive: Alive::new(()),
                };
                handle
                    .unwrap()
                    .spawn(panic_target, move |_| factory.start())
            }
        };
        self.tasks.borrow_mut()[id] = Some(task);
    }

    fn turn(&self, kind: PopKind) {
        let Some(session) = self.session.get() else {
            return;
        };
        match panic::catch_unwind(AssertUnwindSafe(|| session.turn(kind))) {
            Ok(ran) => record(Event::TurnRan(ran)),
            Err(payload) if payload.is::<ScriptedPanic>() => record(Event::TurnUnwound),
            Err(payload) => panic::resume_unwind(payload),
        }
    }

    fn waker(&self, id: TaskId, op: WakerOp) {
        let waker = self.wakers.borrow_mut()[id].pop().unwrap();
        let kept = match op {
            WakerOp::WakeByRef => {
                waker.wake_by_ref();
                vec![waker]
            }
            WakerOp::Wake => {
                waker.wake();
                Vec::new()
            }
            WakerOp::Clone => vec![waker.clone(), waker],
            WakerOp::Drop => {
                drop(waker);
                Vec::new()
            }
        };
        self.wakers.borrow_mut()[id].extend(kept);
    }

    fn poll_task(&self, id: TaskId) {
        let mut task = self.take_task(id);
        let waker = Waker::from(Arc::new(Awaiter(id)));
        let mut cx = Context::from_waker(&waker);
        let polled = panic::catch_unwind(AssertUnwindSafe(|| task.poll_output(&mut cx)));
        let (polled, output) = match polled {
            Ok(Poll::Pending) => {
                self.tasks.borrow_mut()[id] = Some(task);
                (HandlePoll::Pending, None)
            }
            Ok(Poll::Ready(Ok(output))) => {
                assert_eq!(output.0.0, id);
                (HandlePoll::Output, Some(output))
            }
            Ok(Poll::Ready(Err(cancelled))) => (HandlePoll::Cancelled(cancelled), None),
            Err(payload) if payload.is::<ScriptedPanic>() => (HandlePoll::Panicked, None),
            Err(payload) => panic::resume_unwind(payload),
        };
        record(Event::HandlePolled(id, polled));
        drop(output);
    }
}

/// Checks what the last operation did and the state it left behind.
fn verify(model: &mut Model, env: &Env) -> Result<(), TestCaseError> {
    let events = env.events.take();
    prop_assert_eq!(events, mem::take(&mut model.events));

    prop_assert_eq!(env.seed.borrow().is_some(), model.seed);
    prop_assert_eq!(env.session.get().is_some(), model.session);
    if let Some(session) = env.session.get() {
        let state = session.state();
        let closed = model.phase == Phase::Closed;
        let out_of_work = !model.executor && model.is_out_of_work();
        let pending_turns = match model.phase {
            Phase::Open => model.queue.len(),
            Phase::CancelRequested => 1,
            Phase::Closing | Phase::Closed => 0,
        };
        prop_assert_eq!(state.tasks.get().len, model.started.len());
        prop_assert_eq!(state.is_closed(), closed);
        prop_assert_eq!(state.inbox.is_closed(), closed);
        prop_assert_eq!(session.is_finished(), closed || out_of_work);
        prop_assert_eq!(session.pending_turns(), pending_turns);
        if let EnvSession::PerTurn(per_turn) = session {
            let (pending_idle_turns, next_idle_turn) = match model.phase {
                Phase::Open => {
                    let idle_deadlines: Vec<Option<Duration>> = model
                        .queue
                        .iter()
                        .filter_map(|(_, lane)| match lane {
                            Lane::Normal => None,
                            Lane::Idle { deadline } => Some(*deadline),
                        })
                        .collect();
                    let next_idle = match idle_deadlines.iter().flatten().min() {
                        Some(earliest) => NextIdleTurn::Deadline(env.epoch + *earliest),
                        None if !idle_deadlines.is_empty() => NextIdleTurn::Untimed,
                        None => NextIdleTurn::Empty,
                    };
                    (idle_deadlines.len(), next_idle)
                }
                Phase::CancelRequested | Phase::Closing | Phase::Closed => (0, NextIdleTurn::Empty),
            };
            prop_assert_eq!(per_turn.pending_idle_turns(), pending_idle_turns);
            prop_assert_eq!(per_turn.next_idle_turn(), next_idle_turn);
        }
    }
    prop_assert_eq!(env.handle.borrow().is_some(), model.handle);
    prop_assert_eq!(env.executor.borrow().is_some(), model.executor);
    let tasks = env.tasks.borrow();
    let wakers = env.wakers.borrow();
    prop_assert_eq!(tasks.len(), model.tasks.len());
    for (id, task) in model.tasks.iter().enumerate() {
        prop_assert_eq!(tasks[id].is_some(), task.handle);
        if let Some(handle) = &tasks[id] {
            prop_assert_eq!(handle.is_finished(), task.stage == Stage::Finished);
        }
        prop_assert_eq!(wakers[id].len(), task.wakers);
        for waker in &wakers[id] {
            prop_assert!(waker.will_wake(&wakers[id][0]));
        }
    }
    Ok(())
}

/// Applies `ops`, then lets go of everything and checks that nothing is left.
///
/// A seeded session starts after `starts_after` operations, if there are as
/// many.
fn check(
    mode: Mode,
    notify_style: NotifyStyle,
    ops: &[Op],
    starts_after: usize,
    close_first: bool,
) -> Result<(), TestCaseError> {
    let mut model = Model::new(mode, notify_style);
    let (env, _uninstall) = Env::install(mode, notify_style);
    let apply = |op: &Op, model: &mut Model| {
        model.apply(op);
        env.apply(op);
        verify(model, &env)
    };
    for (index, op) in ops.iter().enumerate() {
        if index == starts_after {
            apply(&Op::Start, &mut model)?;
        }
        apply(op, &mut model)?;
    }

    let release = |model: &mut Model| {
        for id in 0..model.tasks.len() {
            for _ in 0..model.tasks[id].wakers {
                model.waker(id, WakerOp::Drop);
                env.waker(id, WakerOp::Drop);
                verify(model, &env)?;
            }
            if model.tasks[id].handle {
                model.release_task(id, true);
                drop(env.take_task(id));
                verify(model, &env)?;
            }
        }
        apply(&Op::DropExecutor, model)?;
        apply(&Op::DropHandle, model)
    };
    if !close_first {
        release(&mut model)?;
    }
    apply(&Op::Close(Cancelled::AwaitPanics), &mut model)?;
    // Futures can hand out handles and wakers while the session closes.
    release(&mut model)?;
    prop_assert_eq!(env.alive.get(), 0);
    Ok(())
}

fn dispatch() -> impl Strategy<Value = LocalDispatch> {
    prop_oneof![
        3 => Just(LocalDispatch::Normal),
        1 => Just(LocalDispatch::WhenIdle { timeout: None }),
        2 => (0..4u64).prop_map(|timeout| LocalDispatch::WhenIdle {
            timeout: Some(Duration::from_millis(10 * timeout)),
        }),
    ]
}

/// Scripts apply operations of their own, whose scripts are `nesting - 1` deep.
fn script(nesting: u32) -> BoxedStrategy<Script> {
    let self_wake = prop_oneof![Just(SelfWake::ByRef), Just(SelfWake::ByValue)];
    let outcome = prop_oneof![
        4 => Just(Outcome::Pending),
        2 => Just(Outcome::Ready),
        1 => Just(Outcome::Panic),
    ];
    let act = prop_oneof![
        2 => Just(Act::KeepWaker),
        1 => self_wake.prop_map(Act::WakeSelf),
    ];
    let (act, ops) = match nesting.checked_sub(1) {
        Some(nesting) => (
            prop_oneof![2 => act, 3 => op(nesting).prop_map(Act::Apply)].boxed(),
            prop_oneof![3 => Just(Vec::new()), 1 => vec(op(nesting), 1..3)].boxed(),
        ),
        None => (act.boxed(), Just(Vec::new()).boxed()),
    };
    let step = (vec(act, 0..3), outcome).prop_map(|(acts, outcome)| PollStep { acts, outcome });
    (ops.clone(), vec(step, 0..4), ops.clone(), ops)
        .prop_map(|(on_start, steps, on_drop, on_output_drop)| Script {
            on_start,
            steps: steps.into(),
            on_drop,
            on_output_drop,
        })
        .boxed()
}

fn op(nesting: u32) -> BoxedStrategy<Op> {
    let spawn_kind = prop_oneof![
        2 => dispatch().prop_map(SpawnKind::Local),
        1 => any::<bool>().prop_map(|panic_to_awaiter| SpawnKind::Remote { panic_to_awaiter }),
    ];
    let pop_kind = || {
        prop_oneof![
            2 => Just(PopKind::Any),
            1 => Just(PopKind::Normal),
            1 => Just(PopKind::Idle),
        ]
    };
    let waker_op = prop_oneof![
        2 => Just(WakerOp::WakeByRef),
        2 => Just(WakerOp::Wake),
        1 => Just(WakerOp::Clone),
        2 => Just(WakerOp::Drop),
    ];
    prop_oneof![
        10 => (spawn_kind, script(nesting)).prop_map(|(kind, script)| Op::Spawn(kind, script)),
        16 => pop_kind().prop_map(Op::Turn),
        10 => (any::<Index>(), waker_op).prop_map(|(task, op)| Op::Waker(task, op)),
        5 => any::<Index>().prop_map(Op::PollTask),
        4 => any::<Index>().prop_map(Op::DropTask),
        3 => any::<Index>().prop_map(Op::DetachTask),
        3 => (1..30u64).prop_map(|millis| Op::AdvanceClock(Duration::from_millis(millis))),
        3 => Just(Op::AcquireHandle),
        2 => Just(Op::DropHandle),
        1 => Just(Op::CancelAll),
        2 => Just(Op::AcquireExecutor),
        2 => Just(Op::DropExecutor),
        3 => Just(Op::RearmWake),
        2 => Just(Op::RearmOrWake),
        1 => prop_oneof![Just(Cancelled::AwaitPanics), Just(Cancelled::AwaitPends)].prop_map(Op::Close),
    ]
    .boxed()
}

fn config() -> ProptestConfig {
    let config = ProptestConfig::default();
    if cfg!(miri) {
        // Miri is slow and has no file system to keep failures in.
        ProptestConfig {
            cases: 8,
            failure_persistence: None,
            ..config
        }
    } else if std::env::var_os("PROPTEST_CASES").is_some() {
        config
    } else {
        ProptestConfig {
            cases: 1024,
            ..config
        }
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn session_matches_model(
        mode in prop_oneof![Just(Mode::Owner), Just(Mode::Work), Just(Mode::Seeded)],
        notify_style in prop_oneof![Just(NotifyStyle::PerTurn), Just(NotifyStyle::Coalesced)],
        ops in vec(op(2), 0..48),
        starts_after in 0..12usize,
        close_first in any::<bool>(),
    ) {
        check(mode, notify_style, &ops, starts_after, close_first)?;
    }
}
