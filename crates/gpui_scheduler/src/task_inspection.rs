//! Identities and point-in-time descriptions of spawned tasks.

use crate::{LocalDispatch, SpawnTime};
use std::{
    fmt,
    num::NonZeroU64,
    panic::Location,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

/// Identifies a spawned task within the process. Ids are never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(NonZeroU64);

impl TaskId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Relaxed);
        Self(NonZeroU64::new(id).expect("task ids don't wrap around"))
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// What a task was doing when a [`TaskSnapshot`] was taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TaskStatus {
    /// Woken and waiting for the session to give it a turn.
    Scheduled,
    /// Inside a poll. A snapshot only sees this when it is taken from that
    /// poll, or from an event loop nested in it.
    Polling,
    /// Its last poll was pending and nothing has woken it since.
    Idle,
    /// Cancelled, with its future still to be dropped on the session's thread.
    Cancelled,
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Scheduled => "scheduled",
            Self::Polling => "polling",
            Self::Idle => "idle",
            Self::Cancelled => "cancelled",
        })
    }
}

/// A task of a [`LocalSession`](crate::LocalSession) at one moment, from
/// [`LocalSession::tasks`](crate::LocalSession::tasks).
#[derive(Clone, Copy, Debug)]
pub struct TaskSnapshot {
    pub id: TaskId,
    /// The source location where the task was spawned.
    pub location: &'static Location<'static>,
    pub spawned: SpawnTime,
    /// When the session gives the task its turns.
    pub dispatch: LocalDispatch,
    pub status: TaskStatus,
    /// How often the task's future has been polled, saturating at `u32::MAX`.
    pub polls: u32,
}

impl fmt::Display for TaskSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            id,
            location,
            spawned: _,
            dispatch: _,
            status,
            polls,
        } = self;
        write!(
            f,
            "task {id} ({status}, polls: {polls}) spawned at {location}"
        )
    }
}
