use crate::{Instant, SystemTime};

pub trait Clock: Send + Sync {
    fn utc_now(&self) -> SystemTime;
    fn now(&self) -> Instant;
}
