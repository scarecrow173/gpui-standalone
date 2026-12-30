use crate::BackgroundExecutor;
#[cfg(not(target_family = "wasm"))]
use gpui_scheduler::TestDriver;
use gpui_scheduler::{SharedRng, TestScheduler};
#[cfg(not(target_family = "wasm"))]
use std::time::Duration;
use std::{future::Future, ops::RangeInclusive};

/// Controls the deterministic scheduler behind a [`BackgroundExecutor`].
/// These methods panic on executors for which [`BackgroundExecutor::is_test`] is false.
pub trait TestBackgroundExecutorExt {
    /// Yield for a number of ticks chosen by the test scheduler's seeded RNG.
    fn simulate_random_delay(&self) -> impl Future<Output = ()> + Send + Sync + use<Self>;

    /// Run subsequent [`BackgroundExecutor::spawn_blocking`] closures on the native
    /// blocking pool for all executors sharing this scheduler. Other tasks stay on
    /// the test thread. Worker completion order is not deterministic. Await the
    /// returned tasks; `TestAppContext::run_until_parked` does not wait for external work.
    /// No separate call to [`Self::allow_parking`] is needed.
    #[cfg(not(target_family = "wasm"))]
    fn allow_blocking_threads(&self);

    /// Restore test-thread execution without cancelling previously submitted work.
    #[cfg(not(target_family = "wasm"))]
    fn forbid_blocking_threads(&self);

    /// Allow waiting for external wakeups without moving blocking work off the test thread.
    fn allow_parking(&self);

    /// Undo [`Self::allow_parking`].
    fn forbid_parking(&self);

    /// Set the range of ticks to run before timing out in `block_on`.
    fn set_block_on_ticks(&self, range: RangeInclusive<usize>);

    /// Return the scheduler's shared random number generator.
    fn rng(&self) -> SharedRng;

    /// Override the CPU count reported by all executors sharing this scheduler.
    fn set_num_cpus(&self, count: usize);
}

#[track_caller]
fn scheduler(executor: &BackgroundExecutor) -> &TestScheduler {
    executor
        .as_ref()
        .scheduler()
        .as_test()
        .expect("expected a test executor")
}

impl TestBackgroundExecutorExt for BackgroundExecutor {
    fn simulate_random_delay(&self) -> impl Future<Output = ()> + Send + Sync + use<> {
        scheduler(self).yield_random()
    }

    #[cfg(not(target_family = "wasm"))]
    fn allow_blocking_threads(&self) {
        scheduler(self).allow_blocking_threads();
    }

    #[cfg(not(target_family = "wasm"))]
    fn forbid_blocking_threads(&self) {
        scheduler(self).forbid_blocking_threads();
    }

    fn allow_parking(&self) {
        scheduler(self).allow_parking();
        if gpui_util::env_flag("GPUI_RUN_UNTIL_PARKED_LOG") {
            log::warn!("[gpui::executor] allow_parking: enabled");
        }
    }

    fn forbid_parking(&self) {
        scheduler(self).forbid_parking();
    }

    fn set_block_on_ticks(&self, range: RangeInclusive<usize>) {
        scheduler(self).set_timeout_ticks(range);
    }

    fn rng(&self) -> SharedRng {
        scheduler(self).rng()
    }

    fn set_num_cpus(&self, count: usize) {
        scheduler(self).set_num_cpus(count);
    }
}

#[cfg(not(target_family = "wasm"))]
pub(crate) async fn wait_for(
    driver: &TestDriver,
    timeout: Duration,
    mut ready: impl FnMut() -> bool,
) -> anyhow::Result<()> {
    let executor = driver.background();
    let start = executor.now();
    loop {
        driver.run();
        if ready() {
            return Ok(());
        }
        let remaining = timeout.saturating_sub(executor.now().duration_since(start));
        if remaining.is_zero() {
            anyhow::bail!("Timed out waiting for condition");
        }
        executor
            .timer(remaining.min(Duration::from_millis(10)))
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt as _;
    use std::{cell::Cell, pin::pin, rc::Rc};

    #[gpui::test]
    fn visual_wait_drains_ready_work_at_the_deadline(cx: &crate::TestAppContext) {
        let timeout = Duration::from_millis(5);
        let ready = Rc::new(Cell::new(false));
        let mut wait = pin!(wait_for(cx.driver(), timeout, || ready.get()));
        assert!(wait.as_mut().now_or_never().is_none());
        cx.advance_clock(timeout);
        let flag = ready.clone();
        cx.foreground_executor()
            .spawn(async move { flag.set(true) })
            .detach();
        assert!(matches!(wait.now_or_never(), Some(Ok(()))));
    }

    #[gpui::test]
    async fn visual_wait_polls_at_the_virtual_deadline(cx: &mut crate::TestAppContext) {
        let executor = cx.executor();
        let timeout = Duration::from_millis(13);
        let start = executor.now();
        assert!(wait_for(cx.driver(), timeout, || false).await.is_err());
        assert_eq!(executor.now().duration_since(start), timeout);
        let start = executor.now();
        wait_for(cx.driver(), timeout, || {
            executor.now().duration_since(start) == timeout
        })
        .await
        .unwrap();
    }
}
