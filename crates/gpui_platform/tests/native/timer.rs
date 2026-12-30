use crate::test;

use futures::FutureExt as _;
use gpui::AsyncApp;
use std::time::Duration;

#[test]
async fn a_timer_too_long_for_the_clock_stays_pending(cx: &mut AsyncApp) {
    let executor = cx.background_executor().clone();
    let never = executor.timer(Duration::MAX);
    executor.timer(Duration::from_millis(100)).await;
    assert!(never.now_or_never().is_none());
}
