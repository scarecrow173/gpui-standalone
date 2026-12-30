//! The `timeout` option of `requestIdleCallback`.

use std::time::Duration;

/// Returns the `timeout` that makes the browser stop waiting for idle time
/// once `remaining` has passed.
///
/// It is rounded up to whole milliseconds, so the callback doesn't run before
/// the deadline it was armed for. It is never 0, which the browser reads as
/// no timeout: a deadline that has passed would then wait for idle time like
/// untimed work.
pub(crate) fn idle_request_timeout_millis(remaining: Duration) -> u32 {
    remaining
        .as_nanos()
        .div_ceil(1_000_000)
        .clamp(1, u32::MAX as u128) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadlines_that_passed_or_are_about_to_keep_a_timeout() {
        // The browser reads a timeout of 0 as no timeout at all.
        assert_eq!(idle_request_timeout_millis(Duration::ZERO), 1);
        assert_eq!(idle_request_timeout_millis(Duration::from_nanos(1)), 1);
        assert_eq!(idle_request_timeout_millis(Duration::from_micros(999)), 1);
    }

    #[test]
    fn timeouts_do_not_fire_before_the_deadline() {
        assert_eq!(idle_request_timeout_millis(Duration::from_millis(5)), 5);
        assert_eq!(idle_request_timeout_millis(Duration::from_micros(5_001)), 6);
        assert_eq!(idle_request_timeout_millis(Duration::MAX), u32::MAX);
    }
}
