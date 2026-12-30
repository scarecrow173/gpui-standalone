# gpui_scheduler

Task executors and deterministic scheduling for [GPUI](https://gpui.rs).

The deterministic test scheduler requires the `test-support` feature. Enable it
in your dev-dependencies:

```toml
[dev-dependencies]
gpui_scheduler = { version = "*", features = ["test-support"] }
```

`TestRuntime::once` runs a test with `SEED` (defaulting to `0`). Use
`TestRuntime::many` to exercise different task orderings and `SEED` to reproduce
a particular run. To keep a scheduler outside a closure, create a `TestRuntime`,
which cancels pending tasks when dropped.

Tests get a `TestDriver`, which runs tasks and creates local and background
executors. It stays on the test's thread. Other threads can share the
`TestScheduler` it derefs to (via `driver.scheduler()` for an
`Arc<TestScheduler>`), which holds the clock, the random number generator and
background work.

The test clock lets you advance time without waiting for real time to pass:

```rust
use gpui_scheduler::{Clock, TestRuntime};
use std::time::Duration;

TestRuntime::once(async |driver| {
    let clock = driver.clock();
    let start = clock.now();
    clock.advance(Duration::from_secs(60));
    assert_eq!(clock.now() - start, Duration::from_secs(60));
});
```

[API reference](https://docs.rs/gpui_scheduler)
