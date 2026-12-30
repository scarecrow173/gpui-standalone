gpui: Fix timers and `block_with_timeout` for durations too long for the clock,
such as `Duration::MAX`. They used to panic, or on macOS and iOS a timer
completed at once.
