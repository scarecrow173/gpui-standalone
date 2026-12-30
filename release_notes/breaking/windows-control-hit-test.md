gpui: On Windows, custom title bars now hit-test the point Windows requests
instead of the last mouse position. `PlatformWindow` implementations that use
the `on_hit_test_window_control` callback must pass it the requested point in
logical client coordinates, as `Point<Pixels>`.
