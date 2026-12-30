gpui, gpui_scheduler: `LEAK_BACKTRACE`, `GPUI_MEASUREMENTS`,
`GPUI_RUN_UNTIL_PARKED_LOG`, `PENDING_TRACES`, `DEBUG_SCHEDULER` and
`SCHEDULER_NONINTERACTIVE` now treat any value except an empty one, `0` and
`false` as on. `LEAK_BACKTRACE`, `DEBUG_SCHEDULER` and
`SCHEDULER_NONINTERACTIVE` used to turn on for `0` and `false` too, and the
last two even for an empty value. `SCHEDULER_NONINTERACTIVE` now also silences
the seed progress that `#[gpui::test]` prints.
