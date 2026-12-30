gpui, gpui_scheduler: On macOS and iOS, and on dedicated threads on every
platform, `spawn_when_idle` now yields to ordinary tasks on the same thread,
where it ran them in spawn order before. While both kinds are queued, idle
tasks get one poll for every three ordinary ones. Linux, Windows and
`ThreadedDispatcher` already favored ordinary foreground tasks three to one by
picking at random, and now alternate in that fixed ratio.
