gpui: Stop `on_drop` guards from panicking when they are dropped while the app
is being read or updated. They now run afterwards, and are skipped if the app is
quitting or was released. Closing a window or reporting missing glyphs as the
app is released no longer panics either.
