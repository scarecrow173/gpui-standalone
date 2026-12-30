gpui: `DisplayEvent`, `DrawOutcome`, `AppAccessError::Borrowed` and
`gpui_scheduler::DedicatedOptions` are no longer `#[non_exhaustive]`, so you
can match and destructure them in full. GPUI no longer uses the attribute. A
new variant or field now breaks the build instead of falling into a `_` arm.
Remove a `_` arm that follows every `DisplayEvent` variant, which Rust now
reports as unreachable.
