gpui: Handle `PlatformInput::MouseCaptureLost` in exhaustive matches. When a
backend reports involuntary capture loss, `MouseCaptureLostEvent` cancels the
gesture without generating a mouse release, click, or drop. Backends that do
not implement `PlatformWindow::on_mouse_capture_lost` send no notification.
