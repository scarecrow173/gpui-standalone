gpui: The hidden `gpui::queue` API no longer has
`PriorityQueueReceiver::is_empty`, `try_pop` and `try_iter` or the `TryIter`
iterator, and `PriorityQueueSender::spin_send` and
`PriorityQueueReceiver::spin_try_pop` now exist only on the web. Receive with
the blocking `pop` or `iter` on a thread that may park.
