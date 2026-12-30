cfg_select! {
    any(target_os = "macos", target_os = "ios") => {
        use core_foundation::{
            base::TCFType,
            string::CFString,
        };
        use core_foundation_sys::{
            base::{Boolean, CFRelease, kCFAllocatorDefault},
            runloop::{
                CFRunLoopActivity, CFRunLoopAddCommonMode, CFRunLoopAddObserver,
                CFRunLoopAddSource, CFRunLoopGetMain, CFRunLoopObserverContext,
                CFRunLoopObserverCreate, CFRunLoopObserverInvalidate, CFRunLoopObserverRef,
                CFRunLoopRunInMode, CFRunLoopSourceContext, CFRunLoopSourceCreate,
                CFRunLoopSourceInvalidate, CFRunLoopSourceSignal, CFRunLoopStop, CFRunLoopWakeUp,
                kCFRunLoopBeforeSources, kCFRunLoopBeforeWaiting, kCFRunLoopCommonModes,
                kCFRunLoopDefaultMode, kCFRunLoopRunHandledSource, kCFRunLoopRunStopped,
            },
        };
        use futures::channel::oneshot;
        use gpui_platform_apple::AppleForegroundSession;
        use objc2::rc::{Retained, Weak as ObjCWeak};
        use objc2_foundation::{NSObject, NSThread};
        use std::{
            cell::{Cell, RefCell},
            ffi::c_void,
            future::poll_fn,
            rc::Rc,
            sync::{
                Arc, Barrier,
                atomic::{AtomicBool, AtomicUsize, Ordering},
                mpsc,
            },
            task::{Poll, Waker},
            time::Duration,
        };

        fn main() {
            use libtest_mimic::{Arguments, Trial};

            let mut args = Arguments::from_args();
            // The session belongs to the main thread, where a single test thread runs its tests.
            args.test_threads = Some(1);
            let cases: [(&str, fn()); 7] = [
                ("slice_budget_yields_to_other_run_loop_sources", slice_budget_yields_to_other_run_loop_sources),
                ("coalesced_burst_drains_multi_hop_chains_in_one_sources_pass", coalesced_burst_drains_multi_hop_chains_in_one_sources_pass),
                ("common_modes_added_after_session_creation_drive_foreground_tasks", common_modes_added_after_session_creation_drive_foreground_tasks),
                ("nested_run_loop_inside_task_services_queued_and_off_thread_tasks", nested_run_loop_inside_task_services_queued_and_off_thread_tasks),
                ("off_thread_spawn_wakes_a_sleeping_run_loop", off_thread_spawn_wakes_a_sleeping_run_loop),
                ("slice_drains_autoreleased_objective_c_objects_without_nsapp", slice_drains_autoreleased_objective_c_objects_without_nsapp),
                ("dropping_session_cancels_tasks_and_detaches_source_immediately", dropping_session_cancels_tasks_and_detaches_source_immediately),
            ];
            let trials = cases
                .into_iter()
                .map(|(name, run)| {
                    Trial::test(name, move || {
                        assert!(
                            NSThread::isMainThread_class(),
                            "foreground_session tests must run on the process main thread"
                        );
                        run();
                        Ok(())
                    })
                })
                .collect();
            libtest_mimic::run(&args, trials).exit();
        }

        /// How long a run loop waits for a task to stop it before the test fails.
        const RUN_LOOP_FAILURE_BOUND_SECONDS: f64 = 30.0;

        /// Foreground task bursts that exceed the slice budget must yield back to
        /// `CFRunLoop` so peer version-0 sources (like input events and `CADisplayLink`)
        /// get serviced before remaining queued tasks drain.
        fn slice_budget_yields_to_other_run_loop_sources() {
            struct PeerCtx {
                peer_ran: AtomicBool,
            }

            extern "C" fn record_peer_turn(info: *const c_void) {
                // SAFETY: `info` points to `peer_ctx` on the stack for the lifetime of `peer_source`.
                let ctx = unsafe { &*(info as *const PeerCtx) };
                ctx.peer_ran.store(true, Ordering::SeqCst);
            }

            let peer_ctx = PeerCtx {
                peer_ran: AtomicBool::new(false),
            };
            let mut peer_context = CFRunLoopSourceContext {
                version: 0,
                info: (&raw const peer_ctx).cast_mut().cast::<c_void>(),
                retain: None,
                release: None,
                copyDescription: None,
                equal: None,
                hash: None,
                schedule: None,
                cancel: None,
                perform: record_peer_turn,
            };
            // SAFETY: Creates and registers a stack-scoped source invalidated before return.
            let (run_loop, peer_source) = unsafe {
                let run_loop = CFRunLoopGetMain();
                assert!(!run_loop.is_null());
                let source = CFRunLoopSourceCreate(kCFAllocatorDefault, 0, &mut peer_context);
                assert!(!source.is_null());
                CFRunLoopAddSource(run_loop, source, kCFRunLoopCommonModes);
                (run_loop, source)
            };
            // SAFETY: `peer_source` came from `CFRunLoopSourceCreate` above and is released only here.
            let _cleanup_peer = gpui_util::defer(|| unsafe {
                CFRunLoopSourceInvalidate(peer_source);
                CFRelease(peer_source.cast());
            });

            // A zero budget yields after one turn per slice without any wall-clock sleep,
            // even when many tasks are already queued in the burst.
            let session = AppleForegroundSession::with_slice_budget(Duration::ZERO);
            let ran_count = Rc::new(Cell::new(0usize));
            let count_when_peer_ran = Arc::new(AtomicUsize::new(usize::MAX));

            let total_tasks = 32usize;
            let peer_ctx_addr = (&raw const peer_ctx) as usize;
            let peer_source_addr = peer_source as usize;
            let run_loop_addr = run_loop as usize;

            for index in 0..total_tasks {
                let ran_count = ran_count.clone();
                let count_when_peer_ran = count_when_peer_ran.clone();
                session
                    .executor()
                    .spawn(async move {
                        let current = ran_count.get() + 1;
                        ran_count.set(current);
                        if index == 0 {
                            // Signal the peer source during the first task of an already-queued burst.
                            // SAFETY: The addresses are the peer source, which `_cleanup_peer` releases only after the
                            // run loop below has returned, and the main run loop, which lives as long as the process.
                            unsafe {
                                CFRunLoopSourceSignal(peer_source_addr as *mut _);
                                CFRunLoopWakeUp(run_loop_addr as *mut _);
                            }
                        }
                        // SAFETY: `peer_ctx_addr` points to `peer_ctx`, which outlives the run loop calls that poll this task.
                        let peer_has_run = unsafe {
                            (&*(peer_ctx_addr as *const PeerCtx))
                                .peer_ran
                                .load(Ordering::SeqCst)
                        };
                        if peer_has_run {
                            let _ = count_when_peer_ran.compare_exchange(
                                usize::MAX,
                                current - 1,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            );
                        }
                        if current == total_tasks {
                            // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                            // stopped from any thread.
                            unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                        }
                    })
                    .detach();
            }

            for _ in 0..64 {
                if ran_count.get() == total_tasks {
                    break;
                }
                // SAFETY: Runs the main run loop until all tasks complete.
                unsafe {
                    CFRunLoopRunInMode(kCFRunLoopDefaultMode, 0.2, false as Boolean);
                }
            }
            assert_eq!(ran_count.get(), total_tasks, "not all queued tasks completed");

            drop(session);
            assert!(
                peer_ctx.peer_ran.load(Ordering::SeqCst),
                "peer CFRunLoopSource never ran",
            );
            let turns_before_peer = count_when_peer_ran.load(Ordering::SeqCst);
            assert!(
                turns_before_peer <= 2,
                "foreground burst ran {turns_before_peer} of {total_tasks} queued turns before yielding to peer CFRunLoopSource",
            );
        }

        /// Within the slice budget, a burst of spawns and multi-hop `.await` chains
        /// coalesces onto `CFRunLoop`'s sources phase and drains to completion in a
        /// single `kCFRunLoopBeforeSources` pass.
        fn coalesced_burst_drains_multi_hop_chains_in_one_sources_pass() {
            extern "C" fn count_sources_pass(
                _observer: CFRunLoopObserverRef,
                _activity: CFRunLoopActivity,
                info: *mut c_void,
            ) {
                // SAFETY: `info` points to `passes` for the observer's lifetime.
                let passes = unsafe { &*(info as *const AtomicUsize) };
                passes.fetch_add(1, Ordering::SeqCst);
            }

            let passes = AtomicUsize::new(0);
            let mut observer_context = CFRunLoopObserverContext {
                version: 0,
                info: (&raw const passes).cast_mut().cast::<c_void>(),
                retain: None,
                release: None,
                copyDescription: None,
            };
            // SAFETY: Registers a stack-scoped observer invalidated before return.
            let (run_loop, observer) = unsafe {
                let run_loop = CFRunLoopGetMain();
                let observer = CFRunLoopObserverCreate(
                    kCFAllocatorDefault,
                    kCFRunLoopBeforeSources,
                    true as Boolean,
                    0,
                    count_sources_pass,
                    &mut observer_context,
                );
                assert!(!observer.is_null());
                CFRunLoopAddObserver(run_loop, observer, kCFRunLoopCommonModes);
                (run_loop, observer)
            };
            // SAFETY: `observer` came from `CFRunLoopObserverCreate` above and is released only here.
            let _cleanup_observer = gpui_util::defer(|| unsafe {
                CFRunLoopObserverInvalidate(observer);
                CFRelease(observer.cast());
            });

            // The real slice budget would split this work across passes on a slow machine.
            let session = AppleForegroundSession::with_slice_budget(Duration::MAX);
            let executor = session.executor().clone();
            let completed = Rc::new(Cell::new(0usize));

            for _ in 0..32 {
                let completed = completed.clone();
                executor
                    .spawn(async move {
                        completed.set(completed.get() + 1);
                    })
                    .detach();
            }

            let done = Rc::new(Cell::new(false));
            let run_loop_addr = run_loop as usize;
            executor
                .spawn({
                    let executor = executor.clone();
                    let done = done.clone();
                    async move {
                        let mut rx = {
                            let (tx, rx) = oneshot::channel::<usize>();
                            tx.send(0).unwrap();
                            rx
                        };
                        for _ in 0..16 {
                            let value = rx.await.unwrap();
                            let (next_tx, next_rx) = oneshot::channel();
                            executor
                                .spawn(async move {
                                    next_tx.send(value + 1).unwrap();
                                })
                                .detach();
                            rx = next_rx;
                        }
                        assert_eq!(rx.await.unwrap(), 16);
                        assert_eq!(completed.get(), 32);
                        done.set(true);
                        // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                        // stopped from any thread.
                        unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                    }
                })
                .detach();

            // `returnAfterSourceHandled = true` runs at most one sources0 pass!
            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            let status = unsafe {
                CFRunLoopRunInMode(kCFRunLoopDefaultMode, 5.0, true as Boolean)
            };
            assert_eq!(status, kCFRunLoopRunHandledSource);
            assert!(
                done.get(),
                "expected burst and 16-hop chain to drain in a single Sources0 pass"
            );
            assert_eq!(passes.load(Ordering::SeqCst), 1);
        }

        /// Modes added to `kCFRunLoopCommonModes` *after* `AppleForegroundSession::new()`
        /// (mirroring AppKit registering `NSEventTrackingRunLoopMode` and
        /// `NSModalPanelRunLoopMode` during `NSApplication` initialization) must still
        /// receive foreground wakes.
        fn common_modes_added_after_session_creation_drive_foreground_tasks() {
            let session = AppleForegroundSession::new();
            let custom_mode = CFString::new("dev.zed.gpui.test.late_common_mode");
            // SAFETY: Adds a valid `CFStringRef` mode to the main run loop's common modes.
            let run_loop = unsafe {
                let run_loop = CFRunLoopGetMain();
                CFRunLoopAddCommonMode(run_loop, custom_mode.as_concrete_TypeRef());
                run_loop
            };

            let ran_local = Rc::new(Cell::new(false));
            session
                .executor()
                .spawn({
                    let ran_local = ran_local.clone();
                    async move {
                        ran_local.set(true);
                    }
                })
                .detach();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            unsafe {
                CFRunLoopRunInMode(custom_mode.as_concrete_TypeRef(), 5.0, true as Boolean);
            }
            assert!(ran_local.get(), "local task did not run in late-added common mode");

            let ran_remote = Arc::new(AtomicBool::new(false));
            let send_executor = session.executor().to_send();
            let run_loop_addr = run_loop as usize;
            let ready = Arc::new(Barrier::new(2));
            let worker = {
                let ran_remote = ran_remote.clone();
                let ready = ready.clone();
                std::thread::spawn(move || {
                    ready.wait();
                    send_executor
                        .spawn(async move {
                            ran_remote.store(true, Ordering::SeqCst);
                            // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                            // stopped from any thread.
                            unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                        })
                        .detach();
                })
            };
            ready.wait();
            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            unsafe {
                CFRunLoopRunInMode(
                    custom_mode.as_concrete_TypeRef(),
                    RUN_LOOP_FAILURE_BOUND_SECONDS,
                    false as Boolean,
                );
            }
            worker.join().unwrap();
            assert!(
                ran_remote.load(Ordering::SeqCst),
                "off-thread task did not run in late-added common mode"
            );
        }

        /// If a foreground task synchronously enters a nested `CFRunLoop` invocation
        /// (such as a modal panel, popup menu, or drag tracking loop), tasks already
        /// queued behind it and tasks woken from background threads during the nested
        /// loop must still run before the nested loop exits.
        fn nested_run_loop_inside_task_services_queued_and_off_thread_tasks() {
            let session = AppleForegroundSession::new();
            let nested_mode = CFString::new("dev.zed.gpui.test.nested_modal_mode");
            // SAFETY: Called on the main thread. The run loop copies the name of `nested_mode`.
            let run_loop = unsafe {
                let run_loop = CFRunLoopGetMain();
                CFRunLoopAddCommonMode(run_loop, nested_mode.as_concrete_TypeRef());
                run_loop
            };

            let events = Rc::new(RefCell::new(Vec::<&'static str>::new()));
            let queued_behind_ran = Rc::new(Cell::new(false));
            let off_thread_ran = Arc::new(AtomicBool::new(false));
            let send_executor = session.executor().to_send();
            let entered_nested = Arc::new(Barrier::new(2));

            let run_loop_addr = run_loop as usize;
            let worker = {
                let entered_nested = entered_nested.clone();
                let off_thread_ran = off_thread_ran.clone();
                std::thread::spawn(move || {
                    entered_nested.wait();
                    send_executor
                        .spawn(async move {
                            off_thread_ran.store(true, Ordering::SeqCst);
                            // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                            // stopped from any thread.
                            unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                        })
                        .detach();
                })
            };

            // Task 1 enters a nested run loop synchronously during its first poll.
            let outer_done = Rc::new(Cell::new(false));
            session
                .executor()
                .spawn({
                    let events = events.clone();
                    let queued_behind_ran = queued_behind_ran.clone();
                    let outer_done = outer_done.clone();
                    async move {
                        events.borrow_mut().push("task1:enter_nested");
                        entered_nested.wait();
                        // The off-thread task is queued behind task 2 and stops this loop.
                        // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
                        unsafe {
                            CFRunLoopRunInMode(
                                nested_mode.as_concrete_TypeRef(),
                                RUN_LOOP_FAILURE_BOUND_SECONDS,
                                false as Boolean,
                            );
                        }
                        assert!(
                            queued_behind_ran.get() && off_thread_ran.load(Ordering::SeqCst),
                            "nested run loop failed to service foreground tasks (queued={}, remote={})",
                            queued_behind_ran.get(),
                            off_thread_ran.load(Ordering::SeqCst),
                        );
                        events.borrow_mut().push("task1:exit_nested");
                        outer_done.set(true);
                        // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                        // stopped from any thread.
                        unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                    }
                })
                .detach();

            // Task 2 is already queued in the inbox behind Task 1 before the slice starts.
            session
                .executor()
                .spawn({
                    let events = events.clone();
                    async move {
                        events.borrow_mut().push("task2:during_nested");
                        queued_behind_ran.set(true);
                    }
                })
                .detach();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            unsafe {
                CFRunLoopRunInMode(
                    kCFRunLoopDefaultMode,
                    RUN_LOOP_FAILURE_BOUND_SECONDS,
                    false as Boolean,
                );
            }
            worker.join().unwrap();
            assert!(outer_done.get(), "outer task never completed");

            assert_eq!(
                events.borrow().as_slice(),
                ["task1:enter_nested", "task2:during_nested", "task1:exit_nested"],
            );

            // Verify the session remains armed and functional after unwinding back out.
            let after_nested = Rc::new(Cell::new(false));
            session
                .executor()
                .spawn({
                    let after_nested = after_nested.clone();
                    async move {
                        after_nested.set(true);
                        // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                        // stopped from any thread.
                        unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                    }
                })
                .detach();
            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            unsafe {
                CFRunLoopRunInMode(
                    kCFRunLoopDefaultMode,
                    RUN_LOOP_FAILURE_BOUND_SECONDS,
                    false as Boolean,
                );
            }
            assert!(after_nested.get(), "post-nested task never ran");
        }

        /// A task spawned from another thread while the main run loop sleeps must wake
        /// it. Signalling the source isn't enough: a sleeping run loop only looks at
        /// its sources again once something wakes it.
        fn off_thread_spawn_wakes_a_sleeping_run_loop() {
            extern "C" fn release_worker(
                _observer: CFRunLoopObserverRef,
                _activity: CFRunLoopActivity,
                info: *mut c_void,
            ) {
                // SAFETY: `info` points to `about_to_sleep` for the observer's lifetime.
                let about_to_sleep = unsafe { &*(info as *const mpsc::Sender<()>) };
                about_to_sleep.send(()).ok();
            }

            let session = AppleForegroundSession::new();
            let (about_to_sleep, asleep) = mpsc::channel::<()>();
            let mut observer_context = CFRunLoopObserverContext {
                version: 0,
                info: (&raw const about_to_sleep).cast_mut().cast::<c_void>(),
                retain: None,
                release: None,
                copyDescription: None,
            };
            // SAFETY: Registers a stack-scoped observer invalidated before return.
            let (run_loop, observer) = unsafe {
                let run_loop = CFRunLoopGetMain();
                let observer = CFRunLoopObserverCreate(
                    kCFAllocatorDefault,
                    kCFRunLoopBeforeWaiting,
                    true as Boolean,
                    0,
                    release_worker,
                    &mut observer_context,
                );
                assert!(!observer.is_null());
                CFRunLoopAddObserver(run_loop, observer, kCFRunLoopCommonModes);
                (run_loop, observer)
            };
            // SAFETY: `observer` came from `CFRunLoopObserverCreate` above and is released only here.
            let _cleanup_observer = gpui_util::defer(|| unsafe {
                CFRunLoopObserverInvalidate(observer);
                CFRelease(observer.cast());
            });

            let ran = Arc::new(AtomicBool::new(false));
            let send_executor = session.executor().to_send();
            let run_loop_addr = run_loop as usize;
            let worker = {
                let ran = ran.clone();
                std::thread::spawn(move || {
                    // The run loop has nothing left to do and is going to sleep.
                    asleep.recv().unwrap();
                    send_executor
                        .spawn(async move {
                            ran.store(true, Ordering::SeqCst);
                            // SAFETY: `run_loop_addr` is the main run loop, which lives as long as the process and can be
                            // stopped from any thread.
                            unsafe { CFRunLoopStop(run_loop_addr as *mut _) };
                        })
                        .detach();
                })
            };

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            let status = unsafe {
                CFRunLoopRunInMode(
                    kCFRunLoopDefaultMode,
                    RUN_LOOP_FAILURE_BOUND_SECONDS,
                    false as Boolean,
                )
            };
            worker.join().unwrap();
            assert_eq!(
                status, kCFRunLoopRunStopped,
                "the run loop slept through the off-thread spawn"
            );
            assert!(ran.load(Ordering::SeqCst));
        }

        /// Each turn drained inside a coalesced slice must pop its own autorelease pool
        /// (matching per-task GCD dispatch), rather than retaining temporary Objective-C
        /// objects across every subsequent turn in the burst.
        fn slice_drains_autoreleased_objective_c_objects_without_nsapp() {
            // Both turns must share a slice, which the real budget only makes likely.
            let session = AppleForegroundSession::with_slice_budget(Duration::MAX);
            let weak_slot: Rc<RefCell<Option<ObjCWeak<NSObject>>>> = Rc::new(RefCell::new(None));
            let leaked_into_next_turn = Rc::new(Cell::new(true));
            let second_ran = Rc::new(Cell::new(false));

            // Turn 1: autorelease an Objective-C object.
            session
                .executor()
                .spawn({
                    let weak_slot = weak_slot.clone();
                    async move {
                        let object = NSObject::new();
                        let weak = ObjCWeak::from_retained(&object);
                        let _ = Retained::autorelease_ptr(object);
                        assert!(
                            weak.load().is_some(),
                            "autoreleased object should stay alive during its own turn"
                        );
                        *weak_slot.borrow_mut() = Some(weak);
                    }
                })
                .detach();

            // Turn 2: runs in the same coalesced `CFRunLoopSource` slice.
            session
                .executor()
                .spawn({
                    let leaked_into_next_turn = leaked_into_next_turn.clone();
                    let second_ran = second_ran.clone();
                    async move {
                        let weak = weak_slot.borrow().clone().expect("turn 1 must have run");
                        leaked_into_next_turn.set(weak.load().is_some());
                        second_ran.set(true);
                    }
                })
                .detach();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            let status = unsafe {
                CFRunLoopRunInMode(kCFRunLoopDefaultMode, 0.2, true as Boolean)
            };
            assert_eq!(status, kCFRunLoopRunHandledSource);
            assert!(second_ran.get(), "second turn did not run in the same slice");
            assert!(
                !leaked_into_next_turn.get(),
                "autoreleased Objective-C object leaked into subsequent turn of the same slice"
            );
        }

        /// Dropping `AppleForegroundSession` must synchronously cancel queued and parked
        /// futures on the main thread and invalidate its run-loop source so no stale
        /// source callback runs afterward.
        fn dropping_session_cancels_tasks_and_detaches_source_immediately() {
            struct DropFlag(Rc<Cell<usize>>);
            impl Drop for DropFlag {
                fn drop(&mut self) {
                    assert!(NSThread::isMainThread_class());
                    self.0.set(self.0.get() + 1);
                }
            }

            let session = AppleForegroundSession::new();
            let executor = session.executor().clone();
            let send_executor = executor.to_send();
            let drops = Rc::new(Cell::new(0usize));

            // 1. Parked task holding `!Send` state and an external `Waker`.
            let held_waker: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
            let parked_flag = DropFlag(drops.clone());
            executor
                .spawn({
                    let held_waker = held_waker.clone();
                    async move {
                        let _flag = parked_flag;
                        poll_fn(|cx| {
                            if held_waker.borrow().is_none() {
                                *held_waker.borrow_mut() = Some(cx.waker().clone());
                                Poll::Pending
                            } else {
                                Poll::Ready(())
                            }
                        })
                        .await;
                    }
                })
                .detach();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            unsafe {
                CFRunLoopRunInMode(kCFRunLoopDefaultMode, 5.0, true as Boolean);
            }
            let waker = held_waker.borrow_mut().take().expect("parked task was polled");
            assert_eq!(drops.get(), 0);

            // 2. Queued unpolled task (signals the source, then we drop before pumping).
            let queued_flag = DropFlag(drops.clone());
            let ran_after_drop = Rc::new(Cell::new(false));
            executor
                .spawn({
                    let ran_after_drop = ran_after_drop.clone();
                    async move {
                        let _flag = queued_flag;
                        ran_after_drop.set(true);
                    }
                })
                .detach();

            drop(session);
            assert_eq!(
                drops.get(),
                2,
                "both parked and queued futures must drop synchronously when the session drops"
            );

            // Off-thread wakes and remote spawns after `Drop` must safely no-op.
            std::thread::spawn(move || {
                waker.wake();
                let _ = send_executor.spawn(async {});
            })
            .join()
            .unwrap();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            let status = unsafe {
                CFRunLoopRunInMode(kCFRunLoopDefaultMode, 0.0, true as Boolean)
            };
            assert_ne!(
                status, kCFRunLoopRunHandledSource,
                "invalidated session source must not fire after drop"
            );
            assert!(!ran_after_drop.get());

            // 3. Dropping `AppleForegroundSession` from inside one of its own running
            // tasks mid-slice must keep the active slice context alive, cancel queued
            // siblings, and detach cleanly. The sibling has to be queued behind the
            // dropping task in the same slice, which the real budget only makes likely.
            let self_drop_session = Rc::new(RefCell::new(Some(
                AppleForegroundSession::with_slice_budget(Duration::MAX),
            )));
            let self_drop_executor = self_drop_session
                .borrow()
                .as_ref()
                .unwrap()
                .executor()
                .clone();
            let sibling_drops = Rc::new(Cell::new(0usize));
            let sibling_ran = Rc::new(Cell::new(false));
            self_drop_executor
                .spawn({
                    let self_drop_session = self_drop_session.clone();
                    async move {
                        let _ = self_drop_session.borrow_mut().take();
                    }
                })
                .detach();
            let sibling_flag = DropFlag(sibling_drops.clone());
            self_drop_executor
                .spawn({
                    let sibling_ran = sibling_ran.clone();
                    async move {
                        let _flag = sibling_flag;
                        sibling_ran.set(true);
                    }
                })
                .detach();

            // SAFETY: Runs the main thread's run loop in a mode whose name outlives the call.
            let status = unsafe {
                CFRunLoopRunInMode(kCFRunLoopDefaultMode, 0.2, true as Boolean)
            };
            assert_eq!(status, kCFRunLoopRunHandledSource);
            assert!(self_drop_session.borrow().is_none());
            assert_eq!(sibling_drops.get(), 1);
            assert!(!sibling_ran.get());
        }
    }
    _ => {
        fn main() {}
    }
}
