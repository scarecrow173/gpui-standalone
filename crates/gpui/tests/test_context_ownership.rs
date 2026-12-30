#![cfg(feature = "test-support")]

use futures::{FutureExt as _, channel::oneshot};
use gpui::{AppAccessError, AppContext as _, Empty, TestAppContext, WindowContext as _, px, size};
use gpui_scheduler::TestRuntime;
use std::{
    cell::{Cell, RefCell},
    rc::{Rc, Weak},
    sync::Arc,
    time::Duration,
};

#[test]
fn text_is_literal_and_key_sequences_ignore_extra_whitespace() {
    let mut cx = TestAppContext::single();
    let mut window = cx.add_empty_window();
    let keys = Rc::new(RefCell::new(Vec::new()));
    let _subscription = cx.update(|app| {
        let keys = keys.clone();
        app.observe_keystrokes(move |event, _, _| keys.borrow_mut().push(event.keystroke.clone()))
    });

    window.simulate_input("A -é");
    let typed = keys.take();
    assert_eq!(typed.len(), 4);
    for (stroke, character) in typed.iter().zip(["A", " ", "-", "é"]) {
        assert_eq!(stroke.key_char.as_deref(), Some(character));
    }

    window.simulate_keystrokes("  left\t  right ");
    let sequence = keys.take();
    assert_eq!(sequence.len(), 2);
    assert_eq!(sequence[0].key, "left");
    assert_eq!(sequence[1].key, "right");
}

#[gpui::test]
fn visual_contexts_share_the_app_until_the_last_owner_drops(cx: &TestAppContext) {
    let mut app = cx.new_app();
    let (root, mut first) = app.add_window_view(|_, _| Empty);
    let mut second = app.add_empty_window();
    let window = first.window_handle().downcast::<Empty>().unwrap();
    let weak = app.to_async();
    drop(app);

    first.update(|_, app| {
        assert!(window.entity(app).is_err());
        assert!(matches!(
            weak.try_read(|_| ()),
            Err(AppAccessError::Borrowed { .. })
        ));
    });
    drop(first);
    second.update(|_, app| assert_eq!(window.entity(app).unwrap(), root));
    drop(root);
    drop(second);
    assert!(matches!(
        weak.try_read(|_| ()),
        Err(AppAccessError::Released)
    ));
}

#[gpui::test]
fn dropping_a_sibling_context_does_not_request_quit(cx: &TestAppContext) {
    let sibling = cx.new_app();
    let handle = sibling.application_handle().clone();
    let quit = Rc::new(Cell::new(false));
    let _subscription = sibling.read(|app| {
        let quit = quit.clone();
        app.on_app_quit(move |_| {
            quit.set(true);
            async {}
        })
    });

    drop(sibling);
    cx.run_until_parked();
    assert!(!quit.get());

    handle.update(|app| app.quit());
    cx.run_until_parked();
    assert!(quit.get());
}

#[gpui::test]
fn build_entity_accepts_an_application_handle(cx: &mut TestAppContext) {
    let first = cx.add_empty_window();
    let mut second = cx.add_empty_window();
    let mut app = cx.application_handle().clone();
    let view = first.window_handle().build_entity(&mut app, |_, _| Empty);
    view.update_in(&mut second, |_, window, _| {
        assert_eq!(window.window_handle(), first.window_handle());
    });
}

#[gpui::test]
fn scheduler_can_drive_an_independent_client_session(cx: &TestAppContext) {
    let driver = cx.driver().clone();
    let client = driver.foreground();
    let peer = TestAppContext::builder()
        .with_driver(driver.clone())
        .build();
    assert!(Arc::ptr_eq(driver.scheduler(), peer.scheduler()));
    assert_ne!(
        client.session_id(),
        peer.foreground_executor().as_ref().session_id()
    );

    let ready = Rc::new(Cell::new(false));
    let flag = ready.clone();
    client.spawn(async move { flag.set(true) }).detach();
    peer.run_until_parked();
    assert!(ready.get());
}

#[gpui::test]
fn renderer_creation_is_fallible_and_scoped_to_the_configured_app(cx: &TestAppContext) {
    let factory: gpui::HeadlessRendererFactory = Box::new(|| anyhow::bail!("renderer unavailable"));
    let peer = cx.new_app_builder().with_renderer_factory(factory).build();
    assert!(Arc::ptr_eq(cx.scheduler(), peer.scheduler()));
    let window_size = size(px(40.), px(20.));
    let Err(error) = peer.open_headless_window(window_size, |_, app| app.new(|_| Empty)) else {
        panic!("window opened despite renderer failure");
    };
    assert_eq!(error.to_string(), "renderer unavailable");

    let window = cx
        .open_headless_window(window_size, |_, app| app.new(|_| Empty))
        .unwrap();
    assert!(cx.platform().window(window.into()).is_some());
}

/// Parks a task that holds an executor, and so the scheduler, and returns a
/// handle to check whether it still exists.
fn park_task(cx: &TestAppContext) -> (Weak<()>, oneshot::Sender<()>) {
    let (wake, woken) = oneshot::channel::<()>();
    let resource = Rc::new(());
    let weak = Rc::downgrade(&resource);
    let executor = cx.executor();
    cx.foreground_executor()
        .spawn(async move {
            woken.await.ok();
            drop((resource, executor));
        })
        .detach();
    cx.run_until_parked();
    assert!(weak.upgrade().is_some());
    (weak, wake)
}

#[test]
fn last_standalone_context_cancels_pending_tasks() {
    let sharers: [fn(&TestAppContext) -> TestAppContext; 3] = [
        |cx| cx.clone(),
        |cx| cx.new_app(),
        |cx| cx.clone().add_empty_window().cx,
    ];
    for share in sharers {
        let cx = TestAppContext::single();
        let (task, _wake) = park_task(&cx);
        let app = cx.application_handle().clone();
        let owner = share(&cx);
        drop(cx);
        owner.run_until_parked();
        assert!(task.upgrade().is_some());

        drop(owner);
        assert!(task.upgrade().is_none());
        // The app is still usable, but its scheduler no longer accepts work.
        let late = app.read(|app| app.foreground_executor().spawn(async {}));
        assert!(late.fallible().now_or_never().unwrap().is_none());
    }
}

#[test]
fn context_on_a_supplied_scheduler_does_not_own_it() {
    let runtime = TestRuntime::new(Default::default());
    let cx = TestAppContext::builder()
        .with_driver(runtime.driver().clone())
        .build();
    let (task, _wake) = park_task(&cx);
    let app = cx.application_handle().clone();
    drop(cx);
    assert!(task.upgrade().is_some());
    drop(runtime);
    assert!(task.upgrade().is_none());
    drop(app);
}

#[gpui::test]
fn dropping_an_app_cancels_only_its_own_foreground_tasks(cx: &TestAppContext) {
    let peer = cx.new_app();
    let (own_task, _own_wake) = park_task(cx);
    let (peer_task, _peer_wake) = park_task(&peer);
    let timer_fired = Rc::new(Cell::new(false));
    let fired = timer_fired.clone();
    let timer = peer.executor().timer(Duration::from_secs(1));
    peer.foreground_executor()
        .spawn(async move {
            timer.await;
            fired.set(true);
        })
        .detach();
    let late_spawner = peer.foreground_executor().clone();
    let app = peer.application_handle().clone();

    drop(peer);
    assert!(peer_task.upgrade().is_some(), "the app is still running");

    drop(app);
    assert!(peer_task.upgrade().is_none());
    assert!(own_task.upgrade().is_some());
    cx.advance_clock(Duration::from_secs(2));
    assert!(!timer_fired.get());
    let late = late_spawner.spawn(async {}).fallible();
    assert!(late.now_or_never().unwrap().is_none());
}

#[gpui::test]
fn awaiting_a_task_of_a_dropped_app_stays_pending(cx: &TestAppContext) {
    let peer = cx.new_app();
    let mut parked = peer
        .foreground_executor()
        .spawn(std::future::pending::<()>());
    peer.run_until_parked();
    drop(peer);
    assert!((&mut parked).now_or_never().is_none());
}
