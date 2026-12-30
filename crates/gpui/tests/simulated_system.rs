//! Simulating system changes through the API that applications have.

#![cfg(feature = "test-support")]

use gpui::{Edges, TestAppContext, WindowAppearance, WindowInsets, px};
use std::{cell::RefCell, rc::Rc};

#[gpui::test]
fn windows_follow_the_system_appearance_unless_overridden(cx: &mut TestAppContext) {
    let mut window = cx.add_empty_window();
    let observed = Rc::new(RefCell::new(Vec::new()));
    let _subscription = window.update(|window, _| {
        let observed = observed.clone();
        window.observe_window_appearance(move |window, _| {
            observed.borrow_mut().push(window.appearance());
        })
    });
    let appearance = |cx: &mut TestAppContext| {
        cx.add_empty_window()
            .update(|window, _| window.appearance())
    };
    assert_eq!(appearance(cx), WindowAppearance::Light);

    for _ in 0..2 {
        cx.platform()
            .simulate_system_appearance_change(WindowAppearance::Dark);
        cx.run_until_parked();
    }
    assert_eq!(observed.take(), [WindowAppearance::Dark]);
    assert_eq!(cx.read(|cx| cx.window_appearance()), WindowAppearance::Dark);
    assert_eq!(appearance(cx), WindowAppearance::Dark);

    cx.update(|cx| cx.set_window_appearance(Some(WindowAppearance::Light)));
    cx.run_until_parked();
    assert_eq!(observed.take(), [WindowAppearance::Light]);
    cx.platform()
        .simulate_system_appearance_change(WindowAppearance::VibrantDark);
    cx.run_until_parked();
    assert!(observed.take().is_empty());
    assert_eq!(appearance(cx), WindowAppearance::Light);

    cx.update(|cx| cx.set_window_appearance(None));
    cx.run_until_parked();
    assert_eq!(observed.take(), [WindowAppearance::VibrantDark]);
}

#[gpui::test]
fn insets_change_the_fully_visible_bounds(cx: &mut TestAppContext) {
    let mut window = cx.add_empty_window();
    let before = window.update(|window, _| window.fully_visible_bounds());
    let insets = WindowInsets {
        ime: Edges {
            bottom: px(300.),
            ..Default::default()
        },
        ..Default::default()
    };
    window
        .platform_window()
        .simulate_insets_change(insets.clone());
    window.update(|window, _| {
        assert_eq!(window.insets(), insets);
        assert_eq!(
            window.fully_visible_bounds().size.height,
            before.size.height - px(300.)
        );
    });
}
