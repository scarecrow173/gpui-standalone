// Fork regression tests: independent of HWNDs, GPUs and display availability.
#[path = "../src/child_partition.rs"]
mod child_partition;
use child_partition::{Rect, visible_area};

#[test]
fn idle_hide_move_and_full_coverage_are_distinct() {
    let client = (0, 0, 9, 8);
    let visible = visible_area(client, &[(1, 1, 4, 4)]);
    assert_eq!(visible.as_ref().unwrap().len(), 4);
    assert_ne!(visible, visible_area(client, &[(1, 1, 7, 6)]));
    assert_eq!(visible_area(client, &[(-1, -1, 11, 9)]), Some(vec![]));
    assert_eq!(visible_area(client, &[(9, 0, 12, 8), (2, 1, 2, 4)]), None);
    assert_eq!(visible_area(client, &[]), None);
}

#[test]
fn clips_are_disjoint_and_cover_exactly_the_visible_pixels() {
    let client = (0, 0, 5, 4);
    let contains = |&(l, t, r, b): &Rect, x, y| l <= x && x < r && t <= y && y < b;
    let holes = [
        (-2, -1, 2, 2),
        (1, 1, 4, 3),
        (3, 1, 9, 4),
        (1, 2, 1, 4),
        client,
    ];
    for &a in &holes {
        for &b in &holes {
            for &c in &holes {
                let cutouts = [a, b, c];
                let clips = visible_area(client, &cutouts).unwrap_or_else(|| vec![client]);
                for &(l, t, r, b) in &clips {
                    assert!(l >= 0 && l < r && r <= 5 && t >= 0 && t < b && b <= 4);
                }
                for x in 0..5 {
                    for y in 0..4 {
                        let covered = clips.iter().filter(|r| contains(r, x, y)).count();
                        let hidden = cutouts.iter().any(|r| contains(r, x, y));
                        assert_eq!(covered, usize::from(!hidden));
                    }
                }
            }
        }
    }
}

#[test]
fn shaped_child_exposes_clipped_band_and_space_between_rectangles() {
    let parent = (0, 0, 20, 20);
    let child = (4, 3, 14, 13);
    let shape = [(0, 0, 5, 4), (0, 6, 5, 15)];
    for rtl in [false, true] {
        let holes: Vec<_> = shape
            .iter()
            .filter_map(|&r| child_partition::region_hole(child, r, rtl))
            .collect();
        let visible = visible_area(parent, &holes).unwrap();
        for x in 0..20 {
            for y in 0..20 {
                let on_child = (if rtl {
                    (9..14).contains(&x)
                } else {
                    (4..9).contains(&x)
                }) && ((3..7).contains(&y) || (9..13).contains(&y));
                assert_eq!(
                    visible
                        .iter()
                        .any(|&(l, t, r, b)| l <= x && x < r && t <= y && y < b),
                    !on_child
                );
            }
        }
    }
    assert!(child_partition::region_hole(child, (0, 0, 0, 10), false).is_none());
}
