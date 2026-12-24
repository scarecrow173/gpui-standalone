// Fork addition: partition in physical client pixels, using half-open bounds.
pub(super) type Rect = (i32, i32, i32, i32);

/// None means no effective holes, allowing the original full-frame visual.
/// An empty vector indicates full occlusion, not an unclipped visual.
pub(super) fn visible_area(client: Rect, holes: &[Rect]) -> Option<Vec<Rect>> {
    let mut parts = vec![client];
    for &(x0, y0, x1, y1) in holes {
        let mut next = Vec::new();
        for (l, t, r, b) in parts {
            let (il, it, ir, ib) = (l.max(x0), t.max(y0), r.min(x1), b.min(y1));
            if il >= ir || it >= ib {
                next.push((l, t, r, b));
                continue;
            }
            if t < it {
                next.push((l, t, r, it));
            }
            if ib < b {
                next.push((l, ib, r, b));
            }
            if l < il {
                next.push((l, it, il, ib));
            }
            if ir < r {
                next.push((ir, it, r, ib));
            }
        }
        parts = next;
        if parts.is_empty() {
            break;
        }
    }
    (parts.as_slice() != [client]).then_some(parts)
}

/// Convert a window-relative region rectangle to the GPUI parent's physical
/// client pixels. HWND regions are relative to the whole window, not its client.
pub(super) fn region_hole(child: Rect, region: Rect, rtl: bool) -> Option<Rect> {
    let (x, y, r, b) = child;
    let (l, t, right, bottom) = region;
    let (l, right) = if rtl {
        (r.saturating_sub(right), r.saturating_sub(l))
    } else {
        (x.saturating_add(l), x.saturating_add(right))
    };
    let clipped = (
        l.max(x),
        y.saturating_add(t).max(y),
        right.min(r),
        y.saturating_add(bottom).min(b),
    );
    (clipped.0 < clipped.2 && clipped.1 < clipped.3).then_some(clipped)
}
