use crate::text_system::LineLayoutIndex;
use crate::window::frame_records::{FrameRecordId, FrameRecords};
use crate::{
    AnyElement, App, AvailableSpace, Bounds, ContentMask, ElementId, EntityId, GlobalElementId,
    Pixels, Size, TextStyle, Window,
};
use gpui_util::collections::FxHashSet;
use smallvec::SmallVec;
use std::{
    fmt,
    ops::{Index, IndexMut, Range},
};

/// The recordings of every cached copy of a view that shares a [`GlobalElementId`], indexed by
/// [`ViewCopy`].
#[derive(Default)]
struct ViewRecordings(SmallVec<[ViewRecording; 1]>);

impl ViewRecordings {
    /// Returns the first copy that hasn't been drawn this frame, and drops the recordings of
    /// copies that are no longer mounted.
    fn next_copy(&mut self, records: &FrameRecords) -> ViewCopy {
        let Self(recordings) = self;
        let next = recordings
            .iter()
            .position(|recording| !records.is_used_this_frame(recording.record))
            .unwrap_or(recordings.len());
        while recordings.len() > next + 1
            && recordings
                .last()
                .is_some_and(|recording| records.get(recording.record).is_none())
        {
            recordings.pop();
        }
        ViewCopy(u32::try_from(next).expect("a view has fewer than 2^32 copies"))
    }

    fn get(&self, copy: ViewCopy) -> Option<&ViewRecording> {
        let Self(recordings) = self;
        recordings.get(copy.index())
    }

    /// Replaces the recording of `copy`, which must come from [`Self::next_copy`].
    fn set(&mut self, copy: ViewCopy, recording: ViewRecording) {
        let Self(recordings) = self;
        match recordings.get_mut(copy.index()) {
            Some(slot) => *slot = recording,
            None => {
                debug_assert_eq!(copy.index(), recordings.len());
                recordings.push(recording);
            }
        }
    }
}

impl Index<ViewCopy> for ViewRecordings {
    type Output = ViewRecording;

    fn index(&self, copy: ViewCopy) -> &ViewRecording {
        let Self(recordings) = self;
        &recordings[copy.index()]
    }
}

impl IndexMut<ViewCopy> for ViewRecordings {
    fn index_mut(&mut self, copy: ViewCopy) -> &mut ViewRecording {
        let Self(recordings) = self;
        &mut recordings[copy.index()]
    }
}

/// Tells apart cached copies of a view with the same [`GlobalElementId`] in one frame, such as an
/// entity mounted twice under one parent. Counts them in prepaint order.
///
/// Only GPUI creates these, so an [`ElementId::ViewCopy`] never collides with an application's ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ViewCopy(u32);

impl ViewCopy {
    fn index(self) -> usize {
        let Self(index) = self;
        index as usize
    }
}

impl fmt::Display for ViewCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(index) = self;
        write!(f, "{index}")
    }
}

struct ViewRecording {
    record: FrameRecordId,
    prepaint_layouts: (u64, Range<LineLayoutIndex>),
    paint_layouts: (u64, Range<LineLayoutIndex>),
    cache_key: ViewCacheKey,
    /// Reads from both phases, restored during prepaint replay so the window stays subscribed.
    accessed_entities: FxHashSet<EntityId>,
}

#[derive(PartialEq)]
struct ViewCacheKey {
    bounds: Bounds<Pixels>,
    content_mask: ContentMask<Pixels>,
    text_style: TextStyle,
    rem_size: Pixels,
    /// Stored as bits so that a NaN opacity still matches itself.
    opacity_bits: u32,
}

impl Window {
    #[inline(never)]
    pub(crate) fn prepaint_view(
        &mut self,
        entity_id: EntityId,
        global_id: Option<&GlobalElementId>,
        bounds: Bounds<Pixels>,
        element: &mut Option<AnyElement>,
        cx: &mut App,
        render: &mut dyn FnMut(&mut Window, &mut App) -> AnyElement,
    ) -> (Option<AnyElement>, Option<ViewCopy>) {
        self.set_view_id(entity_id);
        self.with_rendered_view(entity_id, |window| {
            if let Some(mut element) = element.take() {
                element.prepaint(window, cx);
                return (Some(element), None);
            }

            window.with_element_state_mut(global_id.unwrap(), |recordings, window| {
                let recordings: &mut ViewRecordings = recordings.get_or_insert_default();
                let copy = recordings.next_copy(&window.rendered_frame.records);
                let cache_key = ViewCacheKey {
                    bounds,
                    content_mask: window.content_mask(),
                    text_style: window.text_style(),
                    rem_size: window.rem_size(),
                    opacity_bits: window.element_opacity().to_bits(),
                };

                if let Some(recording) = recordings.get(copy)
                    && window.rendered_frame.records.is_reusable(recording.record)
                    && recording.cache_key == cache_key
                    && window.outer_groups_match(recording.record)
                    && !window.dirty_views.contains(&entity_id)
                    && !window.refreshing
                    && !window.is_a11y_active()
                {
                    window.reuse_prepaint_record(recording.record);
                    cx.replay_accessed_entities(&recording.accessed_entities);
                    return (None, Some(copy));
                }

                let layout_start = window.text_system.layout_index();
                let (record, (element, accessed_entities)) = window.record_prepaint(|window| {
                    cx.detect_accessed_entities(|cx| {
                        window.with_view_copy(copy, |window| {
                            let mut element = render(window, cx);
                            element.layout_as_root(
                                Size::<AvailableSpace>::from(bounds.size),
                                window,
                                cx,
                            );
                            element.prepaint_at(bounds.origin, window, cx);
                            element
                        })
                    })
                });
                let prepaint_layouts = (
                    window.rendered_frame.records.generation(),
                    layout_start..window.text_system.layout_index(),
                );

                recordings.set(
                    copy,
                    ViewRecording {
                        record,
                        prepaint_layouts,
                        paint_layouts: (0, LineLayoutIndex::default()..LineLayoutIndex::default()),
                        cache_key,
                        accessed_entities,
                    },
                );
                (Some(element), Some(copy))
            })
        })
    }

    /// Gives elements inside a second or later copy of a cached view their own ids, so that their
    /// state and the recordings of cached views inside them aren't shared with the other copies.
    fn with_view_copy<R>(&mut self, copy: ViewCopy, f: impl FnOnce(&mut Self) -> R) -> R {
        match copy {
            ViewCopy(0) => f(self),
            ViewCopy(1..) => self.with_id(ElementId::ViewCopy(copy), f),
        }
    }

    #[inline(never)]
    pub(crate) fn paint_view(
        &mut self,
        entity_id: EntityId,
        copy: Option<ViewCopy>,
        global_id: Option<&GlobalElementId>,
        element: &mut Option<AnyElement>,
        cx: &mut App,
    ) {
        self.with_rendered_view(entity_id, |window| {
            let Some(copy) = copy else {
                element.as_mut().unwrap().paint(window, cx);
                return;
            };

            window.with_element_state_mut::<ViewRecordings, _>(
                global_id.unwrap(),
                |recordings, window| {
                    let recording = &mut recordings.as_mut().unwrap()[copy];
                    let opacity_bits = window.element_opacity().to_bits();

                    // Hover and drag-over styles use the current frame's hit test, which isn't
                    // known until prepaint finishes. Keep the opacity that actually produced the
                    // output and schedule a correction if replay used a different opacity.
                    if let Some(element) = element {
                        let layout_start = window.text_system.layout_index();
                        let accessed_entities = window.record_paint(recording.record, |window| {
                            let ((), accessed_entities) = cx.detect_accessed_entities(|cx| {
                                window.with_view_copy(copy, |window| element.paint(window, cx))
                            });
                            accessed_entities
                        });
                        recording.accessed_entities.extend(accessed_entities);
                        recording.paint_layouts = (
                            window.rendered_frame.records.generation(),
                            layout_start..window.text_system.layout_index(),
                        );
                        recording.cache_key.opacity_bits = opacity_bits;
                    } else {
                        window.reuse_paint_record(
                            recording.record,
                            &mut recording.prepaint_layouts,
                            &mut recording.paint_layouts,
                        );
                        window.rebind_reused_outer_groups(recording.record, cx);
                        if recording.cache_key.opacity_bits != opacity_bits {
                            window.request_animation_frame();
                        }
                    }
                },
            );
        });
    }
}
