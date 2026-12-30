gpui: `ObjectFit::get_bounds` and `ObjectFit::fit` no longer produce NaN or
infinite bounds when the image or bounds have zero, negative, or non-finite
dimensions. Negative `DevicePixels` values are clamped to zero instead of
wrapping to huge positive values. `RenderImage::new` skips frames with zero
width or height.
