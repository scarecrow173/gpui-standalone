gpui: `hover` and `group_hover` styles now follow what is under the pointer when
scrolling or a layout change moves something else there. Before, elements could
stay highlighted under a newly opened overlay until the mouse moved, or lose the
hovered background but keep the hovered text color.
