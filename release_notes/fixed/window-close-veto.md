gpui: Keep the window open if GPUI cannot evaluate its close handler.
On Windows, repeated close requests no longer bypass a pending veto.
