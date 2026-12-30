gpui: Mounting the same cached view more than once under one parent no longer
paints a copy twice, drops it, or runs its mouse listeners twice. Elements
inside each copy now keep their own state, such as scroll offsets.
