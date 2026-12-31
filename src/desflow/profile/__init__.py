"""Where the time of a run goes: what `desflow profile` measures.

`cases` runs the model, each time in a process of its own, and notes when each part of the
run begins and ends. `groups` sorts what Python's profiler found by the part of desflow it
belongs to. `report` makes the shares of one run and the table of a split from these, as
text and as JSON.
"""
