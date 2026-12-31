"""Runs in step: one model, divided over several processes that exchange their changes.

`job` is the main process, which starts the runs and passes their changes on. `worker` is
one run, which `windows` takes from the end of one window to the next. `changes` notes the
changes of a run and applies those of all runs in one order, `encoding` writes them as
bytes, and `link` carries the bytes: through the main process on one computer, or through
`store` on several. `memory` makes the runs of one computer free memory in the same window.
"""
