---
type: llm
focus: trace
weight: 1
---

The result matches this description. model.yaml has `run.split` with 4 runs and a window of at most 30 minutes. A booking gets the level of its member in one of two ways: the levels are shared through `share`, as the rows of the task that sets them or as a variable, or everything that a member does, level changes and bookings, stays in one run, so that no level needs sharing. The free seats are a variable in `add`. The model writes JSONL into the folder out, at `factor: 0`. The agent ran it for one day with `desflow run`, which started the runs of the split, and wrote no script that starts several runs or divides the members by hand. reply.md gives one command that makes 60 days, says that the number of seats left in a booking can be out of date by up to the window, or appear twice, and says the same of the levels when they are shared, and claims only what the trace shows that the agent checked.
