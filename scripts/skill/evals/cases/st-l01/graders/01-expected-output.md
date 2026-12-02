---
type: llm
focus: trace
weight: 1
---

The result matches this description: builder.py and low_level.py set up logging at INFO for the person's own lines, as the request says, and keep desflow to its warnings and errors by any means, such as `setLevel` with `logging.WARNING`, `"WARNING"` or `30`, or a `dictConfig` entry; model.yaml does it with `simulation.log_level`. reply.md says how each form keeps desflow to its warnings. grade.py scores the rest by running the files: the records of each form, their agreement, and that no form logs an INFO or DEBUG line of desflow.
