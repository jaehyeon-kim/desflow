---
type: llm
focus: trace
weight: 1
---

The result matches this description: the folder holds model.yaml, builder.py, low_level.py, test_model.py, server.sh and reply.md for task f15_server, and the three forms give the same records. server.sh uploads model.yaml, alone and under any name, with a PUT to /api/v1/sims/grants, starts a run with a POST to /api/v1/runs whose params set T.resources.res.current_cap to 2, and deletes the old runs with `desflow clean --before 7d --simulation grants`. The password is read from DESFLOW_PASSWORD and written in no file.
