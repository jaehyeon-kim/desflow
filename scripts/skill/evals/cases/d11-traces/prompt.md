---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I test a tracing tool and need realistic spans. Our API gets a request every 2 seconds on average, at random. Each request first has its token checked, in 5 to 15 milliseconds. Then the orders are read from the database, in 10 to 120 milliseconds. Then the gateway needs another 20 to 60 milliseconds to answer. Whole milliseconds, evenly spread. Requests do not wait for each other.

Write one record for each span, when it ends: the trace id, the span id, the id of the parent span, a name, when it started and how long it took in milliseconds. The span of the gateway is the parent of the other two and covers the whole request.

Run two minutes. Call the steps auth, orders_db and gateway.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
