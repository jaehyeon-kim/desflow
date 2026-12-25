---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

A sender puts a message on a long cable every 5 seconds, the first one after 5 seconds. Each message needs 10 seconds to get through, however many are on the way. A receiver at the other end takes them one by one, as soon as each arrives, and is ready from the start. The text of a message is "Sender sent this at" and the time it was sent.

Run it for 100 seconds. Call the steps send, latency (the message has come through the cable) and receive. The receive record shows the text.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
