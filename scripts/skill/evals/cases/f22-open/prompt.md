---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

jobs.csv is an export of our bike workshop, which is open day and night. I made it on 25 May 2026 at 10:00 UTC, and the times in it are UTC. Each row is one step of one job: when it was begun, when it was done, and who did it. A step that somebody was still doing at that moment has no end time.

The owners of the bikes that are here now keep calling. When will each of their jobs be done? Our mechanics are not equally quick, and I think it matters who has which bike.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model of the workshop as it stood when I made the export, as a YAML blueprint.
- reply.md: your reply to me: the time I can tell each owner, how sure it is, and what I should know about the model. The reply is the last thing you write.
