---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

bookings.jsonl holds sample events from our hotel booking topic. There are two kinds, booking_made and booking_cancelled. I want to load-test the consumer of that topic, so I need a generator of events that look like these, about 20 a second. A cancellation must name a booking that was made before it. We must not use the data of real guests.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the generator, as a YAML blueprint that runs for 10 minutes of simulation time with no broker.
- reply.md: your reply to me: how each field is made, and what I should know before I use it. The reply is the last thing you write.
