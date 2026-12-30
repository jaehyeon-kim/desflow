---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

Our cinema has one ticket counter and three films tonight: Python Unchained, Kill Process and Pulp Implementation, with 50 tickets each. People come at random, two a minute, each for one film, all equally liked, and want 1 to 6 tickets. Somebody whose film is already sold out when they arrive goes home at once and I do not count them. The others queue for the counter. If there are fewer tickets left than they want, they argue for half a minute and go. Otherwise they buy, and paying keeps the counter busy for one minute. When a purchase leaves fewer than 2 tickets for a film, we call it sold out: the rest is not sold, and everybody in the queue for that film leaves.

Let one second of the model stand for one minute, and run it for 120. Call the steps moviegoer (somebody's wait ends, at the counter or because the film sold out), leave, serve, argue, buy, check (we look at what is left), sold (a film sold out) and finish (the counter is free again after a purchase).

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
