---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

We want to simulate our sign-up funnel, to test a dashboard. A visitor comes to the page every 2 seconds on average, at random. 40 percent of them sign up, which takes them 5 to 30 seconds. Half of those start a trial, and setting it up takes 10 to 60 seconds. Of the trials, 25 percent pay, at once. Everybody who does not go on has left, and I want a record of that too, with the stage after which they left.

Run 20 minutes. Call the steps visited, signed_up, trial_started, paid and left.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
