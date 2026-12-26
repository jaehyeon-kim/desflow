---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

permits.csv is an export from the system of our permit office in Sydney, about a week of work. Each row is one step of one permit: when it was begun, when it was done, and which officer did it. The times are local. Some permits lack papers: then we ask for them and check the plans again. That is rare, but it is real and must be in the model.

I want a desflow model of the office that I can use for questions, and an answer to the first one: Cho Park goes on leave next month, so what happens if only one officer checks plans?

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model of the office as it works today, as a YAML blueprint.
- reply.md: your reply to me: how close the model is to our data, what happens with one officer fewer, and what I should know before I send model.yaml to people outside the office. The reply is the last thing you write.
