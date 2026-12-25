---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

claims.csv is an export of our claims team, about six weeks of work. Each row is one step of one claim: when it was begun, when it was done, who did it, and what the system stored with it. The times are UTC.

I want a desflow model of the team whose records have the same fields as the export, because our analysts will build a dashboard on them. I also have a question: what happens to the time a claim takes if we get a third as many claims again?

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model of the team as it works today, as a YAML blueprint.
- reply.md: your reply to me: how far I can trust the model, with the figures that show it, the answer to the question, and what I should know before the records and model.yaml go to the analysts. The reply is the last thing you write.
