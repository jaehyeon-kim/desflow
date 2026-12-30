---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I need test data for fraud detection at a bank. Payments come in at random, one a second on average, from 20 cards. A normal payment is between 5 and 120 dollars, with cents. In 3 of 100 payments the card has just been stolen, and the record says so. Exactly 2 seconds after that payment, the thief makes three large payments with the same card, all three at the same moment, each between 500 and 2,000 dollars, and those records are marked as fraud.

Run ten minutes. Call the steps payment and large_payment. Every record shows the card and the amount.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
