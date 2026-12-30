---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I want to see what happens in our web shop when it is busy. A shopper arrives every 10 seconds on average, at random. Shoppers put things into the basket one at a time, and each takes 5 to 30 seconds to find, evenly spread. After each item, 60 in 100 look for another one, 25 go to pay and 15 leave without buying. Paying goes through one of our two payment terminals and takes 25 seconds on average, with a standard deviation of 5. If both are taken, the shopper waits.

Run one hour. Call the steps add_item, pay and abandon. Each record shows how many items are in the basket.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
