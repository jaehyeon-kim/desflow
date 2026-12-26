---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

shop.yaml is the model of our packing desk. Our consumer adds up the weight of the packed orders for each hour, and it must cope with what the network does to the events. I need test data for it: a file of the events as they were sent, and a file of what the consumer gets. In the second file about 3% of the packed orders come twice and 1% never come. From 09:30 to 10:00 the network is slow, and then 40% of them come one to ten minutes late. I also want to know from a file when the slow period began and ended. The process itself must stay the same.

Write these files in the current folder. The data files that a run writes may stay.

- model.yaml: the model with its files, as a YAML blueprint that needs no broker.
- reply.md: your reply to me: what each file holds, and how many packed orders were sent, came twice, never came and came late in your run. The reply is the last thing you write.
