---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I run the packing floor of a web shop and want a model of it. Orders come in at random moments, one every 2.5 seconds on average. Gift orders come on top of that, also at random, one every 10 seconds on average. Two people pick, and it takes them 2 seconds on average. I never measured how much that varies. A gift then goes through the wrapping machine, which always takes 3 seconds and never has a queue. All orders end at the packers. There are two of them, and packing takes 2.5 seconds on average with a standard deviation of 1 second; a few take much longer, none is ever below zero. One order in ten fails the scale and is packed again, and again if it fails again. A parcel that passes is shipped: six in ten are away after 5 seconds, three in ten after 10 seconds, and one in ten after 30 seconds. Shipping has no limit.

Run it for two minutes, starting empty. Call the steps pick, wrap, pack and ship.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
