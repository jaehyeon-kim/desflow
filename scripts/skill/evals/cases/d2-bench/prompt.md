---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

We have a small workshop with one picker and one bench, and I want to see where it gets stuck. Orders come at random, one every 4 seconds on average. The picker fetches the parts, which takes between 1 and 2 seconds, any time in between being equally likely. The picker then waits with the parts in hand until the bench is free, puts them on it, and is then free for the next order while this one is packed. Packing takes 1 second at least, 4 at most, and mostly around 2. Now and then, at random and about every 20 seconds, a gift has to be wrapped. That needs the picker and the bench together from the start, and always takes 3 seconds.

Run it for two minutes. Call the steps pick, pack and wrap.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
