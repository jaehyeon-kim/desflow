---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

Please model how orders leave our shop. Normal orders come at random, 12 in 100 seconds on average, and gifts at random too, 4 in 100 seconds. One packer packs everything, in 1 to 4 seconds and mostly around 2. After packing, somebody inspects the order, which takes 2 seconds. A gift always fails that inspection, because it is not wrapped yet, and is then wrapped in 3 seconds. When the inspection has passed or the wrapping is done, the order is checked off, which takes no time. It then stands at the door until the next courier leaves. A courier leaves every 50 seconds and takes everything that stands there. No order waits for a courier longer than 40 seconds: after that we send it by post. Nobody ever waits for an inspector or for wrapping.

Run it for five minutes. Call the steps pack, inspect, wrap, check, dispatch (the order leaves the door), by_courier, by_post and courier (a courier leaves).

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
