---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I have a car wash with two machines. When I open, four cars are already there. After that another car comes every 5 to 9 minutes, always after a whole number of minutes. A wash takes 5 minutes and removes between 50 and 99 percent of the dirt, which I want to see in the record of the wash. A car that finds both machines busy waits its turn.

Let one second of the model stand for one minute, and run it for 20. I want three records for a car: car when it drives into a machine, wash when the machine is done, and washing when it drives out again, which is at the same moment. The machine is free only when the car has left.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
