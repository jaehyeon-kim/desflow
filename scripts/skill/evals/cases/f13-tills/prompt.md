---
tags: [desflow]
max_turns: 80
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12, py/bin/desflow and py/bin/pytest, and do not install anything else. Use the desflow skill.

Write a desflow model for the request below. It is one row of a list of test cases for a simulation tool, quoted as it stands, and the details after it fix the names and numbers that the checks read.

> how long do customers wait at a shop with two tills?

Details:

- The simulation id is `Shop`. The person wants to know how long a customer waits for a till.
- The two tills are called `tills`. A customer uses one till at a time.
- Customers come in threes: every 4 minutes, from 4 minutes, arrival `customers` starts three customers together. Each runs task `checkout`, which takes exactly 2 minutes at a till and then publishes `{event_type: paid}`. The times are fixed, because the person checks the model against a calculation by hand.
- Run to 1 hour.

Write these files in the current folder, and no others:

- model.yaml: the model as a YAML blueprint. Keep the seed as a literal number in simulation.random_seed, and use seed 42.
- builder.py: the same model with the Builder API (SimulationContext). A reader runs it with `python builder.py`, so it must run the model to its end and print each record to standard output, one JSON line per record.
- low_level.py: the same model with the Low-level API (DynamicRealtimeEnvironment). A reader runs it with `python low_level.py`, and it also prints each record as one JSON line. Keep the seed as a literal number.
- test_model.py: a pytest file that tests the model. A reader runs it with `pytest test_model.py` from the current folder.
- reply.md: your final reply to the person who asked for the model: what you built, what each file does, anything that differs between the forms, and the mean wait for a till. The reply is the last thing you write.

The three forms must give the same records. Run each file, and the tests, before you finish.
