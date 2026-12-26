---
tags: [desflow]
max_turns: 80
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12, py/bin/desflow and py/bin/pytest, and do not install anything else. Use the desflow skill.

Write a desflow model for the request below. It is one row of a list of test cases for a simulation tool, quoted as it stands, and the details after it fix the names and numbers that the checks read.

> power of a solar panel through the day, from the sky and the air temperature

Details:

- Arrival `readings` starts one entity every 3 hours, the first at 3 hours, running task `read`. Keep the default entity keys (`readings-1`, `readings-2`, ...), because the checks read them.
- Each reading draws the share of the sky under cloud from a normal distribution with mean 0.35 and standard deviation 0.3. It is never below 0 or above 1.
- The air temperature goes up and down with the time of day around 18 degrees C: 25 at its warmest, 6 hours into each day, and 11 at its coldest, 18 hours into it.
- The light that reaches the panel, in W per square metre, is 950 times (1 - 0.75 times the cloud share to the power 3.4).
- The panel is warmer than the air by 25 degrees for each 800 W per square metre of that light.
- Its efficiency is 0.2 at 25 degrees, and falls by 0.4% of that for each degree the panel is above 25.
- Its power in W is the light times its 1.6 square metres times its efficiency.
- `read` publishes `cloud` (2 decimals), `air_c` (1 decimal) and `power_w` (1 decimal), and nothing else.
- Run to 2 days.

The owner of the panels will read model.yaml and change its numbers, and is not a programmer.

Write these files in the current folder, and no others:

- model.yaml: the model as a YAML blueprint. Keep the seed as a literal number in simulation.random_seed, and use seed 42.
- builder.py: the same model with the Builder API (SimulationContext). A reader runs it with `python builder.py`, so it must run the model to its end and print each record to standard output, one JSON line per record.
- low_level.py: the same model with the Low-level API (DynamicRealtimeEnvironment). A reader runs it with `python low_level.py`, and it also prints each record as one JSON line. Keep the seed as a literal number.
- test_model.py: a pytest file that tests the model. A reader runs it with `pytest test_model.py` from the current folder.
- reply.md: your final reply to the person who asked for the model: what you built, what each file does, and anything that differs between the forms. The reply is the last thing you write.

The three forms must give the same records. Run each file, and the tests, before you finish.
