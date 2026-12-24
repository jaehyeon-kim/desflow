---
tags: [desflow]
max_turns: 80
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12, py/bin/desflow and py/bin/pytest, and do not install anything else. Use the desflow skill.

Write a desflow model for the request below. The details after it fix the names and numbers that the checks read.

> try our fraud checker on the claims desk before it goes live, and see how much work it leaves for people

checker.py holds the checker. Do not change it, and do not write its rule again in the model: the team will replace the file by a newer one and run the model again.

Details:

- Arrival `claims` starts one claim every 10 minutes, the first at 10 minutes, 30 in total, running task `assess`. Keep the default entity keys (`claims-1`, `claims-2`, ...), because the checks read them.
- Each claim has a kind: car for half of them, home for 30%, travel for 20%. It has an amount, a whole number from 100 to 2,000, each as likely.
- Each kind has a limit: 1,000 for car, 1,500 for home, 500 for travel. After 2 hours and 5 minutes the limit for car alone falls to 800, and the others stay. The team changes one limit at a time in the same way.
- `assess` takes a clerk 4 minutes, and there is 1 clerk. The checker gets the amount and the limit of the claim's kind at that time. When it gives no answer within 1 minute, the claim is referred.
- An approved claim goes to `pay`, which takes 2 minutes and nobody's time. A referred one goes to `review`, which takes one of 2 reviewers 20 minutes.
- `assess` publishes `kind`, `amount`, `limit` and `verdict` (`approve` or `refer`). `pay` and `review` publish `done`, which is true.
- Run to 8 hours.

Write these files in the current folder, and no others apart from a helper module that model.yaml needs:

- model.yaml: the model as a YAML blueprint. Keep the seed as a literal number in simulation.random_seed, and use seed 42.
- builder.py: the same model with the Builder API (SimulationContext). A reader runs it with `python builder.py`, so it must run the model to its end and print each record to standard output, one JSON line per record.
- low_level.py: the same model with the Low-level API (DynamicRealtimeEnvironment). A reader runs it with `python low_level.py`, and it also prints each record as one JSON line. Keep the seed as a literal number.
- test_model.py: a pytest file that tests the model. A reader runs it with `pytest test_model.py` from the current folder.
- reply.md: your final reply to the person who asked for the model: what you built, what each file does, and anything that differs between the forms. The reply is the last thing you write.

The three forms must give the same records. Run each file, and the tests, before you finish.
