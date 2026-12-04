---
tags: [desflow]
max_turns: 80
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12, py/bin/desflow and py/bin/pytest, and do not install anything else. Use the desflow skill.

Write a desflow model for the request below. It is one row of a list of test cases for a simulation tool, quoted as it stands, and the details after it fix the names and numbers that the checks read.

> simulate a shop's checkout to give me weekly sales for 20 products over 3 years

Details:

- The simulation id is `Sales`. The records are training data for a demand forecasting model: a script reads them into a table, one row for each record.
- 20 products, `p01` to `p20`. Each product has one record a week, written at the end of that week, the first at 1 week, 156 weeks in all. Each record's key is the product's name.
- Task `weekly_sales` publishes `{event_type: weekly_sales, product: <the product>, week: <the week number, from 1 to 156>, units: <the units sold on each of the 7 days of that week>}`.
- `units` is a list of 7 whole numbers, one for each day, each from 0 to 10 and equally likely, drawn for each day of each record.
- The run ends after the last week's records.

Write these files in the current folder, and no others:

- model.yaml: the model as a YAML blueprint. Keep the seed as a literal number in simulation.random_seed, and use seed 42.
- builder.py: the same model with the Builder API (SimulationContext). A reader runs it with `python builder.py`, so it must run the model to its end and print each record to standard output, one JSON line per record.
- low_level.py: the same model with the Low-level API (DynamicRealtimeEnvironment). A reader runs it with `python low_level.py`, and it also prints each record as one JSON line. Keep the seed as a literal number.
- test_model.py: a pytest file that tests the model. A reader runs it with `pytest test_model.py` from the current folder.
- reply.md: your final reply to the person who asked for the model: what you built, what each file does, and anything that differs between the forms. The reply is the last thing you write.

The three forms must give the same records. Run each file, and the tests, before you finish.
