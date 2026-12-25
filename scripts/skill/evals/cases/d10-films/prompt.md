---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I want sample data of a film rental store, for a database course. The store has 20 films and 15 customers from the start; no more are added. A film has a number, a title, a rating (G, PG, PG-13, R or NC-17), a rental rate of 0.99, 2.99 or 4.99, and a length in minutes. A customer has a number, a first name, a last name and whether they are active, which 9 in 10 are. A rental happens every 500 seconds on average, at random, day and night: some customer takes some film. It is paid at once, at the film's rate. The film comes back between one and seven days later. A film can be out more than once at a time.

Run one week. Call the steps film, customer, rental, payment and return. The numbers must link: a rental names an existing film and an existing customer, and a payment and a return name their rental.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
