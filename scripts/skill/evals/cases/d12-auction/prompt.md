---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I need the three event streams of an auction site to test a streaming job. There are 10 people and 5 auctions when it starts. After that a new person signs up every 50 seconds on average and a new auction opens every 17 seconds or so, 6 in 100 seconds. Bids come much faster, 92 in 100 seconds. All of it is random. A person has a number, a name, a city and a state in the west of the US. An auction has a number, a seller, a category from 1 to 10, a reserve price between 100 and 1,000 and the time it expires, one hour after it opens. A bid names an auction, a bidder and a price between 100 and 2,000. Sellers and bidders are people who have signed up, and bids go to auctions that exist.

Run ten minutes. Call the steps person, auction and bid.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that `py/bin/desflow run model.yaml` runs to its end. It keeps a record of each step.
- reply.md: your reply to me: what the model does, one figure from a run, and every number or rule that you had to assume because I did not give it. The reply is the last thing you write.
