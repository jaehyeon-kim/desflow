---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

I need a large set of made-up bookings for our cinema's data warehouse, and one run takes too long. The computer has 8 cores and only one of them is busy.

- We have 5,000 members. About every 30 seconds one of them gets a new level: basic, plus or premium.
- About every second a member books one seat. The booking has a number of its own, the member and the level the member has at that moment.
- All bookings together take from 2,000,000 free seats, and each booking says how many seats are left.
- Bookings may see a new level, or the seats that others took, up to half an hour late. That is fine for us.

The data goes to JSONL files in the folder out. I will make 60 days of it myself. Try your model with one day.

Write these files in the current folder. Other files that a command writes may stay.

- model.yaml: the model, as a YAML blueprint that uses 4 of the cores.
- reply.md: your reply to me: the command that makes the 60 days, what you checked, and what I should know about the bookings. The reply is the last thing you write.
