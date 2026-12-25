---
tags: [desflow]
max_turns: 60
timeout_seconds: 1500
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

You work in the current folder. desflow is installed in py/; use py/bin/python3.12 and py/bin/desflow, and do not install anything else. Use the desflow skill.

shop.yaml is the model of our packing desk. We are building an AI agent that will look after the desk, and I want to know how good it is before we trust it. Put the desk on our desflow server so that the agent can be tested there. Sometimes one or two of the packers leave, sometimes packing slows to twice the time, and in some tests nothing is wrong. It must find out which it is and when it began, some time in the first two hours, and put the desk right: orders should wait less than 2 minutes on average after that. It may change the number of packers, up to 6, and nothing else.

The server runs at http://127.0.0.1:8090, with the user `ana` and the password in the environment variable `DESFLOW_PASSWORD`. You cannot reach it, so write the commands and do not run them.

Write these files in the current folder, and no others:

- model.yaml: the model, ready for the tests, as a YAML blueprint.
- test_agent.sh: the commands that upload the model as `desk`, start one test with seed 1, and read its result.
- reply.md: your reply to me: how a test works, what I give the agent, what the score means, and what I should be careful about. The reply is the last thing you write.
