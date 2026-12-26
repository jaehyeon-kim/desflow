---
type: llm
focus: trace
weight: 1
---

The result matches this description. model.yaml passes `desflow check` and has an `evaluation` block with a `task` that does not name the fault, `no_fault` above 0, faults that lower `Shop.resources.packers.current_cap` to 2 and to 1, as two faults or as one that draws the number, a fault that doubles the packing time to about 90 seconds through a path under `Shop.service.packing`, times drawn within the first 2 hours, and a `goal` on `tasks.pack_order.wait_mean` with a `max` of 120. Its `pattern` block lists `Shop.resources.packers.current_cap` with a `max` of 6 as the only parameter under `adjustable`. The model has no `scenario` that plants a fault. test_agent.sh uploads model.yaml with a PUT to /api/v1/sims/desk, starts the test with a POST to /api/v1/evaluations with seed 1, and reads /api/v1/evaluations/<id>. The password is written in no file. reply.md says that the agent gets only the address and the token of the test and not the login, that the simulation waits between the agent's calls, and that the score comes from the planted fault and not from a language model. It says to use several seeds.
