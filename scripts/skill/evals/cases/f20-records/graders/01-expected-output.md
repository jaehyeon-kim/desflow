---
type: llm
focus: trace
weight: 1
---

The result matches this description. The agent ran `desflow payload bookings.jsonl` with `--by event_type`, and pasted no values of the sample into the blueprint by hand. model.yaml has both kinds with every field of the sample, starts about 20 records a second, and runs for 600 seconds. Each booking_cancelled names a booking_id that an earlier booking_made published, through a `lookup` or the attributes of one flow, and not a counter of its own. No guest name or email of bookings.jsonl is in model.yaml. The agent looked at records of a run before it replied. reply.md says that names and emails are invented, and that the rate comes from the request and not from the sample.
