---
type: llm
focus: trace
weight: 1
---

The result matches this description. model.yaml has a sink without faults for what was sent, and a sink with a `name` and `faults`: `repeat` with rate 0.03, `drop` with rate 0.01, and `delay` with `seconds` drawn between 60 and 600 seconds. The rate of `delay` is 0 at the start, and two scenario steps set it to 0.4 at 90 minutes and to 0 at 120 minutes, on the path `Shop.faults.<name>.delay.rate`. A third sink has `when: labels`. The faults act on the packed orders only, through `where`. No script changes, repeats or removes records after the run, and the arrivals, the service and the resource of shop.yaml are unchanged. reply.md gives the four counts, and the agent counted them from the files or the telemetry of a run.
