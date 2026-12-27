# Learn

This section teaches discrete-event simulation with desflow. Start with [What Is Discrete-Event Simulation?](what-is-des.md), which explains the idea in a few minutes and without maths. Then build the shop of the tutorial, one page at a time.

The first part of the tutorial is enough to build a model of your own. The other parts can be read in any order. For readers who know SimPy, start with [Coming from SimPy](../simpy/coming-from-simpy.md).

## Tutorial

One shop that packs orders, from its first line to a full study. Read the first part in order.

| Part | What you can do after it |
| --- | --- |
| [A First Model](first-model/first-simulation.md) | build and run a model, find out how many packers a shop needs, and read the results |
| [Shop Logic](shop-logic/stock.md) | add stock, urgent orders, several tasks, customers who give up, and interruptions |
| [Inputs](inputs/choosing-inputs.md) | use your own measured times, demand that changes in the day, and recorded orders |
| [Studies](studies/trusting-results.md) | measure the uncertainty of a result, compare designs, and check a model against the real shop. [Complete Model](studies/complete-model.md) then does a whole study, from the shop's records to the report |
| [Running Live](running-live/streaming-out.md) | send the records to other systems, and change a model while it runs |

**To find the number of workers only,** [Choose the Number of Workers](../how-to/analysis/how-many-people.md) has a finished model and study to copy. To understand it, read A First Model, then [Choosing Inputs](inputs/choosing-inputs.md), [How Long to Run](concepts/output-analysis.md#how-long-to-run), [Trusting Results](studies/trusting-results.md) and [Comparing Designs](studies/comparing-designs.md). [Summary for a Decision](concepts/readiness-and-reporting.md#summary-for-a-decision) helps with the last step.

## Simulation Concepts

The ideas behind the tutorial, without the steps. Each page can be read alone.

| Page | What it covers |
| --- | --- |
| [Queueing Basics](concepts/queueing-basics.md) | why orders wait when the packers have time to spare |
| [A Simulation Study](concepts/a-simulation-study.md) | the steps from a question to a report |
| [Checking and Validating](concepts/checking-and-validating.md) | how to know that a model is right |
| [Output Analysis](concepts/output-analysis.md) | how many runs a result needs, and how sure it is |
| [Readiness and Reporting](concepts/readiness-and-reporting.md) | what to show before others trust a result |
| [Common Mistakes](concepts/common-mistakes.md) | what usually goes wrong |
