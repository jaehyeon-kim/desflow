# Learn

New to simulation? Start with [What Is Discrete-Event Simulation?](what-is-des.md), which explains the idea in a few minutes and without maths. Then build the shop of the tutorial, one page at a time.

You do not need to read everything. After the first part of the tutorial you can build models of your own. The rest is there when you need it. If you know SimPy already, start with [Coming from SimPy](../simpy/coming-from-simpy.md).

## Tutorial

One shop that packs orders, from its first line to a full study. Read the first part in order, then follow what you need.

| Part | What you can do after it |
| --- | --- |
| [A First Model](first-model/first-simulation.md) | build and run a model, find out how many packers a shop needs, and read the results |
| [Shop Logic](shop-logic/stock.md) | add stock, urgent orders, several tasks, customers who give up, and interruptions |
| [Inputs](inputs/choosing-inputs.md) | use your own measured times, demand that changes in the day, and recorded orders |
| [Studies](studies/trusting-results.md) | say how sure you are, compare designs, and check a model against the real shop. [Complete Model](studies/complete-model.md) then does a whole study, from the shop's records to the report |
| [Running Live](running-live/streaming-out.md) | send the records to other systems, and change a model while it runs |

**Only want to know how many people you need?** [Choose the Number of Workers](../how-to/analysis/how-many-people.md) has a finished model and study to copy. To understand it, read A First Model, then [Choosing Inputs](inputs/choosing-inputs.md), [How Long to Run](concepts/output-analysis.md#how-long-to-run), [Trusting Results](studies/trusting-results.md) and [Comparing Designs](studies/comparing-designs.md). [Tell It to a Manager](concepts/readiness-and-reporting.md#tell-it-to-a-manager) helps with the last step.

## Simulation Concepts

The ideas behind the tutorial, without the steps. Each page can be read alone.

| Page | The question it answers |
| --- | --- |
| [Queueing Basics](concepts/queueing-basics.md) | Why do orders wait when the packers have time to spare? |
| [A Simulation Study](concepts/a-simulation-study.md) | What are the steps from a question to a report? |
| [Checking and Validating](concepts/checking-and-validating.md) | How do I know that my model is right? |
| [Output Analysis](concepts/output-analysis.md) | How many runs do I need, and how sure is the answer? |
| [Readiness and Reporting](concepts/readiness-and-reporting.md) | What must I show before others trust it? |
| [Common Mistakes](concepts/common-mistakes.md) | What usually goes wrong? |
