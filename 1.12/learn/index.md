# Learn

This section teaches discrete-event simulation with desflow. Start with [What Is Discrete-Event Simulation?](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md), which explains the idea in a few minutes and without maths. Then build the shop of the tutorial, one page at a time.

The first part of the tutorial is enough to build a model of your own. Before you start one, read [A Simulation Study](https://jaehyeon.me/desflow/latest/learn/concepts/a-simulation-study/index.md), which shows how to turn your own system into a model. For readers who know SimPy, start with [Coming from SimPy](https://jaehyeon.me/desflow/latest/reference/simpy/coming-from-simpy/index.md).

## Tutorial

One shop that packs orders, from its first line to a full study. Read the first part and Studies in order. The last page of Studies, Complete Model, also needs [Stock](https://jaehyeon.me/desflow/latest/learn/shop-logic/stock/index.md) and [A Flow of Tasks](https://jaehyeon.me/desflow/latest/learn/shop-logic/flow-of-tasks/index.md).

The pages of Shop Logic, and of Inputs and Outputs, run each case once, to show an effect that is large. Before you decide between two designs, run each many times, as [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) shows.

| Part                                                                                            | What you can do after it                                                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [A First Model](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md) | build and run a model, find out how many packers a shop needs, and read the results                                                                                                                                                                      |
| [Shop Logic](https://jaehyeon.me/desflow/latest/learn/shop-logic/stock/index.md)                | add stock, urgent orders, several tasks, customers who give up, and interruptions                                                                                                                                                                        |
| [Inputs and Outputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/index.md)  | use your own measured times, demand that changes in the day, a fault in the middle of a run, recorded orders, and two sinks for the records                                                                                                              |
| [Studies](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md)           | measure the uncertainty of a result, compare designs, and check a model against the real shop. [Complete Model](https://jaehyeon.me/desflow/latest/learn/studies/complete-model/index.md) then does a whole study, from the shop's records to the report |

**To find the number of workers only,** [Example: Number of Workers](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/number-of-workers/index.md) has a finished model and study to copy. To understand it, read A First Model, then [Choosing Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/index.md), [How Long to Run](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/#how-long-to-run), [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) and [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md). [Summary for a Decision](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/#summary-for-a-decision) helps with the last step.

## Simulation Concepts

The ideas behind the tutorial, without the steps. Each page can be read alone.

| Page                                                                                                          | What it covers                                      |
| ------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| [Queueing Basics](https://jaehyeon.me/desflow/latest/learn/concepts/queueing-basics/index.md)                 | why orders wait when the packers have time to spare |
| [A Simulation Study](https://jaehyeon.me/desflow/latest/learn/concepts/a-simulation-study/index.md)           | the steps from a question to a report               |
| [Output Analysis](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/index.md)                 | how many runs a result needs, and how sure it is    |
| [Readiness and Reporting](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/index.md) | what to show before others trust a result           |
| [Common Mistakes](https://jaehyeon.me/desflow/latest/learn/concepts/common-mistakes/index.md)                 | what usually goes wrong                             |

## Further Reading

- Averill Law, *Simulation Modeling and Analysis*, 5th edition (McGraw-Hill, 2015): the standard textbook, from the first model to the comparison of designs.
- Averill Law, [How to Conduct a Successful Simulation Study](https://www.informs-sim.org/wsc03papers/009.pdf) (2003): the steps of a study, in a short paper.
- [HSMA: the little book of DES](https://des.hsma.co.uk/): an open book that teaches simulation with SimPy, with examples from healthcare.
