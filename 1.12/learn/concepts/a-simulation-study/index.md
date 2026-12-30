# A Simulation Study

Writing the model is the smaller part of the work, only 25 to 50 percent of it according to Averill Law, who wrote one of the main books on the subject. The rest is asking the right question, finding the numbers, and making sure that the answer can be trusted. This page walks through all of it with the packing shop. [Complete Model](https://jaehyeon.me/desflow/latest/learn/studies/complete-model/index.md) then does every step for real.

Steps 3 and 5 of the picture are checks: first of your assumptions, then of the program. When one fails, you go back to the start, because the question or your picture of the shop may be what is wrong.

______________________________________________________________________

## Ask One Question

"Let us model the shop and see what happens" never ends. Nobody can say which details matter, or when you are done.

A good question names a decision, a number and a limit: **how many packers keep the mean wait under 10 seconds in the busy hour?** It tells you at once what to build and what to leave out. The model needs orders and packers. It does not need the couriers.

Write down three things before you build:

- the decision, and who makes it;
- the number that decides it, such as the mean wait;
- the value that is good enough, such as 10 seconds.

______________________________________________________________________

## Conceptual Model and Data

The **conceptual model** is your picture of the shop in plain words. For the packing shop it is four lines:

- Orders arrive one at a time, at the same rate all hour.
- They wait in one line, and a free packer takes the next.
- Packing takes 1.5 seconds on average.
- Picking, stock and delivery are left out.

Write it before any code, because people who know the process can check four sentences and cannot check a program.

Each part of these sentences becomes a part of the model:

| In your system                                              | In the model                                            | Shown on                                                                                                 |
| ----------------------------------------------------------- | ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| What moves through it, such as orders, patients or messages | an entity, and an arrival that says how often one comes | [First Simulation](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md)       |
| Who or what does the work, and can be busy                  | a resource with a number of units                       | [Queues and Capacity](https://jaehyeon.me/desflow/latest/learn/first-model/queues-and-capacity/index.md) |
| A step that takes time                                      | a task with a service time                              | [A Flow of Tasks](https://jaehyeon.me/desflow/latest/learn/shop-logic/flow-of-tasks/index.md)            |
| A line of those who wait                                    | nothing to write: each resource has its queue           | [Queueing Basics](https://jaehyeon.me/desflow/latest/learn/concepts/queueing-basics/index.md)            |
| Something used up and filled again, such as boxes           | a container                                             | [Stock](https://jaehyeon.me/desflow/latest/learn/shop-logic/stock/index.md)                              |
| Something that others wait for, such as a van that leaves   | a signal                                                | [Waiting for a Signal](https://jaehyeon.me/desflow/latest/learn/shop-logic/process-interaction/index.md) |

If your system keeps a log of its events, [`desflow discover`](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/packing-line/index.md) writes a first model from it.

**Leave out as much as you can.** For each detail ask: would the answer change without it? Each one you add needs data, takes time and can hide what matters. For example, one order in four is express. Must the model serve those first? [Priorities](https://jaehyeon.me/desflow/latest/learn/shop-logic/priorities/index.md) measures both cases:

- The mean wait of all orders is 5.65 seconds without priorities and 5.59 with them. For that question, leave them out.
- Express orders wait 5.44 seconds without priorities and 0.86 with them. For a question about express orders, keep them in.

Then find the numbers. Measure where you can, as [Choosing Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/index.md) and [Fitting the Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/fit-the-inputs/index.md) do. [AIC and the KS Test](https://jaehyeon.me/desflow/latest/cli/fit/#aic-and-the-ks-test) explains how to read the scores of a fit. Where you cannot, use a guess and test how much it matters, as [Parameter Sweeps](https://jaehyeon.me/desflow/latest/learn/studies/parameter-sweeps/index.md) does.

______________________________________________________________________

## Check the Assumptions

Check each sentence with a person who knows the process. Do orders come evenly all hour? Do packers have other work?

This finds the most expensive mistakes before any code depends on them. If orders come in a rush, you need the model of [Changing Demand](https://jaehyeon.me/desflow/latest/learn/inputs/changing-demand/index.md) and not this one. It also means that the people who will use the answer have already agreed to what it rests on.

______________________________________________________________________

## Build and Check the Model

Build it in small steps and check after each. There are two questions, and a model can pass one and fail the other:

- Does the program do what I wrote down? This is **verification**.
- Is what I wrote down close enough to the real shop? This is **validation**.

To compare the program with your sentences, let [`desflow explain`](https://jaehyeon.me/desflow/latest/cli/explain/index.md) print the model as a graph. [Checking a Model](https://jaehyeon.me/desflow/latest/learn/studies/checking-a-model/index.md) has the other checks.

______________________________________________________________________

## Run the Experiments

Run each design many times, because one run is only one sample. Give every design the same random numbers, so that you compare the designs and not the samples.

In [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md), a fourth packer cuts the mean wait by 1.89 ± 0.14 seconds. The ± says how far off that number may be. Here it is small, so the fourth packer does help. The model does not say whether 1.89 seconds is worth the cost of a packer.

[Output Analysis](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/index.md) explains how many runs you need and where the ± comes from.

______________________________________________________________________

## Report the Result

Give the answer first: **three packers are enough. The mean wait is 2.10 ± 0.10 seconds, and the limit is 10.** Then say what it rests on: what the model leaves out, where the numbers came from, and which checks it passed.

The report has to show how reliable the answer is and how to repeat the study. `desflow report` writes most of it, and [Readiness and Reporting](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/index.md) lists what to add.

______________________________________________________________________

## Key Takeaways

- Start from a decision, a number and a limit.
- Write the model in a few plain sentences, and let the people in the shop check them.
- Leave out what does not change the answer.
- Check the program, and check the picture behind it.
- Give the answer first, with its ± and its limits.
