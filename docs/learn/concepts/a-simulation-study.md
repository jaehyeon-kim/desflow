# A Simulation Study

Writing the model is the smaller part of the work, only 25 to 50 percent of it according to Averill Law, who wrote one of the main books on the subject. The rest is asking the right question, finding the numbers, and making sure that the answer can be trusted. This page walks through all of it with the packing shop. [Complete Model](../studies/complete-model.md) then does every step for real.

![The seven steps of a simulation study: formulate the problem, collect data and build the conceptual model, is the conceptual model valid, program the model, is the programmed model valid, run experiments, report, with the failed checks of steps 3 and 5 returning to steps 1 and 2](../../assets/diagrams/study-steps.png)

Steps 3 and 5 are checks. When one fails, you go back to the start, because the question or your picture of the shop may be what is wrong.

---

## Ask One Question

"Let us model the shop and see what happens" never ends. Nobody can say which details matter, or when you are done.

A good question names a decision, a number and a limit: **how many packers keep the mean wait under 10 seconds in the busy hour?** It tells you at once what to build and what to leave out. The model needs orders and packers. It does not need the couriers.

Write down three things before you build:

- the decision, and who makes it;
- the number that decides it, such as the mean wait;
- the value that is good enough, such as 10 seconds.

---

## Conceptual Model and Data

The **conceptual model** is your picture of the shop in plain words. For the packing shop it is four lines:

- Orders arrive one at a time, at the same rate all hour.
- They wait in one line, and a free packer takes the next.
- Packing takes 1.5 seconds on average.
- Picking, stock and delivery are left out.

Write it before any code. The people who run the shop can check four sentences, and they cannot check a program.

**Leave out as much as you can.** For each detail ask: would the answer change without it? Each one you add needs data, takes time and can hide what matters.

Then find the numbers. Measure where you can, as [Choosing Inputs](../inputs/choosing-inputs.md) and [Fitting the Inputs](../inputs/fit-the-inputs.md) do. Where you cannot, use a guess and test how much it matters, as [Parameter Sweeps](../studies/parameter-sweeps.md) does.

---

## AIC and the KS Test

When you fit a distribution to measured times, `desflow fit` gives each candidate two scores. They answer different questions.

**AIC asks: which of these fits best?** Lower is better. Only the difference counts, and a difference below 2 means that the data cannot tell the two apart. In [Fitting the Inputs](../inputs/fit-the-inputs.md#fit-the-packing-times), the triangular has 56.68 and the gamma 56.79, so neither wins. AIC rewards a close fit and takes points off for each number that had to be fitted.

**The KS test asks: could the data come from this one at all?** It finds the largest gap between the data and the curve, and gives a **p-value**: how often a gap that large would come from chance alone. Below about 0.05, drop the candidate. A high value does not prove that it is right. The value also comes out somewhat too high here, because the curve was fitted to the same data.

When two candidates are equally good, run the model with both. If the answer is the same, the choice does not matter.

---

## Check the Assumptions

Go through your sentences with somebody who works in the shop, one line at a time. "Do orders really come evenly all hour?" "Do packers ever do something else?"

This takes an hour and finds the most expensive mistakes, before any code depends on them. If orders come in a rush, you need the model of [Changing Demand](../inputs/changing-demand.md) and not this one. It also means that the people who will use the answer have already agreed to what it rests on.

---

## Build and Check the Model

Build it in small steps and check after each. There are two questions, and a model can pass one and fail the other:

- Does the program do what I wrote down? This is **verification**.
- Is what I wrote down close enough to the real shop? This is **validation**.

[Checking and Validating](checking-and-validating.md) explains the checks, and [Checking a Model](../studies/checking-a-model.md) runs them.

---

## Run the Experiments

Run each design many times, because one run is only one possible day. Give every design the same customers, so that you compare the designs and not the days.

In [Comparing Designs](../studies/comparing-designs.md), a fourth packer cuts the mean wait by 1.89 ± 0.14 seconds. The ± says how far off that number may be. Here it is small, so the fourth packer does help. Whether 1.89 seconds is worth a salary is for the manager to say and not for the model.

[Output Analysis](output-analysis.md) explains how many runs you need and where the ± comes from.

---

## Report the Result

Give the answer first: **three packers are enough. The mean wait is 2.10 ± 0.10 seconds, and the limit is 10.** Then say what it rests on: what the model leaves out, where the numbers came from, and which checks it passed.

Your reader was not there. They should be able to see how far to trust the answer, and to run it again. `desflow report` writes most of it, and [Readiness and Reporting](readiness-and-reporting.md) lists what to add.

---

## Key Takeaways

- Start from a decision, a number and a limit.
- Write the model in a few plain sentences, and let the people in the shop check them.
- Leave out what does not change the answer.
- Check the program, and check the picture behind it.
- Give the answer first, with its ± and its limits.

---

## Sources

- Law, "How to Conduct a Successful Simulation Study" (Winter Simulation Conference, 2003), which gives the seven-step approach. We read the paper in full.
- Wikipedia: the [Akaike information criterion](https://en.wikipedia.org/wiki/Akaike_information_criterion) and the [Kolmogorov-Smirnov test](https://en.wikipedia.org/wiki/Kolmogorov%E2%80%93Smirnov_test).
- The wording and the shop example are our own.
