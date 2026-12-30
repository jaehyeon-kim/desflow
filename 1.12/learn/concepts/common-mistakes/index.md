# Common Mistakes

These eight mistakes are common, and half of them are made before the first run. They come from Averill Law's paper [Twenty-Three Critical Pitfalls in Simulation Modeling](https://informs-sim.org/wsc24papers/inv198.pdf), and each one below shows what it does to the packing shop.

| Mistake                                                                                | Do this instead                           |
| -------------------------------------------------------------------------------------- | ----------------------------------------- |
| [No clear question](#no-clear-question)                                                | Name a decision, a number and a limit     |
| [Copying the real system in full](#copying-the-real-system-in-full)                    | Leave out what does not change the answer |
| [An average in place of a distribution](#replacing-a-distribution-by-its-mean)         | Use the times you measured                |
| [A normal or uniform by habit](#choosing-a-normal-or-uniform-by-habit)                 | Fit a distribution to the data            |
| [One run as the answer](#taking-one-run-as-the-answer)                                 | Run many, and give the ±                  |
| [No warm-up](#no-warm-up-for-a-steady-state)                                           | Leave out the empty start                 |
| [One run of each design](#comparing-designs-with-one-run-each)                         | Run many of each, with the same seeds     |
| [Orders of one run as separate evidence](#treating-one-runs-statistics-as-independent) | Count runs, not orders                    |

______________________________________________________________________

## No Clear Question

"Let us see what happens" leads to a model with pickers, stock, couriers and breaks, that is never finished. Nothing tells you which part matters.

Start with a question such as "how many packers keep the mean wait under 10 seconds?". Then you know that you need the packers and do not need the couriers. [A Simulation Study](https://jaehyeon.me/desflow/latest/learn/concepts/a-simulation-study/#ask-one-question) shows how to write one.

______________________________________________________________________

## Copying the Real System in Full

A model with every detail looks more convincing. It also takes longer to build, is harder to check, and needs numbers that nobody has measured. So it is often less right than a small one.

Ask of each part: would my answer change without it? If not, leave it out. You can add it when a question needs it, as [A Flow of Tasks](https://jaehyeon.me/desflow/latest/learn/shop-logic/flow-of-tasks/index.md) does with picking.

______________________________________________________________________

## Replacing a Distribution by Its Mean

An order comes every 2 seconds on average, and packing takes 1.5 seconds. Put in just those two numbers and nobody ever waits: the mean wait is 0.00 seconds.

Let the orders come at random times with the same average, and the wait is 2.18 seconds. **The variation makes the queue, and an average has none.** If your model shows busy people and no queue, look for this first.

**A breakdown is the same mistake.** A packing machine that stands still 10% of the time is not a machine that works 10% slower. With an order every 2 seconds on average, slower work gives a mean wait of 4.1 seconds. The same machine down for a minute, about every ten minutes, gives 22.3. [Model Breakdowns](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/model-breakdowns/index.md) shows how to put the stops in.

[Choosing Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/index.md) shows what the choice does, and [Variation Lengthens Waits](https://jaehyeon.me/desflow/latest/learn/concepts/queueing-basics/#variation-lengthens-waits) explains why.

______________________________________________________________________

## Choosing a Normal or Uniform by Habit

The normal distribution is the one that everybody knows. With a mean of 1.5 seconds and a standard deviation of 1.0, about 7 of every 100 packing times would be below zero. A uniform has another problem: very long times are as common as ordinary ones, which is seldom true for work.

Let the data decide, with [Fit a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md). [Fitting the Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/fit-the-inputs/index.md) works through an example.

Without data, people often ask an expert for the shortest, the usual and the longest time, and use a triangular distribution. That is fine for a start. But the longest time is hard to guess, and long times matter most for the queue, so measure as soon as you can.

______________________________________________________________________

## Taking One Run as the Answer

Run the same busy hour ten times, and the mean wait is anything from 1.50 to 2.37 seconds. The average of the ten is 1.93. If you had run it once, you could have been wrong by more than 20% and would not have known.

Run it many times and give the average with its ±, as [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) does.

______________________________________________________________________

## No Warm-up for a Steady State

A run starts with an empty shop, so the first orders hardly wait. If you ask about a normal busy hour, they pull the average down.

It is worst when the shop is nearly full. With one packer who is 95% busy, runs of 30 minutes give 11.6 ± 1.8 seconds, and the true value is 14.25. Longer runs without their start give 13.3 ± 0.9, which is much closer. The closer to 100%, the longer the runs must be.

Leave out the start, as [Output Analysis](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/#one-run-starts-empty) explains. There is one exception: when your shop really opens empty and that is part of the question, keep it.

______________________________________________________________________

## Comparing Designs with One Run Each

Packing in 1.45 seconds is better than in 1.5. But in 20 comparisons of one run each, the slower design won 3 times. The difference between two single runs is mostly luck.

Run both designs many times, with the same seeds, and look at the ± of the difference. [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md) shows how.

______________________________________________________________________

## Treating One Run's Statistics as Independent

One hour has more than 6,000 orders, but they are not separate evidence. When one order waits long, so does the next one, in the same queue behind it. It is more like asking one person 6,000 times than asking 6,000 people.

A ± worked out from the orders of one run is far too small. Work it out from separate runs, which `--replications` does for you. [Output Analysis](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/#replications) explains it.

______________________________________________________________________

## Key Takeaways

- Before you build: a clear question, and only the parts that it needs.
- For the inputs: the times you measured, with their variation.
- For the answer: many runs, without the empty start, and the same seeds for each design.

For how to write the model file itself, see [Best Practices](https://jaehyeon.me/desflow/latest/build-a-model/best-practices/index.md).
