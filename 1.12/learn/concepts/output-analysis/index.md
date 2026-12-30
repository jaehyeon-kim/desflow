# Output Analysis

Output analysis turns the results of random runs into an estimate with a known uncertainty. Each run gives a different number, because each seed gives different random times. This page explains the methods, with the busy hour of the shop. [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) and [Comparing Designs](https://jaehyeon.me/desflow/latest/learn/studies/comparing-designs/index.md) show how to do each step.

______________________________________________________________________

## Terminating or Steady State

A run stands for one of two cases, and they need different treatment:

- **A period with a real start and end**, such as a shop that opens empty at nine and closes at five. This is called **terminating**. The quiet first hour is part of the day, so keep it.
- **A shop that is simply running**, such as the middle of a busy afternoon. This is called **steady state**. The empty start is there only because every simulation has to start somewhere, so leave it out.

The question decides the case, not the model. One model can serve both.

______________________________________________________________________

## One Run Starts Empty

At the start of a run every packer is free, so the first orders hardly wait. In a steady-state study that makes the average too low. This is called **initialisation bias**. The remedy is a **warm-up**: a time at the start that you leave out of the statistics.

The warm-up must be long enough that the start no longer shows, and not much longer, because the data left out is lost. [`desflow warmup`](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#find-the-warm-up) runs the model with several seeds, averages the runs and finds the time when the average has settled. This is known as Welch's method. For the busy hour it suggests 108 seconds, and the tutorial uses 2 minutes. [Remove the Warm-up](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/#remove-the-warm-up) shows the command and the setting.

Two limits:

- **A long run needs it less.** In a whole hour, two minutes change the mean wait of one run only from 2.01 to 2.05 seconds.
- **It does not help an overloaded model.** When [utilisation](https://jaehyeon.me/desflow/latest/learn/concepts/queueing-basics/#utilisation) is 1 or more, the queue never settles, and no warm-up is long enough.

______________________________________________________________________

## How Long to Run

- **A period with an end** gives you the length: the day, the shift, the morning. Choose only how many runs.
- **A steady state** has no end, so you choose one. Take a length beside which the warm-up is small, such as ten times the warm-up or more. [No Warm-up for a Steady State](https://jaehyeon.me/desflow/latest/learn/concepts/common-mistakes/#no-warm-up-for-a-steady-state) shows what runs that are too short do to the answer. Rare events need more: if a machine fails once a week, a run of one day says nothing about it.

A longer run and more runs both make the answer more exact. When in doubt, keep the length and add runs, because runs also show how much one period differs from the next.

______________________________________________________________________

## Replications

One busy hour is one sample, even if it holds 6,000 orders. When the queue is long, many orders in a row wait long. Their waits depend on each other, so they are not independent samples.

Independent samples need several separate hours. A **replication** is the same model run again with other random numbers:

[Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) runs the busy hour 40 times. The single runs give between 1.52 and 3.05 seconds, and their average is 2.10. A single run could have given 3.05 seconds, with no sign that this hour was unusual.

You choose one seed and desflow makes the others from it, so the same 40 runs come back every time.

______________________________________________________________________

## Interval and Half-width

The average of 40 runs is closer to the true value than one run, but it still has an error. The interval states how large that error can be.

desflow writes the answer as 2.10 ± 0.10. The 0.10 is the **half-width**, and the range from 2.00 to 2.20 is the **95% interval**. The 95% means this: if you did the whole study many times, with other seeds, about 95 of 100 such ranges would hold the true value.

Two things make the range narrower: runs that are more alike, and more runs. The half-width is t × s ÷ √n, where s is the standard deviation of the runs, which says how far a typical run lies from the average, n is how many runs there are, and t is about 2 (the **Student t quantile**, a little larger when there are few runs). s ÷ √n alone is called the **standard error**.

**Do not count on many intervals at once.** Each is wrong in 1 study of 20. With ten independent ones, the chance that at least one is wrong is about 40%. If your decision rests on several, ask for a higher level, such as 99% with `--level 0.99`, or decide before the runs which one counts. A simple rule, the **Bonferroni inequality**, says that five intervals at 99% are all right together in at least 95 of 100 studies.

______________________________________________________________________

## How Many Replications

The decision sets the number of runs. No fixed number, such as 30, suits every study.

- Decide first how exact the answer must be. If you choose between 2 seconds and half a second, ± 0.3 is plenty.
- Start with 10 runs and look at the ±.
- To make it half as wide, you need about four times as many runs.

Or say what you need and let desflow find the number: [`--precision 0.1`](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#stop-at-a-precision) adds runs until the half-width is 10% of the mean. For the busy hour that takes 20 runs.

Some numbers need more runs than others. After 5 runs you know how busy the packers are to within 2%, and the mean wait only to within 21%. Go by the least certain number that your decision uses.

______________________________________________________________________

## Which Orders a Reading Covers

When a run stops at a set time, some orders are still in the shop. Whether they are counted changes the average.

[End Conditions](https://jaehyeon.me/desflow/latest/learn/first-model/end-conditions/index.md) shows it. Stopped at the hour, 2,386 orders are finished and 175 are left. With a drain, the run goes on until all 2,561 are done. The 175 waited longest of all, so leaving them out makes the mean wait too low.

**Always give the number of orders beside the average.** [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md) lists exactly which orders each number counts, also around the end of a warm-up.

______________________________________________________________________

## Comparing Designs

To compare two shops, give both the same customers. Otherwise the difference contains the difference between the customers.

So run both designs with the same seeds. Then each pair of runs has the same arrivals. The first packing that starts takes the same time in both, and so does the second, and so on. You look at the difference within each pair. Most of the random variation is the same on both sides and cancels. This is called **common random numbers**, or a paired comparison.

For example, compare packers who need 1.5 seconds and packers who need 1.45. With the same seeds, 20 runs of each show a gain of 0.56 ± 0.05 seconds. If you ignore the pairs, the same runs give only ± 0.14.

It works only while both designs use the random numbers for the same things. desflow helps with that: each arrival and each service has [numbers of its own](https://jaehyeon.me/desflow/latest/learn/first-model/randomness-and-seeds/index.md), so an extra step in one design does not disturb the rest. The file `comparisons.csv` of an [experiment](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md) names anything that only one design used.

Read the range of the difference. If it does not hold zero, one design is better: chance alone would rarely give such a range.

### More Than Two Designs

Run all designs with the same seeds, as the variants of one [experiment](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md). Then choose in this order:

1. **Before the runs, say which difference is too small to matter**, such as half a second.
1. **Compare each design with the shop of today**, and read each difference with its range.
1. **Look at all ranges together.** Three ranges at 95% are all right at once in at least 85 of 100 studies. The report writes this number under its tables.
1. **If the best two are closer than your limit, take the cheaper one.**
1. **Run the winner again with new seeds.** The best of many designs is partly the luckiest one, so its first result looks a little too good.

To try many values of a setting, let desflow [search](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/search-and-calibrate/#search-for-the-best-setting). It runs the best one again with new seeds by itself.

______________________________________________________________________

## Key Takeaways

- Decide whether the empty start belongs to your question. If not, leave it out with a warm-up.
- One run is one sample. Run many, and give the average with its ±.
- Let the decision set the number of runs.
- Give the number of orders beside every average.
- Compare designs with the same seeds, and read the range of the difference.

[Readiness and Reporting](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/index.md) lists what to tell others about your result.
