# Example: Number of Workers

This page finds the number of packers that keeps the mean wait of an online shop under a limit, from the inputs to the decision. Copy the two files and change the numbers. The same steps apply to any place where people or items wait for service, such as a clinic or a bank.

______________________________________________________________________

## Before You Start

You need desflow, from [Installation](https://jaehyeon.me/desflow/latest/get-started/installation/index.md), and four numbers:

| Input                                        | In the shop                |
| -------------------------------------------- | -------------------------- |
| time between two orders                      | every 5 minutes on average |
| shortest, usual and longest time of the work | 6, 10 and 20 minutes       |
| length of the period                         | 4 hours                    |
| longest acceptable wait                      | 10 minutes on average      |

An estimate is enough to start. Say in your report that it is one.

______________________________________________________________________

## Steps

### Calculate the Load

Packing takes (6 + 10 + 20) ÷ 3 = 12 minutes on average, and an order comes every 5 minutes. That is 12 ÷ 5 = 2.4 packers who work without a pause. So two packers are too few, and you need **at least three**. This calculation does not give the wait with three, because orders do not come evenly.

### Write the Model

Make a new folder, such as `packers`, and save this file in it as `monday_packers.yaml`, with any text editor. Your numbers go into two lines: the shortest, usual and longest time into `packing`, and the time between two orders into `orders`:

```yaml
# The Number of Workers example page: an online shop on a Monday morning.
#
# Orders come at random, wait for a packer and are packed. The morning starts with no
# order waiting, takes orders for four hours, and then packs every order that is left.
# Run it with: desflow run monday_packers.yaml --stdout
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: 2, max_cap: 10}

services:
  # The shortest packing time, the usual one and the longest
  packing: {dist: triangular, low: 6 min, mode: 10 min, high: 20 min}

arrivals:
  # An order every 5 minutes on average
  orders: {dist: exponential, mean: 5 min, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

stats: typical

run: {until: 4 h, drain: true}
```

The study below sets the number of packers and the length of the morning itself. `until: 4 h` is the whole morning. Do not make it shorter: with two packers the queue grows slowly, and after one hour it is still short. `drain: true` lets the orders that still wait at the end be packed.

### Compare Two, Three and Four Workers

One morning is one sample. So this study runs 40 mornings with each number of packers. Save it as `monday_packers_experiment.yaml` in the same folder. Your numbers go into `until`, the length of the morning, and into `variants`, the numbers of packers to try:

```yaml
# The Number of Workers example page: 2, 3 and 4 packers on 40 Monday mornings.
# Run it with: desflow experiment monday_packers_experiment.yaml
experiment: monday-packers

question: How many packers keep the average wait under 10 minutes on a Monday morning?

model: monday_packers.yaml

until: 4 h

replications: 40

seed: 42

measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

variants:
  two: {Shop.resources.packers.current_cap: 2}
  three: {Shop.resources.packers.current_cap: 3}
  four: {Shop.resources.packers.current_cap: 4}

compare:
  - {baseline: three, variant: four}

assumptions:
  - An order comes every 5 minutes on average, at random.
  - Packing takes 6 to 20 minutes, usually 10. This is an estimate, not a measurement.

limits: [Monday mornings only]
```

Open a terminal and go into the folder, such as with `cd packers`. Then run it:

```bash
desflow experiment monday_packers_experiment.yaml
```

### Read the Report

The report is `results/monday-packers/report.md`. It is a text file, so any editor opens it, and VS Code shows its tables with **Open Preview**. `summary.csv` beside it has the same numbers for a spreadsheet. The table under **Results** has a row like this one:

| Design | Measure                      | Mean  | Interval       |
| ------ | ---------------------------- | ----- | -------------- |
| three  | `tasks.pack_order.wait_mean` | 331.4 | 230.4 to 432.4 |

`wait_mean` is the average wait, in seconds: 331.4 ÷ 60 = 5.5 minutes. `utilization_avg` is the share of the time that the packers were busy, in percent. [Experiment Results](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/experiment-results/index.md) explains the other parts. In minutes, the answer is:

| Packers | Average wait | 95% interval | Packers busy |
| ------- | ------------ | ------------ | ------------ |
| 2       | 30.4 minutes | 24.7 to 36.2 | 93%          |
| 3       | 5.5 minutes  | 3.8 to 7.2   | 74%          |
| 4       | 1.3 minutes  | 0.8 to 1.7   | 57%          |

By the calculation above, two packers had work for 2.4 ÷ 2 = 120% of their time. Nobody can be busy for more than 100%, so the rest becomes a queue. They reach 93% and not 100% because a packer has a moment with nothing to do at the start and at the end of a morning.

**Three packers are enough.** The whole interval, up to 7.2 minutes, is under 10. A fourth packer saves 4.2 minutes for each order.

______________________________________________________________________

## Check the Result

- **Single mornings:** `results.csv` has the result of each. With three packers, the average was over 10 minutes on 5 of the 40 mornings, and 22.8 minutes on the worst. If that is too much, take four, or a fourth only for the busy hours.
- **Errors in the estimate:** change the longest packing time to 25 minutes and run it again. Three packers then give 9.9 minutes, with an interval from 7.1 to 12.6, and 14 of the 40 mornings are over 10. The limit lies inside the interval, so three may not be enough: take four, or measure the packing before you decide. [Choosing Inputs](https://jaehyeon.me/desflow/latest/learn/inputs/choosing-inputs/index.md) shows how to use measured times.
- **Comparison with the real system:** run it with the present number of packers, and compare the wait with the measured one.
- **Summary of the result:** [Summary for a Decision](https://jaehyeon.me/desflow/latest/learn/concepts/readiness-and-reporting/#summary-for-a-decision) writes this answer in five sentences.

More questions of the same kind: [customers who leave a queue](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/leave-or-skip-a-queue/index.md), [busy and quiet hours](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/opening-hours-and-rush-times/index.md), and [urgent orders first](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/index.md). [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) explains why 40 mornings and not one.

______________________________________________________________________

## Full Files

The names `Shop`, `packers`, `orders` and `pack_order` are free to change. Change them in both files, because the study uses them too, as in `Shop.resources.packers.current_cap`. With other names desflow draws other random numbers, so your results differ a little from those on this page.

Full files

```yaml
# The Number of Workers example page: an online shop on a Monday morning.
#
# Orders come at random, wait for a packer and are packed. The morning starts with no
# order waiting, takes orders for four hours, and then packs every order that is left.
# Run it with: desflow run monday_packers.yaml --stdout
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: 2, max_cap: 10}

services:
  # The shortest packing time, the usual one and the longest
  packing: {dist: triangular, low: 6 min, mode: 10 min, high: 20 min}

arrivals:
  # An order every 5 minutes on average
  orders: {dist: exponential, mean: 5 min, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

stats: typical

run: {until: 4 h, drain: true}
```

```yaml
# The Number of Workers example page: 2, 3 and 4 packers on 40 Monday mornings.
# Run it with: desflow experiment monday_packers_experiment.yaml
experiment: monday-packers

question: How many packers keep the average wait under 10 minutes on a Monday morning?

model: monday_packers.yaml

until: 4 h

replications: 40

seed: 42

measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

variants:
  two: {Shop.resources.packers.current_cap: 2}
  three: {Shop.resources.packers.current_cap: 3}
  four: {Shop.resources.packers.current_cap: 4}

compare:
  - {baseline: three, variant: four}

assumptions:
  - An order comes every 5 minutes on average, at random.
  - Packing takes 6 to 20 minutes, usually 10. This is an estimate, not a measurement.

limits: [Monday mornings only]
```
