# Search and Calibrate

An [experiment](experiments.md) compares the designs that you name. Here desflow chooses them for you. It answers two questions. How many packers do I need? That is a **search**. Which value makes my model behave like the real shop? That is a **calibration**.

---

## Search for the Best Setting

Say what you want little of, what must hold, and what may change:

=== "YAML"

    ```yaml title="docs/snippets/yaml/search_experiment.yaml:search"
    search:
      # A measure, or measures and controls with a weight each
      minimize: {Shop.resources.packers.current_cap: 1}
      # Limits every setting has to keep, in the form of checks
      keep:
        - {measure: tasks.pack_order.wait_mean, max: 2}
      controls:
        Shop.resources.packers.current_cap: {low: 2, high: 8, step: 1}
      trials: 20
    ```

=== "Builder"

    ```python title="docs/snippets/pages/study_settings.py:search"
    PACKERS = "Shop.resources.packers.current_cap"
    CHEAPEST = ExperimentSpec(
        experiment="cheapest-shop",
        model=shop,  # a function that returns a new shop
        until="1 h",
        replications=5,
        seed=42,
        measures=MEASURES,
        search=Search(
            # A measure, or measures and controls with a weight each
            minimize={PACKERS: 1},
            # Limits every setting has to keep, in the form of checks
            keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
            controls={PACKERS: Control(low=2, high=8, step=1)},
            trials=20,
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/study_settings.py:low-level-search"
    # The same settings, with a model written with the Low-level API
    LOW_LEVEL_CHEAPEST = CHEAPEST.model_copy(
        update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
    )
    ```

In words: the fewest packers, between 2 and 8, so that the mean wait is at most 2 seconds. The answer is 4. The report adds that 2 and 3 would be cheaper but break the limit.

| Setting | What you write |
|---|---|
| `minimize` or `maximize` | a measure, or several with a weight each, such as the cost of a packer and the cost of a second of waiting |
| `keep` | limits, written like [checks](experiment-results.md#check-results): plain numbers, in seconds for a wait. The whole interval has to keep the limit, not only the mean |
| `controls` | the paths to change, from `low` to `high`. Whole numbers need a `step` |
| `trials` | how many settings to try. The default is 60. If there are fewer, all are tried |

---

## Fit a Model to Observed Values

You measured how long customers wait, but nobody knows how many come. Turn the question round: which arrival rate gives the wait that you saw? This is called **calibration**. When you have measured every input, change the one that you trust least:

```csv title="docs/snippets/yaml/checking_a_model_observed.csv"
measure,value,unit,population,horizon
tasks.pack_order.wait_mean,2.6,s,started instances,58 min
resources.packers.utilization_avg,91.0,percent,time average,58 min
```

The experiment names it under `observed`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/calibration_experiment.yaml"
    # A calibration: the arrival rate with which the model gives the values observed in the
    # real shop. Run it with: desflow experiment calibration_experiment.yaml
    experiment: fitted-rate

    model: trusting_results.yaml

    until: 1 h

    replications: 5

    seed: 42

    measures: [tasks.pack_order.wait_mean, resources.packers.utilization_avg]

    observed: {file: checking_a_model_observed.csv}

    search:
      # Measures of the observed file, with how much each counts
      match: {tasks.pack_order.wait_mean: 1, resources.packers.utilization_avg: 1}
      controls:
        Shop.arrival.orders.rate: {low: 1.5, high: 2.1}
      trials: 20

    output: results/fitted-rate
    ```

=== "Builder"

    ```python title="docs/snippets/pages/study_settings.py:match"
    FITTED = ExperimentSpec(
        experiment="fitted-rate",
        model=shop,
        until="1 h",
        replications=5,
        seed=42,
        measures=MEASURES,
        observed=Observed(file=str(SNIPPETS / "yaml/checking_a_model_observed.csv")),
        search=Search(
            # Measures of the observed file, with how much each counts
            match={
                "tasks.pack_order.wait_mean": 1,
                "resources.packers.utilization_avg": 1,
            },
            controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
            trials=20,
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/study_settings.py:low-level-match"
    # The same settings, with a model written with the Low-level API
    LOW_LEVEL_FITTED = FITTED.model_copy(
        update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
    )
    ```

`match` lists measures from your file of [observed values](experiment-results.md#compare-with-observed-values), and how much each one counts. Run it with `desflow experiment calibration_experiment.yaml`, or in Python with `run_experiment(FITTED)`, beside the model [`trusting_results.yaml`](../../learn/studies/trusting-results.md#full-files). It takes about half a minute, and the answer is about 1.84 orders a second.

**Look at the differences first.** The report compares each observed value with the model at the best setting: here the wait is 5.3% too long and the packers 0.9% too busy. **Distance** is the mean of these differences, by weight, so 0 is a perfect fit. If a difference is still large, such as 20%, give the experiment more `replications`, because a few runs are too noisy to find the right value. If it stays large, the model lacks something that no control can change.

**Look at the range as well.** The report says that every rate from 1.78 to 1.93 fits as well. A wide range means that these values cannot tell you the rate, and you need to measure something else too.

**The true rate can still lie outside the range.** It holds only the luck of the simulated runs. Your own measurement was one hour, and another hour would have given another wait. So run the model at rates further away, and look at the single runs: a rate stays possible as long as your observed value lies among them. [Compare With the Real Shop](../../learn/concepts/checking-and-validating.md#compare-with-the-real-shop) shows how to judge that. Then check your decision at the lowest and at the highest possible rate.

**Then test it with other numbers.** The model was made to agree with these values, so it is no surprise that it does. Keep some observed values aside and compare the model with them.

### Use the Fitted Value

The answer is in `results/fitted-rate/best.yaml`, as a path and its value. Copy the value into your model. Does the model take that input from a file, with `!include`? Then write the value into that file. Or give it to every variant of the next experiment, for example to ask what a fourth packer does:

```yaml title="docs/snippets/yaml/staffing_experiment.yaml:variants"
variants:
  # The rate from results/fitted-rate/best.yaml
  three_packers: {Shop.arrival.orders.rate: 1.8354}
  four_packers:
    Shop.arrival.orders.rate: 1.8354
    Shop.resources.packers.current_cap: 4

compare:
  - {baseline: three_packers, variant: four_packers}
```

With three packers the mean wait is 2.66 seconds, and with four it is 0.29. A variant that needs only the fitted value can read the file: `fitted: !include results/fitted-rate/best.yaml`. A new search takes no variants, so for a search the value must be in the model.

---

## How Sure Is the Answer?

- **Luck plays a part.** The best of many trials was partly lucky. So the best settings run again with new seeds and three times as many runs, and only these count.
- **Only the luck of the runs is in the interval.** It does not say how sure your inputs are, such as a mean from 40 measured times. A normal experiment with [`inputs_range`](experiments.md#uncertain-inputs-and-effects) shows that.
- **There may be a better one**, unless every setting was tried. The report says which it was. More `trials` help.
- **First wide, then close:** the search first spreads its trials over the whole range, and then looks around the best so far. All trials meet the same customers.

A search stands alone: no `variants`, `sweep`, `compare`, `checks` or `inputs_range` beside it, and no `precision`. Put its answer, `best.yaml`, into a normal experiment for these.
