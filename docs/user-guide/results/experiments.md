# Compare Designs (Experiments)

Is a third packer worth the money? You could run the shop with two packers, then with three, and compare by hand. An **experiment** does it properly: many runs of each, with the same customers, and a report that says how sure the answer is.

---

## Write an Experiment

=== "YAML"

    ```yaml title="examples/yaml/experiment.yaml"
    # An experiment in YAML: does a third packer keep the mean wait under 2 seconds?
    #
    # The YAML version of experiment_example.py, which --api builder downloads. The model is
    # experiment_shop.yaml. The experiment runs one hour of it 20 times with two packers
    # and 20 times with three, with the same seeds, after a 3-minute warm-up. It
    # compares the two designs seed by seed, checks the three-packer design against a
    # 2-second bound, and compares the two-packer design with the mean wait observed in
    # the real shop. It writes its artifacts and report to results/packers, and exits 1
    # if the check fails.
    #
    # Needs no containers.
    # Run it with: desflow experiment experiment.yaml

    experiment: packers

    question: Does a third packer keep the mean wait under 2 seconds?

    model: experiment_shop.yaml

    assumptions:
      - Orders arrive at random, at a steady rate, through the hour.
      - Every packer works at the same speed.

    inputs: {Shop.service.packing: 40 packing times measured at the bench}

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    # Both designs run with the same 20 seeds, so they are compared seed by seed
    pairing: common

    measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

    variants:
      two: {}
      three: {Shop.resources.packers.current_cap: 3}

    compare:
      - {baseline: two, variant: three}

    checks:
      # The upper end of the interval must be under 2 seconds
      - {measure: tasks.pack.wait_mean, variant: three, max: 2}

    observed:
      # The mean wait measured in the real shop, which has two packers
      file: ../observed_waits.csv
      variant: two

    limits: [One hour of steady demand; the rest of the day is not modelled.]

    output: results/packers
    ```

=== "Builder"

    `shop` is a function that returns a new `SimulationContext`:

    ```python title="examples/builder/experiment_example.py:experiment"
    EXPERIMENT = ExperimentSpec(
        experiment="packers",
        question="Does a third packer keep the mean wait under 2 seconds?",
        model=shop,
        assumptions=[
            "Orders arrive at random, at a steady rate, through the hour.",
            "Every packer works at the same speed.",
        ],
        inputs={"Shop.service.packing": "40 packing times measured at the bench"},
        until="1 h",
        warmup="3 min",
        replications=20,
        seed=42,
        # Both designs run with the same 20 seeds, so they are compared seed by seed
        pairing="common",
        measures=["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
        variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
        compare=[Compare(baseline="two", variant="three")],
        # The upper end of the interval must be under 2 seconds
        checks=[Check(measure="tasks.pack.wait_mean", variant="three", max=2)],
        # The mean wait measured in the real shop, which has two packers
        observed=Observed(file=str(HERE.parent / "observed_waits.csv"), variant="two"),
        limits=["One hour of steady demand; the rest of the day is not modelled."],
        output=str(HERE / "results" / "packers"),
    )
    ```

=== "Low-level"

    `model` is a function that builds the shop in an environment, with a sampler:

    ```python title="examples/low-level/experiment_example.py:experiment"
    EXPERIMENT = ExperimentSpec(
        experiment="packers",
        question="Does a third packer keep the mean wait under 2 seconds?",
        model=LowLevelModel(model, sim_id="Shop"),
        assumptions=[
            "Orders arrive at random, at a steady rate, through the hour.",
            "Every packer works at the same speed.",
        ],
        inputs={"Shop.service.packing": "40 packing times measured at the bench"},
        until=3600,
        warmup=180,
        replications=20,
        seed=42,
        # Both designs run with the same 20 seeds, so they are compared seed by seed
        pairing="common",
        measures=["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
        variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
        compare=[Compare(baseline="two", variant="three")],
        # The upper end of the interval must be under 2 seconds
        checks=[Check(measure="tasks.pack.wait_mean", variant="three", max=2)],
        # The mean wait measured in the real shop, which has two packers
        observed=Observed(file=str(HERE.parent / "observed_waits.csv"), variant="two"),
        limits=["One hour of steady demand; the rest of the day is not modelled."],
        output=str(HERE / "results" / "packers"),
    )
    ```

The important parts:

- **`variants`** are the shops you compare. `two` is the model as it is, and `three` changes one value.
- **`measures`** are the numbers you want, by the names of the [statistics](statistics.md#read-the-names).
- **`compare`** says which two to compare.
- **`checks`** says what must be true, such as a wait of at most 2 seconds.
- **`observed`** are numbers from your real shop, to see whether the model is right.

Write the `question` first. It keeps you from measuring everything and answering nothing.

---

## Run It

=== "YAML"

    ```bash
    desflow experiment experiment.yaml
    ```

    `--output` writes the files to another folder. The command exits with status 1 when a check fails, after writing every file, and with status 2 when the experiment is invalid.

=== "Builder"

    ```python title="docs/snippets/pages/experiments.py:run"
    EXPERIMENT = ExperimentSpec(
        experiment="packers",
        model=shop,  # a blueprint path, a builder factory or a LowLevelModel
        until="1 h",
        warmup="3 min",
        replications=10,
        seed=42,
        measures=["tasks.pack.wait_mean"],
        variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
        # A sweep would run every variant at each rate, an order every 2.86, 2.5 or
        # 2.22 seconds on average: 6 designs
        # sweep={"Shop.arrival.orders.rate": [0.35, 0.4, 0.45]},
        compare=[Compare(baseline="two", variant="three")],
        checks=[Check(measure="tasks.pack.wait_mean", variant="two", max=2)],
    )
    try:
        result = run_experiment(EXPERIMENT)  # writes results/packers, then checks
    except CheckFailed as failed:
        result = failed.result  # every file is written before it is raised
        print(failed)
    ```

    `run_experiment` takes an experiment file or an `ExperimentSpec`, and returns an `ExperimentResult`. With `raise_on_failure=False` a failed check raises nothing, and `result.failed` lists it. `output=` writes the files to another folder.

=== "Low-level"

    ```python title="docs/snippets/pages/replications.py:low-level-experiment"
    EXPERIMENT = ExperimentSpec(
        experiment="packers",
        # model is a function that builds the shop from an environment and a sampler
        model=LowLevelModel(model, sim_id="Shop"),
        until=3600,
        warmup=180,
        replications=10,
        seed=42,
        measures=["tasks.pack.wait_mean"],
        variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
        compare=[Compare(baseline="two", variant="three")],
        checks=[Check(measure="tasks.pack.wait_mean", variant="two", max=2)],
    )
    try:
        study = run_experiment(EXPERIMENT)  # writes results/packers, then checks
    except CheckFailed as failed:
        study = failed.result  # every file is written before it is raised
        print(failed)
    ```

You find the answer in `report.md` in the output folder. The command ends with status 1 when a check failed, so a build server can use it, and with 2 when the file has a mistake. In Python the result has the same rows:

```python title="docs/snippets/pages/experiments.py:read"
for row in result.summary:  # one row per design and statistic, counts included
    print(row["design"], row["statistic"], row["mean"], row["half_width"])
for row in result.comparisons:  # the variant minus the baseline, seed by seed
    print(row["measure"], row["difference"], row["half_width"])
print([row["design"] for row in result.failed])  # the failed checks
print(result.output / "report.md")
```

[Experiment Results](experiment-results.md) explains the report and the files.

---

## Variants and Sweeps

A **variant** has a name and changes some values, each by its path. Values are set in the order you write them.

A **sweep** tries several values of one path: `sweep: {Shop.arrival.orders.rate: [0.35, 0.4, 0.45]}`. Every variant runs with every value. Two variants and three values make 6 designs, and two swept paths multiply again, so keep the lists short.

**Does a scenario set the same value?** Then the scenario step writes over your variant, and desflow warns. To have fewer units, set `max_cap`, which the scenario cannot pass. For anything else, let the scenario read a variable and change that, as [Ask a Question](../../how-to/analysis/build-from-a-log.md#ask-a-question) shows.

A path that does not exist, or a value that is not allowed, stops the experiment before the first run.

---

## Same Customers for Everyone

Suppose the shop with three packers happens to get an easy day. Then it looks better than it is. So all variants run with the same seeds, and the same orders come at the same times, unless a variant changes the arrivals themselves. What is left is the effect of the packer. This is `pairing: common`, the default, and it needs far fewer runs. [Comparing Designs](../../learn/studies/comparing-designs.md#compare-two-designs) shows how many.

**A service time is drawn when the service starts.** The tenth service to start takes equally long in every variant. While orders are served in the order in which they come, that is also the same order. With priorities, or with a second step whose queue fills in another order, it can be a different one, and the pairs are less alike. The result is still correct, but its interval is wider. To give each order one packing time in every variant, draw it as the order arrives: write `attributes: {packing_time: {gen: sample, dist: exponential, mean: 5 s}}` on the arrival, and `service_time: attr.packing_time` in place of `service` on the task.

The report says how many random streams both designs used, and `comparisons.csv` names them. A step that only one design has, such as gift wrapping, has a stream of its own and cannot be paired.

With `pairing: independent`, each design gets seeds of its own, and `compare` is not possible.

---

## Stop at a Precision

Instead of guessing the number of runs, say how exact the means must be:

=== "YAML"

    ```yaml title="docs/snippets/yaml/precision_experiment.yaml:precision"
    # The replications to begin with; 10 or more with a precision
    replications: 10

    precision:
      # Every half-width is at most 10% of its mean
      relative: 0.1
      max_replications: 100
      # Leave this out to ask for every measure
      measures: [tasks.pack_order.wait_mean]
    ```

=== "Builder"

    ```python title="docs/snippets/pages/study_settings.py:precision"
    PRECISE = ExperimentSpec(
        experiment="precise-waits",
        model=shop,
        until="1 h",
        replications=10,  # to begin with; 10 or more with a precision
        precision=Precision(
            relative=0.1,  # every half-width is at most 10% of its mean
            max_replications=100,
            # Leave this out to ask for every measure
            measures=["tasks.pack_order.wait_mean"],
        ),
        seed=42,
        measures=MEASURES,
        variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/study_settings.py:low-level-precision"
    # The same settings, with a model written with the Low-level API
    LOW_LEVEL_PRECISE = PRECISE.model_copy(
        update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
    )
    ```

All designs get the same number of runs, here 20. The rule is about the mean of each design, not about the differences. The report says when `max_replications` was not enough.

---

## Uncertain Inputs and Effects

Sometimes you know an input only roughly: "between 1.7 and 1.9 orders a second". More runs do not help here. Give the range, and each run draws its own value from it, with every value between `low` and `high` equally likely:

=== "YAML"

    ```yaml title="docs/snippets/yaml/uncertain_inputs_experiment.yaml:range"
    # Each replication draws its own value; 10 replications or more
    inputs_range:
      Shop.arrival.orders.rate: {low: 1.7, high: 1.9}

    # Two values each, so the report has the effect of the change
    sweep: {Shop.resources.packers.current_cap: [3, 4]}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/study_settings.py:range"
    UNCERTAIN = ExperimentSpec(
        experiment="uncertain-rate",
        model=shop,
        until="1 h",
        replications=20,  # 10 or more
        seed=42,
        measures=["tasks.pack_order.wait_mean"],
        # Each replication draws its own value
        inputs_range={"Shop.arrival.orders.rate": Range(low=1.7, high=1.9)},
        # Two values each, so the report has the effect of the change
        sweep={"Shop.resources.packers.current_cap": [3, 4]},
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/study_settings.py:low-level-range"
    # The same settings, with a model written with the Low-level API
    LOW_LEVEL_UNCERTAIN = UNCERTAIN.model_copy(
        update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
    )
    ```

Where do `low` and `high` come from? For a rate fitted to `n` gaps with an exponential distribution, take the rate ± 2 × rate ÷ √n. With a rate of 1.8 from 1,300 gaps, that is 1.7 to 1.9. For a mean time, take the mean ± 2 × the standard deviation of the measured times ÷ √n.

The report then has a range: with 3 packers, the mean wait is between 1.3 and 3.8 seconds in 90% of the runs. **This range also holds the luck of each run.** To see how much the input matters, run the same experiment without `inputs_range`, and look at the single runs in `results.csv`, without the lowest 5% and the highest 5%. When they are as far apart, a better measurement of the input would not help you.

If each swept path has exactly two values, the report also has **Effects**: a fourth packer changes the mean wait by -2.1 seconds. With two or more such paths, it says how much one depends on the other.

---

## All Settings

| Setting | What it sets | Default |
|---|---|---|
| `experiment` | the experiment's name, one folder name with no `/` or `\`, because the files go to `results/<experiment>` | required |
| `question` | the question the experiment answers, the report's first section | not stated |
| `model` | a blueprint path, such as `experiment_shop.yaml`; to build the model in code instead, `!python module.function`, a function returning a new `SimulationContext`, or `{function: !python module.function, sim_id: Shop}`, a [low-level function](replications.md#run-replications) | required |
| `assumptions` | sentences the report lists | none |
| `inputs` | each distribution's registry path, such as `Shop.service.packing`, and where its values came from | none |
| `until` | where each run's arrivals stop, in seconds or a duration such as `8 h`; the run ends there unless `stop` ends it earlier or `drain` runs on | required |
| `stop` | ends each run when it happens: `{signal: name}` or `{condition: "..."}`; for a low-level model, given in Python, a function of the environment that returns the event | a blueprint's `run.stop` |
| `drain` | at `until`, stop the arrivals and run on until the model is empty: `true`, or `{limit: 1 h}`; a low-level model is drained when its function returns its arrival processes | a blueprint's `run.drain` |
| `warmup` | each run's warm-up | the model's own |
| `replications` | runs of each design, 2 or more | required |
| `precision` | adds replications until the measures are precise, `{relative: 0.05, max_replications: 100, measures: [...]}`; needs 10 replications or more to begin with | none |
| `seed` | the seed every run's seed is spawned from: a whole number of 0 or more, not `true` | required |
| `level` | the confidence level of every interval | 0.95 |
| `pairing` | `common` or `independent` | `common` |
| `measures` | the statistics to summarise, such as `tasks.pack.wait_mean`; a name given twice counts once | required |
| `variants` | each variant's name and the registry values it sets | `{base: {}}` |
| `sweep` | registry paths and the values each takes | none |
| `inputs_range` | inputs known only roughly, `{path: {low: ..., high: ...}}`; needs 10 replications or more | none |
| `search` | a goal, the `controls` to change, and limits to `keep` | none |
| `compare` | pairs of variants, `{baseline: ..., variant: ...}` | none |
| `checks` | bounds on measures, `{measure, variant, max, min, on}`, with `min` not above `max`. A bound is a plain number in the unit of the measure, so 3 minutes of waiting is `max: 180` | none |
| `observed` | `{file: ..., variant: ...}`, values measured in the real system | none |
| `limits` | sentences the report lists | none |
| `output` | the folder the files are written to | `results/<experiment>` |
| `workers` | how many runs go at once, each in its own process | 1 |

In a file, paths start at the folder of the experiment file. In a Python mapping, they start where you run the script.

- An experiment sends nothing to the sinks of the model. To see the records, run one design alone with one seed.
- It runs on one machine. `workers` uses more of its processors.
- `precision` does not go together with `search` or `inputs_range`.

---

## Example: An Experiment

This is the experiment from the top of the page. In its shop an order comes every 2.5 seconds and packing takes 4 seconds on average. It needs no other service and ends on its own. [Comparing Designs](../../learn/studies/comparing-designs.md) in the tutorial teaches the method, on a busier shop.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api yaml
        cd experiment/yaml

        # 3. Find the bottleneck, with no run
        desflow explain experiment_shop.yaml

        # 4. Run it
        desflow experiment experiment.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api yaml
        cd experiment/yaml

        # 3. Find the bottleneck, with no run
        desflow explain experiment_shop.yaml

        # 4. Run it
        desflow experiment experiment.yaml
        ```

    The model is `experiment_shop.yaml`, beside the experiment file:

    ```yaml title="examples/yaml/experiment_shop.yaml"
    # The model of the experiment in experiment.yaml: one hour of the shop.
    #
    # The YAML version of the shop function in experiment_example.py, which --api builder
    # downloads. Two packers, orders every 2.5 seconds on average and a packing time of 4
    # seconds on average. It has no sinks and no statistics level: the experiment runs it
    # without sinks and keeps the statistics its measures need.
    #
    # Needs no containers.
    # Run the experiment with: desflow experiment experiment.yaml

    simulation:
      sim_id: Shop
      factor: 0
      # The experiment gives each run its own seed; 42 is for a run on its own.
      random_seed: 42

    resources:
      packers: {current_cap: 2, max_cap: 4}

    services:
      # A mean of 4 seconds (shape times scale).
      packing: {dist: gamma, shape: 4, scale: 1}

    arrivals:
      # An order every 2.5 s on average (rate 0.4)
      orders: {dist: exponential, rate: 0.4, spawn: pack}

    tasks:
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
    ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api builder
        cd experiment/builder

        # 3. Run it
        uv run --no-project --with desflow experiment_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api builder
        cd experiment/builder

        # 3. Run it
        python experiment_example.py
        ```

    ```python title="examples/builder/experiment_example.py:compare"
    # Both designs run with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
    variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    compare=[Compare(baseline="two", variant="three")],
    # The upper end of the interval must be under 2 seconds
    checks=[Check(measure="tasks.pack.wait_mean", variant="three", max=2)],
    # The mean wait measured in the real shop, which has two packers
    observed=Observed(file=str(HERE.parent / "observed_waits.csv"), variant="two"),
    ```

    The whole file is [`examples/builder/experiment_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/experiment_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get experiment --api low-level
        cd experiment/low-level

        # 3. Run it
        uv run --no-project --with desflow experiment_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get experiment --api low-level
        cd experiment/low-level

        # 3. Run it
        python experiment_example.py
        ```

    ```python title="examples/low-level/experiment_example.py:compare"
    # Both designs run with the same 20 seeds, so they are compared seed by seed
    pairing="common",
    measures=["tasks.pack.wait_mean", "resources.packers.utilization_avg"],
    variants={"two": {}, "three": {"Shop.resources.packers.current_cap": 3}},
    compare=[Compare(baseline="two", variant="three")],
    # The upper end of the interval must be under 2 seconds
    checks=[Check(measure="tasks.pack.wait_mean", variant="three", max=2)],
    # The mean wait measured in the real shop, which has two packers
    observed=Observed(file=str(HERE.parent / "observed_waits.csv"), variant="two"),
    ```

    The whole file is [`examples/low-level/experiment_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/experiment_example.py).
