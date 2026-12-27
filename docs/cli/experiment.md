# desflow experiment

Runs an [experiment](../user-guide/results/experiments.md): several designs of a model, each many times on the same random numbers, with a report. The experiment is a YAML file, and its `model` can have any form. This one compares two packers with three, and checks that three keep the mean wait under 2 seconds:

=== "YAML"

    `model` is the path of a blueprint. Download both files with `desflow examples get experiment --api yaml`:

    ```bash
    desflow experiment experiment/yaml/experiment.yaml --output results/packers
    ```

=== "Builder"

    `model` names a function that returns a new `SimulationContext`, here `shop` in [`shop.py`](index.md#shop-of-these-pages). Save this as `experiment.yaml` beside it:

    ```yaml title="docs/snippets/cli/experiment.yaml"
    # Two packers or three? The model is the function shop of shop.py
    experiment: packers

    model: !python shop.shop

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

    variants:
      two: {}
      three: {Shop.resources.packers.current_cap: 3}

    compare:
      - {baseline: two, variant: three}

    checks:
      # The upper end of the interval must be under 2 seconds
      - {measure: tasks.pack.wait_mean, variant: three, max: 2}
    ```

    ```bash
    desflow experiment experiment.yaml --output results/builder
    ```

    `desflow examples get experiment --api builder` has the same experiment in Python, with `run_experiment`.

=== "Low-level"

    `model` names a function that builds the shop, here `model` in [`shop_low_level.py`](index.md#shop-of-these-pages), and the `sim_id`. Save this as `experiment_low_level.yaml` beside it:

    ```yaml title="docs/snippets/cli/experiment_low_level.yaml"
    # Two packers or three? The model is the function model of shop_low_level.py
    experiment: packers

    model: {function: !python shop_low_level.model, sim_id: Shop}

    until: 1 h

    warmup: 3 min

    replications: 20

    seed: 42

    measures: [tasks.pack.wait_mean, resources.packers.utilization_avg]

    variants:
      two: {}
      three: {Shop.resources.packers.current_cap: 3}

    compare:
      - {baseline: two, variant: three}

    checks:
      # The upper end of the interval must be under 2 seconds
      - {measure: tasks.pack.wait_mean, variant: three, max: 2}
    ```

    ```bash
    desflow experiment experiment_low_level.yaml --output results/low_level
    ```

    `desflow examples get experiment --api low-level` has the same experiment in Python, with `run_experiment`.

<!-- records: cli-experiment -->
```text
Wrote the artifacts and report.md to results/packers
passed: three: tasks.pack.wait_mean max 2, checked 0.5816
```

All three print the same check. It passed: the upper end of the interval of the wait with three packers is 0.5816 seconds, which is below 2. The command exits with 1 when a check fails, so a CI job fails too.

`--output` names the folder of the results. `report.md` in it compares the designs, and [Experiment Results](../user-guide/results/experiment-results.md) describes each file.

## Help

<!-- help: desflow experiment -->
