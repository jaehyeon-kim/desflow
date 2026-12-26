# desflow check

Builds each file without running it, and reports its mistakes: a YAML error, an unknown key, a missing name, an unset variable, or a connector whose extra is not installed. It first reports all wrong keys and values together. When these are right, it builds the model and stops at the first name that is missing, so correct that and check again. It contacts no broker or database.

This small shop takes the number of packers from a variable and holds one test. Save it as `shop.yaml`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/command_line_shop.yaml"
    # A small shop for the commands of the Command Line page that need a file with a
    # variable and a test. The packers come from PACKERS, 2 when it is not set.
    # Run it with: desflow run shop.yaml --sample 5
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: "${PACKERS:-2}", max_cap: 5}

    services:
      packing: {dist: gamma, shape: 4, scale: 1 s}

    arrivals:
      orders: {dist: exponential, rate: 0.4, spawn: pack}

    tasks:
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    stats: basic

    run: {until: 10 min}

    # desflow test runs the model once at the seed and compares these statistics
    tests:
      - name: two packers
        expect:
          tasks.pack.finished: 224
          tasks.pack.wait_mean: {value: 2.299, within: 0.001}
    ```

=== "Builder"

    A builder file has no variables and no `tests` section, because its values are Python. `desflow check shop.py` checks it: it imports the file, so the code at its top level runs. Its tests stand in a `tests.yaml` beside it.

=== "Low-level"

    `desflow check` does not read a low-level script. Run it with `python`, and test it with pytest, as [Test a Model](../how-to/analysis/test-a-model.md) shows.

Give it one file or several. `--var` fills a variable, and is repeated for more:

```bash
desflow check shop.yaml
desflow check shop.yaml experiment/yaml/experiment_shop.yaml --var PACKERS=3
```

It prints `ok shop.yaml (sim_id Shop)` for a valid file and every error of an invalid one. It exits with 1 when a file is invalid. The second file also gets a warning, because nothing in it ends the run.

A module that `!python` names is imported too, so the code at its top level runs.

## Check Every Commit

desflow ships no pre-commit hook. A repository that keeps its blueprints in a folder can add its own:

```text title=".pre-commit-config.yaml"
repos:
  - repo: local
    hooks:
      - id: desflow-check
        name: desflow check
        entry: desflow check
        language: system
        files: ^models/.*\.ya?ml$
```

## Help

<!-- help: desflow check -->
