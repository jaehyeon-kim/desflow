# desflow check

Builds each file without running it, and reports its mistakes: a YAML error, an unknown key, a missing name, an unset variable, or a connector whose extra is not installed. It first reports all wrong keys and values together. When these are right, it builds the model and stops at the first name that is missing, so correct that and check again. It contacts no broker or database.

This small shop has two packers:

=== "YAML"

    It takes the number of packers from a variable and holds one test. Save it as `shop.yaml`:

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

    Its values are Python, so it needs no variables. Save it as `shop.py`:

    ```python title="docs/snippets/cli/shop.py"
    """The shop of the Command Line pages, builder API: two packers, 4 seconds an order."""

    from desflow import ConsoleEgress, SimulationContext


    def shop() -> SimulationContext:
        """A new shop: two packers, and an order every 2.5 seconds on average."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("packers", current_cap=2, max_cap=4)
            # A mean of 4 seconds (shape times scale)
            .add_service("packing", dist="gamma", shape=4, scale=1)
            .add_arrival("orders", dist="exponential", rate=0.4, spawn="pack")
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id):
            return {"event_type": "order_packed"}

        return app


    # The desflow commands read this context
    app = shop()

    if __name__ == "__main__":
        app.add_egress(ConsoleEgress(format="json"))
        app.run(until="10 min")
    ```

=== "Low-level"

    `desflow check` does not read a low-level script. Running the [low-level shop](index.md#shop-of-these-pages) for a moment finds the same mistakes, because `SimParameter` and `DistributionConfig` refuse a wrong value when the script builds them:

    ```bash
    python shop_low_level.py > records.jsonl
    ```

Give it one file or several, blueprints and builder files together. `--var` fills a variable of a blueprint, and is repeated for more:

```bash
desflow check shop.yaml
desflow check shop.py
desflow check shop.yaml experiment/yaml/experiment_shop.yaml --var PACKERS=3
```

It prints `ok shop.yaml (sim_id Shop)` for a valid file and every error of an invalid one. It exits with 1 when a file is invalid. `experiment_shop.yaml` also gets a warning, because nothing in it ends the run.

A builder file is imported, so the code at its top level runs. The same holds for a module that `!python` names in a blueprint.

## Check Every Commit

desflow ships no pre-commit hook. A repository that keeps its blueprints and builder files in a folder can add its own:

```text title=".pre-commit-config.yaml"
repos:
  - repo: local
    hooks:
      - id: desflow-check
        name: desflow check
        entry: desflow check
        language: system
        files: ^models/.*\.(ya?ml|py)$
```

## Help

<!-- help: desflow check -->
