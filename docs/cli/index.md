# Command Line

The `desflow` command runs, checks and studies a model from a terminal. It also compares designs, fits measured times and builds a model from an event log. It comes with the package: `uv tool install desflow`, or `pip install desflow`.

## Commands

Each command has a page with an example, its output and every option:

| Command | What it does |
|---|---|
| **Run and Check** | |
| [`desflow run`](run.md) | Build the simulation in FILE and run it, or run replications of it. |
| [`desflow check`](check.md) | Check that each blueprint or builder file in FILE... builds, without running it. |
| [`desflow test`](test.md) | Run the tests of each file in FILE... and report the statistics that differ. |
| [`desflow explain`](explain.md) | Show the model in SOURCE as a graph, with its utilisation, status, waits and tuning hints where the queueing formulas apply, and why where they do not. |
| **Studies** | |
| [`desflow experiment`](experiment.md) | Run the experiment in FILE and write its artifacts and report. |
| [`desflow report`](report.md) | Build the report of an experiment again from the artifacts in FOLDER. |
| [`desflow warmup`](warmup.md) | Suggest a warm-up: the time from which each measure has settled. |
| **Inputs** | |
| [`desflow fit`](fit.md) | Fit a column of FILE to the distribution families, and exit 1 if none is usable. |
| [`desflow dist`](dist.md) | List the distribution families, or convert parameters to a mean and std and back. |
| **Event Logs** | |
| [`desflow discover`](discover.md) | Write a blueprint from LOG: its tasks, routes, service times, arrivals, resources, opening hours and the fields of its records. |
| [`desflow payload`](payload.md) | Write a blueprint that makes records like those of FILE, with no event log. It prints how each field was found. |
| [`desflow compare`](compare.md) | Compare LOG with SIMULATED: the order of activities, arrivals, cycle times, resource use and the fields of the payloads. A distance of 0 means equal. |
| **Files** | |
| [`desflow schema`](schema.md) | Print the blueprint JSON Schema. |
| [`desflow examples`](examples.md) | List the examples, or download one at the version you have installed. |
| [`desflow examples list`](examples-list.md) | List the examples, with what each shows and what it needs. |
| [`desflow examples get`](examples-get.md) | Download an example into &lt;dest&gt;/&lt;name&gt;/&lt;api&gt;/, at the installed release. |
| **Server** | |
| [`desflow serve`](serve.md) | Run the simulation server, with its pages and its REST API. |
| [`desflow worker`](worker.md) | Run simulations for a desflow server, on this machine or another. |
| [`desflow clean`](clean.md) | Delete old runs of the server, with their logs, telemetry and files. |
| [`desflow remote`](remote.md) | Use a running desflow server: upload simulations, run them, change them. |
| **Assistants** | |
| [`desflow mcp`](mcp.md) | Serve the desflow commands as MCP tools to an AI assistant on this machine. |

??? example "The help of `desflow`"

    ```text
    Usage: desflow [OPTIONS] COMMAND [ARGS]...

      Run, explain and analyse desflow simulations, fit their inputs, and download
      the examples.

    Options:
      --version  Print the installed version and exit.
      --help     Show this message and exit.

    Commands:
      run         Build the simulation in FILE and run it, or run replications...
      check       Check that each blueprint or builder file in FILE...
      test        Run the tests of each file in FILE...
      explain     Show the model in SOURCE as a graph, with its utilisation,...
      experiment  Run the experiment in FILE and write its artifacts and report.
      report      Build the report of an experiment again from the artifacts in...
      warmup      Suggest a warm-up: the time from which each measure has settled.
      fit         Fit a column of FILE to the distribution families, and exit 1...
      dist        List the distribution families, or convert parameters to a...
      discover    Write a blueprint from LOG: its tasks, routes, service times,...
      payload     Write a blueprint that makes records like those of FILE, with...
      compare     Compare LOG with SIMULATED: the order of activities,...
      schema      Print the blueprint JSON Schema.
      serve       Run the simulation server, with its pages and its REST API.
      worker      Run simulations for a desflow server, on this machine or...
      clean       Delete old runs of the server, with their logs, telemetry and...
      mcp         Serve the desflow commands as MCP tools to an AI assistant on...
      examples    List the examples, or download one at the version you have...
      remote      Use a running desflow server: upload simulations, run them,...

      Examples:

        # Run a blueprint, sending its records to its sinks

        $ desflow run shop.yaml

        # Print the first five events, with no services

        $ desflow run shop.yaml --sample 5

        # Find the bottleneck before running

        $ desflow explain shop.yaml

        # List the examples, then download one

        $ desflow examples list

        $ desflow examples get local
    ```

## From a File to an Answer

A study uses the commands in this order. The shop of the `experiment` example goes through all of them, with no service to start:

1. [`desflow examples get`](examples-get.md) downloads a model to start from, or you write your own.
2. [`desflow check`](check.md) finds the mistakes in the file.
3. [`desflow explain`](explain.md) finds the bottleneck before any run: the shop's packers are busy 80% of the time.
4. [`desflow run --sample`](run.md#look-at-the-first-events) prints the first events, so you can see that orders move as you expect.
5. [`desflow run --replications`](run.md#repeat-a-run) measures the wait, with its margin of error: 4.354 seconds, give or take 0.51.
6. [`desflow experiment`](experiment.md) compares two packers with three.

## Which Commands Take Your Model

A command reads a blueprint, and many read a builder file too. That is a Python file with a `SimulationContext` at its top level. The commands import it, so keep `app.run()` under `if __name__ == "__main__":`. A low-level script is run with `python` and studied with functions of `desflow`, which give the same numbers:

| Command | YAML | Builder | Low-level |
|---|---|---|---|
| [`run --sample`](run.md#look-at-the-first-events) | yes | yes | `python shop_low_level.py` |
| [`run`](run.md) | yes | `python shop.py` | `python shop_low_level.py` |
| [`run --replications`](run.md#repeat-a-run) | yes | [`replicate`](../user-guide/results/replications.md#run-replications) | `replicate` |
| [`check`](check.md) | yes | yes | no |
| [`test`](test.md) | yes | yes, with a `tests.yaml` | pytest |
| [`explain`](explain.md) | yes | yes | no |
| [`experiment`](experiment.md) | yes | yes | yes |
| [`warmup`](warmup.md) | yes | [`find_warmup`](../user-guide/results/replications.md#find-the-warm-up) | `find_warmup` |
| [`serve`](serve.md), [`remote`](remote.md) | yes | yes | no |

[`fit`](fit.md) and [`dist`](dist.md) work on numbers, and [`compare`](compare.md) and [`report`](report.md) on the results of a run, so they serve every form. [`discover`](discover.md) and [`payload`](payload.md) write YAML, which the builder can load.

## Shop of These Pages

Most examples of this section use one small shop. Two packers pack an order every 2.5 seconds on average, and each order takes 4 seconds on average:

=== "YAML"

    Download it with `desflow examples get experiment --api yaml`:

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

    Save it as `shop.py`:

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

    Save it as `shop_low_level.py`:

    ```python title="docs/snippets/cli/shop_low_level.py"
    """The shop of the Command Line pages, low-level API: two packers, 4 seconds an order."""

    import itertools

    from desflow import (
        CapacityConfig,
        ConsoleEgress,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        DynamicResource,
        LowLevelModel,
        Sampler,
        SimParameter,
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
        # A mean of 4 seconds (shape times scale)
        service={"packing": DistributionConfig(dist="gamma", shape=4, scale=1)},
        resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
    )
    SERVICE = "Shop.service.packing"


    def pack(env, sampler, packers, task_id):
        """One order. It publishes its records and reports each step to the statistics."""

        def publish(value):
            env.publish_event(f"orders-{task_id + 1}", value, task="pack", instance=task_id)

        step = {"path_id": SERVICE, "sim_id": "Shop", "service": "packing"}
        publish({**step, "status": "queued"})
        env.stats.task_queued("pack", task_id)
        with packers.request() as request:
            yield request
            publish({**step, "status": "started"})
            env.stats.task_started("pack", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
            publish({"event_type": "order_packed"})
            env.stats.task_finished("pack", task_id)


    def orders(env, sampler, packers):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(pack(env, sampler, packers, task_id))


    def model(env, sampler):
        """Builds the shop in the environment it is given."""
        env.registry.register_sim_parameter(PARAMS)
        env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))


    # replicate, find_warmup and run_experiment take this model
    shop = LowLevelModel(model, sim_id="Shop")

    if __name__ == "__main__":
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        model(env, Sampler(seed=42))
        env.run(until=600)
        env.teardown()
    ```

## Exit Codes

| Exit code | When |
|---|---|
| 0 | the command did its work. A `run` that you stop with Ctrl+C also ends with 0, after its sinks have written their records |
| 1 | the file cannot be loaded, a `run` fails on the way, a test or a check of an experiment fails, a search finds no setting that keeps the limits, `warmup` finds no warm-up because the measure does not settle, no distribution fits, `dist` has no formula for the family, `remote status` finds a part of the server that does not work, or a sink of a `run` [lost records](../user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) |
| 2 | an option or a file name is wrong, or a file that exists would be written over |

`desflow remote` has [exit codes of its own](../server/from-a-terminal.md#use-the-output-in-a-script).
