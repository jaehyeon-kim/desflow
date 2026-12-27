# desflow

**Realistic event streams from a simulation you can steer while it runs.**

desflow simulates a place where people or things wait for each other, such as a shop, a clinic or a support desk. It answers how many people the place needs, and it writes the events of that place as data. Most test data generators write random rows. Here, orders queue for packers, waits grow at busy times, and a backlog builds when orders arrive faster than they can be packed. Each change in the data has a cause in the model, as in a real system. [Why desflow](about/why-desflow.md) tells how it began.

<div align="center">
  <img src="assets/server/live-change.gif" alt="A run on the desflow server: the queue for two packers grows, a third packer is added in the browser, and the queue clears" width="800" />
</div>

This shop runs on the desflow server. Orders wait for two packers, a third is added in the browser, and the queue clears.

If you need only a table of plausible names and numbers, with no process behind them, a library such as [Faker](https://faker.readthedocs.io/) is simpler. desflow is for data in which one thing causes another.

## A First Look

This model is a shop with one packer. An order arrives about every 2 seconds and takes 1.5 seconds to pack:

=== "YAML"

    ```yaml title="docs/snippets/yaml/first_shop.yaml"
    # First Simulation tutorial: the shop as a blueprint.
    # Run it with: desflow run first_shop.yaml
    simulation:
      sim_id: Shop
      factor: 1.0  # 1 simulated second takes 1 real second
      random_seed: 42  # the same arrival times on every run

    resources:
      packers: {current_cap: 1, max_cap: 1}

    services:
      # Every order takes exactly 1.5 seconds to pack
      packing: {dist: constant, value: 1.5}

    arrivals:
      # One order every 2 seconds on average; each arrival spawns pack_order
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        # The value of the finished event
        payload: {event_type: order_packed}

    egress:
      - {type: Console}

    run: {until: 20}

    tests:
      # Run with: desflow test first_shop.yaml
      - name: seven_orders_in_20_seconds
        expect: {tasks.pack_order.finished: 7}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/first_shop.py"
    """The First Simulation tutorial: the shop, with the SimulationContext builder.

    One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
    order. Every record is printed to the terminal.
    """

    import logging

    from desflow import ConsoleEgress, SimulationContext

    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
    )

    app = (
        # 1 simulated second = 1 real second; a seed gives the same arrivals every run
        SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=1)
        # Every order takes exactly 1.5 seconds to pack
        .add_service("packing", dist="constant", value=1.5)
        # One order every 2 seconds on average; each arrival spawns pack_order
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int):
        # Requests a packer, waits the packing time, releases the packer.
        # The returned dictionary is the value of the finished event.
        return {"event_type": "order_packed"}


    app.add_egress(ConsoleEgress())

    if __name__ == "__main__":
        app.run(until=20)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/first_shop_low_level.py"
    """The First Simulation tutorial: the shop, on the low-level API.

    One packer, orders arriving about every 2 seconds, and 1.5 seconds of packing per
    order. Every record is printed to the terminal.
    """

    import logging

    from desflow import (
        CapacityConfig,
        ConsoleEgress,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        DynamicResource,
        Sampler,
        SimParameter,
    )

    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        service={"packing": DistributionConfig(dist="constant", value=1.5)},
        resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
    )
    SEED = 42  # the same arrival times on every run


    def pack_order(env, sampler, packers, key, task_id):
        """One order: wait for a packer, pack it, release the packer."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        with packers.request() as request:
            yield request
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
            )
            service = env.registry.get_config(path_id)
            yield env.timeout(sampler.sample(service))
            publish({"event_type": "order_packed"})


    def order_generator(env, sampler, packers):
        """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
        arrival = env.registry.get_config("Shop.arrival.orders")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(arrival))
            key = f"orders-{task_id + 1}"
            env.process(pack_order(env, sampler, packers, key, task_id))
            task_id += 1


    SINKS = [ConsoleEgress()]  # passed to env.setup_egress in run below


    def run(until=20, factor=1.0):
        env = DynamicRealtimeEnvironment(factor=factor, strict=False)
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress(SINKS)

        packers = DynamicResource(env, "Shop", "packers")
        sampler = Sampler(seed=SEED)

        env.process(order_generator(env, sampler, packers))
        try:
            env.run(until=until)
        finally:
            env.teardown()
        return env


    if __name__ == "__main__":
        run()
    ```

Save the YAML file as `first_shop.yaml`, and `desflow run first_shop.yaml` runs it. It prints a record each time something happens to an order. The third order arrives while the packer is busy, so it waits:

```text
sim_ts 5.024  orders-3  queued
sim_ts 6.434  orders-3  started
sim_ts 7.934  orders-3  order_packed
```

`sim_ts` is the time in the simulation, in seconds, and the records are shortened here. [First Simulation](learn/first-model/first-simulation.md) builds this shop step by step.

## Where to Start

If you are new to simulation, follow one path: [Installation](installation.md), then [What Is Discrete-Event Simulation?](learn/what-is-des.md), then the [tutorial](learn/first-model/first-simulation.md), which builds one shop page by page.

If you have a task in mind, start here:

| To | Start with |
|---|---|
| **Learn** | [Learn](learn/index.md) teaches simulation from the start |
| Move a SimPy model to desflow | [Coming from SimPy](simpy/coming-from-simpy.md) |
| See complete models and data sets to download | [Examples](gallery/index.md) |
| **Build a model** | [Build a Model](user-guide/model-parts/index.md) has every page by what happens in your process |
| Give a shop opening hours, or a rush at noon | [Opening Hours and Rush Times](how-to/modelling/time-varying-arrivals.md) |
| Give workers different speeds and skills | [Worker Skills, Speeds and Hours](user-guide/resources/named-units.md#speeds-and-working-hours) |
| Build a model from the event log of a real process (process mining) | [Build a Model from a Log](how-to/analysis/build-from-a-log.md) |
| **Answer a question with a study** | [Run a Study](user-guide/results/index.md) has every page |
| Find how many people you need, such as packers | [Choose the Number of Workers](how-to/analysis/how-many-people.md), with a finished model to copy |
| Use a server that a colleague runs, in the browser | [Use a Colleague's Server](server/browser-ui.md#use-a-colleagues-server) |
| Compare two designs and say which is better | [Comparing Designs](learn/studies/comparing-designs.md) |
| Let desflow search for the best setting | [Search for the Best Setting](user-guide/results/search-and-calibrate.md#search-for-the-best-setting) |
| Fit service times to measured data | [Fitting the Inputs](learn/inputs/fit-the-inputs.md) |
| **Generate and send data** | [Generate and Send Data](how-to/index.md) has every page by task |
| Make records like your own, from samples or a schema | [Records from Samples or Schema](how-to/generate-data/payloads-from-your-records.md) |
| Stream events to Kafka | [Kafka Digital Twin](gallery/simulation-models/kafka.md) |
| **Run live** | [Run Live](user-guide/live-runs-and-connectors/index.md) has every page |
| Write history at full speed, then keep streaming | [Parquet History, Kafka Live](gallery/simulation-models/backfill-live.md) |
| Change a value while the model runs | [Change Values During a Run](user-guide/live-runs-and-connectors/live-parameters.md) |
| **Test your systems** | [Test Your Systems](testing/index.md) has every page |
| Test a pipeline with late, repeated or missing records | [Test a Data Pipeline](how-to/analysis/test-on-faulty-records.md) |
| Score an alert or a detector on faults you planted | [Test an Alert](how-to/analysis/test-a-pipeline.md) |
| Let the data change at a known time (drift), with the time written down | [Record What a Change Was For](user-guide/live-runs-and-connectors/scenarios.md#record-what-a-change-was-for) |
| Find out how well an AI agent finds a fault | [Test an AI Agent](server/test-an-agent.md) |
| Train an agent with rewards (reinforcement learning, OpenEnv) | [Train an Agent with OpenEnv](server/openenv.md) |
| **Run it for others** | |
| Run simulations for a team, from a browser or on a schedule | [First Run](server/first-run.md) on the server |
| Host the server for a team | [Docker](server/docker.md), then [Team Access and Workers](server/team-access-and-workers.md) |
| Start a study from Airflow, Dagster, Prefect or Kestra | [Integrations](integrations/index.md) |
| Give an AI assistant the desflow commands | [AI Assistants](ai/index.md) |
| **Something is wrong** | |
| `desflow check` or `run` refuses the file | [When Something Is Wrong](user-guide/writing-a-model/blueprints.md#when-something-is-wrong) |
| The run does not end | [End After a Time](user-guide/time-and-pacing/run-length.md#end-after-a-time) |
| The queue only grows | [Queue Order](user-guide/resources/units-and-queues.md#queue-order) and [`desflow explain`](cli/explain.md) |
| The run is slow, or records are lost | [When a Sink Is Slow or Breaks](user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) |
| **Look something up** | |
| What to do for a newer version | [Changelog](about/changelog.md), under Upgrading |
| A YAML key, a class or a route of the server | [YAML Keys](reference/yaml-keys.md), [Python API](reference/api/index.md) and [Server REST API](server/api.md) |

## What You Can Do

### Describe a Process

A model names what arrives, what is done to it and who does it. Write it as a YAML file with no Python, called a **blueprint**, as a Python script, or as [SimPy](https://simpy.readthedocs.io/) code. [All three](user-guide/writing-a-model/index.md) publish the same records. The [model parts](user-guide/model-parts/index.md) cover what a real process has: routing and rework, priorities, batches, breakdowns, stock that runs out, and customers who leave a queue.

### Build a Model from an Event Log

A process that already runs leaves an event log, such as the records of a ticket system. `desflow discover` reads it, from a file, cloud storage, PostgreSQL, Iceberg or Kafka, and writes the model: the order of the steps, how long each takes, who does the work, and the fields of the records. This is the model it found in ten days of a shop's packing line:

<div align="center">
  <img src="assets/diagrams/packing-line-model.png" alt="The model found in the log of a packing line: orders are picked and sorted, and either packed and checked or sent as they are, by one picker and three packers" width="640" />
</div>

The model then answers what the log cannot. With three packers, an order waits 4 minutes to be sorted. With two, it waits hours, and the queue keeps growing. [Build a Model from a Log](how-to/analysis/build-from-a-log.md) goes from the log to this answer, and shows how close the model is to cases it has not seen. [Discover Models and Compare Logs](user-guide/model-parts/event-logs.md) covers harder processes: work done in batches, orders with items of their own, workers who differ, and a model that starts from the cases that are open now. With no log, [Records from Samples or Schema](how-to/generate-data/payloads-from-your-records.md) starts from a few sample records or a schema.

### Choose Between Designs

`desflow explain` finds the bottleneck of a model before any run. `desflow experiment` then runs each design many times on the same random orders, and gives each result with a 95% interval, which shows how far chance alone could move it. For a shop that asks whether to add a third packer:

| Design | Mean wait, 95% interval | Packers busy |
|---|---|---|
| two packers | 4.52 s, from 3.95 to 5.10 | 80% |
| three packers | 0.53 s, from 0.49 to 0.58 | 53% |

[Compare Designs (Experiments)](user-guide/results/experiments.md#example-an-experiment) has the files of this study, and [Experiment Results](user-guide/results/experiment-results.md) explains its report. New to this? [Comparing Designs](learn/studies/comparing-designs.md) teaches the method step by step, on a busier shop.

### Run Simulations on a Server

[The server](server/index.md) gives a team one place for its simulations. It needs no other service:

```bash
uv tool install "desflow[server]"
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. The recording at the top of this page is a run on this server.

Upload a model, start it from the browser or the REST API, and change its rates and capacities while its graph and charts follow. A [schedule](server/schedules.md) writes a dataset every night, and each run keeps the version, the values and the seed it used. For a team, PostgreSQL holds the state and [workers](server/team-access-and-workers.md) on other machines take the runs, and [Grafana](server/backup-upgrade-monitoring.md#watch-the-server-in-grafana) can show them beside your other systems.

### Feed a Data Pipeline

One run writes to several places at once, each with its own filter: Kafka, Redis, PostgreSQL, Iceberg tables, an HTTP address, an OpenTelemetry receiver, and Parquet or JSONL files on local disk or in cloud storage. It can write months of history at full speed and then [carry on live](gallery/simulation-models/backfill-live.md). [Choose a Sink (Egress)](user-guide/live-runs-and-connectors/egress.md) shows each sink. The diagram shows how a model, its live parameters and its connectors fit together:

<div align="center">
  <img src="assets/diagrams/architecture.png" alt="desflow architecture" width="900" />
</div>

### Test a Detector or a Model Against Known Answers

A scenario plants a fault at a set time, such as a surge of orders, and a separate sink receives the [ground truth](learn/running-live/live-changes.md#write-events-and-labels-apart): what changed, when and why. An alert or a machine learning model can then be scored on data whose answer is known.

The fault can also be in the delivery. [Delivery faults](user-guide/live-runs-and-connectors/delivery-faults.md) make one sink receive records late, twice, damaged or not at all, while another sink holds what was really sent. So a test can check that a pipeline still gives the right result.

A task can also [ask a system outside the model](user-guide/tasks-and-processes/decisions.md) for a decision, such as a recommender, and the simulation shows what its answers do to the queues.

### Test an AI Agent

The server [hides a fault in a simulation](server/test-an-agent.md) and lets an AI agent look for it. The agent runs the simulation on, reads it and changes it with MCP tools, then says what is wrong. The score compares its answer with the fault that was planted, with no language model as a judge, and the same seed gives the same test. This is the result of a simple agent on a shop whose orders have become slow:

```text
seed 1: slow_packing, score 1.0, {'fault': 1.0, 'began_at': 1.0, 'goal': 1.0}
seed 2: none, score 1.0, {'fault': 1.0}
```

An agent can also [look after a run](server/ai-agents.md) that is not a test, within the limits that the model sets.

### Work with an AI Assistant

The [plugin](ai/plugin.md) for Claude Code, Codex and Antigravity gives the assistant the desflow skill and the desflow commands as tools. It then writes a model from your description, checks it and runs it.

## Commands

The package comes with the `desflow` command. It runs, checks, compares and fits models with no Python to write, and it starts the server. Each command has a page with an example and its output, and [Command Line](cli/index.md) says in which order to use them.

| Command | What you use it for |
|---|---|
| [`desflow examples`](cli/examples.md), [`desflow examples list`](cli/examples-list.md), [`desflow examples get`](cli/examples-get.md) | list the examples with `list`, and download one with `get` |
| [`desflow explain`](cli/explain.md) | check a model for bottlenecks before a long run |
| [`desflow check`](cli/check.md) | check that blueprints and builder files build, without running them |
| [`desflow run`](cli/run.md) | run a blueprint, or its replications with a 95% interval for each statistic |
| [`desflow test`](cli/test.md) | run the `tests` of a blueprint and report the statistics that differ |
| [`desflow warmup`](cli/warmup.md) | find how long a run needs before its measures settle |
| [`desflow experiment`](cli/experiment.md) | compare designs of a model and check them against bounds |
| [`desflow report`](cli/report.md) | build an experiment's report again from its files |
| [`desflow fit`](cli/fit.md) | fit every distribution family to measured times |
| [`desflow dist`](cli/dist.md) | turn a mean and a standard deviation into a family's parameters, and back |
| [`desflow discover`](cli/discover.md) | write a blueprint from the event log of a real process |
| [`desflow compare`](cli/compare.md) | measure how far one event log is from another |
| [`desflow payload`](cli/payload.md) | write a blueprint from sample records or a schema |
| [`desflow schema`](cli/schema.md) | print the blueprint JSON Schema, for an editor |
| [`desflow mcp`](cli/mcp.md) | serve the commands as tools to an AI assistant on your machine |
| [`desflow serve`](cli/serve.md) | run the simulation server, with its pages, its REST API and its schedules |
| [`desflow remote`](cli/remote.md) | upload, start and change simulations on a server from a terminal |
| [`desflow worker`](cli/worker.md) | run simulations for a server on another machine |
| [`desflow clean`](cli/clean.md) | delete the old runs of a server |
