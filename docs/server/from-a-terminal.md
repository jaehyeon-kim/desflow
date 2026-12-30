# From a Terminal

`desflow remote` is the command-line client of the server. It uploads a folder, starts a run and waits for its end, changes a run while it goes on, and reads its figures. It is part of `desflow`, so the client machine needs no `server` extra. The commands are grouped by what they work on: `sim`, `run`, `schedule`, `secret` and `evaluation`.

---

## Address and Login

Without a setting, the commands call `http://127.0.0.1:8090` with the default login, which is the server of [First Run](first-run.md). For another server, set its address and login:

```bash title="docs/snippets/server/remote.sh:connect"
export DESFLOW_URL=https://desflow.example.com
export DESFLOW_USER=admin
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
```

`--url` names another address for one command. There is no option for the password, because other programs on the machine can read a command line. This shows whether the server works, and ends with the exit code 1 when a part of it does not:

```bash title="docs/snippets/server/remote.sh:status"
desflow remote status
```

```text
Server       http://127.0.0.1:8090
Database     ok
Storage      ok
Scheduler    ok
Runs         0 active of at most 18, 0 queued
```

---

## Upload a Simulation

`sim push` uploads every file of a folder, waits until the server has read them, and says why when the version cannot run. The folder needs a `main.yaml` or a `main.py`, and its name is the name of the simulation. This is the folder `shop` with the [`main.yaml` of First Run](first-run.md#upload-the-shop):

```bash title="docs/snippets/server/remote.sh:push"
desflow remote sim push shop
desflow remote sim show shop
```

```text
shop: version 1 (3845c415b002b355)
shop, version 1 (3845c415b002b355)
Files   main.yaml
Until   -
Factor  1

PARAMETER                           VALUE  UNIT
Shop.arrival.orders.rate            0.5    per second
Shop.service.packing.mean           3      s
Shop.service.packing.std            0.5    s
Shop.resources.packers.current_cap  2      units
Shop.resources.packers.max_cap      5      units
Shop.resources.packers.queue_limit  -      waiting
```

A single file works too, and `--name` gives another name. `sim list` lists what is on the server, and `sim delete` asks before it deletes, unless `--yes` is given:

```bash title="docs/snippets/server/remote.sh:push-file"
desflow remote sim push shop/main.yaml --name shop-two
desflow remote sim list
desflow remote sim delete shop-two --yes
desflow remote sim list --deleted
```

`sim show` also shows what the [queueing formulas](../run-a-study/check-the-model/check-against-theory.md) say about the simulation, and the text of a file. `--version` reads an older version, by the text in brackets above:

```bash title="docs/snippets/server/remote.sh:sim"
desflow remote sim show shop --graph
desflow remote sim show shop --version 3845c415b002b355 --file main.yaml
```

---

## Start a Run

`run start` prints the id of the new run. With `--wait` it stays until the run ends, and its exit code is 1 unless the run finished, so a script, a CI job or an orchestrator can use it as a step:

```bash title="docs/snippets/server/remote.sh:run-wait"
desflow remote run start shop --until 8h --factor 0 --seed 7 --wait
```

```text
be57f7cd-cd2a-4231-b984-7f2adb7c7e6a
finished at 28800 s
```

`--set` starts the run with another value, and is repeated for more. The other options are the fields of [Start Values](runs.md#start-values). A script that may run twice gives a `--request-key`, because the same key starts no second run:

```bash title="docs/snippets/server/remote.sh:run-values"
desflow remote run start shop --set Shop.resources.packers.current_cap=3 \
  --set Shop.arrival.orders.rate=0.8 --until 8h --factor 0 \
  --logical-start-time 2026-03-02T09:00:00+00:00 \
  --reason "three packers at the evening rate" --request-key evening-2026-03-02
```

---

## Follow and Change a Run

This run makes an hour of history as fast as it can, and then [goes on in real time](../run-live/speed-and-pacing.md#go-live). The other commands take its id from a variable:

```bash title="docs/snippets/server/remote.sh:run-live"
RUN_ID=$(desflow remote run start shop --factor 0 --logical-start-time -1h --go-live-at now)
desflow remote run show $RUN_ID
```

`run set` changes parameters while the run goes on, and `run show --changes` lists every change with its reason:

```bash title="docs/snippets/server/remote.sh:set"
desflow remote run set $RUN_ID Shop.resources.packers.current_cap=4 --reason "busy hour"
desflow remote run show $RUN_ID --changes
```

```text
Shop.resources.packers.current_cap: 2 to 4 at 3601.2 s
CLOCK   PARAMETER                           OLD  NEW  BY    REASON
3601.2  Shop.resources.packers.current_cap  2    4    user  busy hour
```

`run records` prints the newest records, one JSON object for each line, and `run log` prints what the run logged:

```bash title="docs/snippets/server/remote.sh:look"
desflow remote run records $RUN_ID --types event --limit 3
desflow remote run log $RUN_ID --tail 20
```

`--follow` prints each record as it comes, until the run ends. It exits with 2 when the server ends first, so that a script does not take that for the end of the run:

```bash title="docs/snippets/server/remote.sh:follow"
desflow remote run records $RUN_ID --types event,change,status --follow
```

`run stop` ends the run once its sinks have written their records, and `run list` lists the newest runs:

```bash title="docs/snippets/server/remote.sh:stop"
desflow remote run stop $RUN_ID
desflow remote run list --sim shop --status stopping,stopped --limit 5
```

The figures stay after the run. `run show --graph` prints the last reading of each part, `run show --movements` the path of the first entities through the model, and `run telemetry` every reading, or with `--csv` each point of it over the run:

```bash title="docs/snippets/server/remote.sh:telemetry"
desflow remote run show $RUN_ID --graph
desflow remote run show $RUN_ID --movements
desflow remote run telemetry $RUN_ID
desflow remote run telemetry $RUN_ID --path Shop.stats.tasks.pack.wait_mean --csv > wait.csv
```

---

## Schedules, Secrets and Evaluations

[Schedules](schedules.md) explains the fields of a schedule. `schedule change` leaves alone what you do not name, except that `--set` replaces every start value:

```bash title="docs/snippets/server/remote.sh:schedule"
desflow remote schedule create morning shop "0 6 * * *" --timezone Australia/Sydney \
  --until 8h --factor 0 --overlap skip --catchup all --max-catchup 3 --disabled
desflow remote schedule list
desflow remote schedule show 1
desflow remote schedule change 1 --cron "0 7 * * *" --on
desflow remote schedule delete 1 --yes
```

A [secret](secrets.md) is read from a file or typed, and the server never prints it again. `--keep` changes only which simulations get it:

```bash title="docs/snippets/server/remote.sh:secret"
desflow remote secret set SHOP_DB_PASSWORD --sim shop < password.txt
desflow remote secret set SHOP_DB_PASSWORD --sim shop --sim shop-night --keep
desflow remote secret list
desflow remote secret delete SHOP_DB_PASSWORD --yes
```

`evaluation start` hides a fault in a run and prints the address and the token for the agent. The page [AI Agent Tests](../test-your-systems/test-an-ai-agent.md) explains both. `evaluation show` gives the fault, the answer, the score and every call:

```bash title="docs/snippets/server/remote.sh:evaluation"
desflow remote evaluation start slow-orders --seed 1
desflow remote evaluation list --sim slow-orders
```

```bash title="docs/snippets/server/remote.sh:evaluation-show"
desflow remote evaluation show $EVALUATION_ID
```

---

## Use the Output in a Script

Most commands take `--json`, which prints the answer of the [Server REST API](api.md) unchanged:

```bash title="docs/snippets/server/remote.sh:json"
desflow remote run list --json --url http://127.0.0.1:8090
```

| Exit code | Meaning |
|---|---|
| `0` | the command did what it says |
| `1` | the server refused it, or the run did not finish. The reason is on standard error |
| `2` | an option is wrong, or no desflow server answered |

[`desflow remote`](../cli/remote.md) lists every command and option.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/server/shop/main.yaml"
        # The shop that the Server pages upload. An order comes every 2 seconds on average, and
        # two packers take 3 seconds on average to pack one. factor: 1 runs it in real time, so
        # there is time to watch it and change it.
        # tests/docs/test_docs_server.py uploads it and runs the commands of the pages.
        simulation: {sim_id: Shop, factor: 1}

        resources:
          packers: {current_cap: 2, max_cap: 5}

        services:
          packing: {dist: normal, mean: 3 s, std: 0.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        egress:
          # A file in the run's working folder, which the server stores with the run
          - type: Jsonl
            config: {default_path: out/events.jsonl}
        ```

    === "Builder"

        ```python title="docs/snippets/server/shop-builder/main.py"
        """The shop that the Server pages upload, builder API. An order comes every 2
        seconds on average, and two packers take 3 seconds on average to pack one. factor=1
        runs it in real time, so there is time to watch it and change it."""

        from desflow import JsonlStorageEgress, SimulationContext

        app = (
            SimulationContext(sim_id="Shop", factor=1)
            .add_resource("packers", current_cap=2, max_cap=5)
            .add_service("packing", dist="normal", mean=3, std=0.5)
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
            # A file in the run's working folder, which the server stores with the run
            .add_egress(JsonlStorageEgress(default_path="out/events.jsonl"))
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id):
            return {"event_type": "order_packed"}
        ```

    === "Low-level"

        ```python title="docs/snippets/server/shop-low-level/main.py"
        """The shop that the Server pages upload, low-level API. An order comes every 2
        seconds on average, and two packers take 3 seconds on average to pack one. factor=1
        runs it in real time, so there is time to watch it and change it."""

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            JsonlStorageEgress,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=5)},
        )


        def pack(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and leaves its record."""
            env.stats.flow_started("orders")
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack", task_id)
                service = env.registry.get_config("Shop.service.packing")
                yield env.timeout(sampler.sample(service))
            env.publish_event(f"orders-{task_id + 1}", {"event_type": "order_packed"})
            env.stats.task_finished("pack", task_id)
            env.stats.flow_finished("orders")


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack(env, sampler, packers, task_id))


        def model(env, sampler):
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        app = (
            SimulationContext(sim_id="Shop", factor=1)
            .add_low_level(model)
            # A file in the run's working folder, which the server stores with the run
            .add_egress(JsonlStorageEgress(default_path="out/events.jsonl"))
        )
        ```
