# Schedules

A schedule starts a run of a simulation at the times of a cron expression. Each run it starts is an ordinary run, with its own page, log and files.

---

## Add a Schedule

This schedule makes a dataset of the 24 hours before 02:00, every night at that time. In the browser, press **New schedule** on **Schedules**:

![The form New schedule: Nightly dataset of the shop at 0 2 * * *, to 86400 simulation seconds, as fast as it can, from one day before](../assets/server/schedule-form.png)

Through the API, send it as JSON. This one also starts the runs that were missed while the server was stopped, up to the newest 10:

```json title="docs/snippets/server/schedules/nightly-dataset.json"
{
  "name": "Nightly dataset",
  "simulation": "shop",
  "cron": "0 2 * * *",
  "factor": 0,
  "until": 86400,
  "logical_start_time": "-1d",
  "catchup": "all"
}
```

```bash title="docs/snippets/server/commands.sh:schedule"
curl -u user:password --json @schedules/nightly-dataset.json \
  http://127.0.0.1:8090/api/v1/schedules
```

The shop has a file sink, so each run leaves its dataset in [its folder](runs.md#stored-run-data), under `storage/runs/<run_id>/files/`. For a table or a topic, give the simulation another [sink](../generate-and-send-data/write-records-out/choose-a-sink.md).

The answer is the whole schedule, with its `schedule_id` and its `next_run_at`. Besides the fields below, a schedule takes the [values of a run](runs.md#start-values): `version`, `params`, `until`, `factor`, `seed`, `logical_start_time` and `go_live_at`. With no `version`, each run uses the version that is current when it is due.

| Field | Default | Meaning |
|---|---|---|
| `name` | none | a name that no other schedule has |
| `cron` | none | five fields: minute, hour, day of the month, month and day of the week. `0 9 * * 1-5` is 09:00 from Monday to Friday |
| `timezone` | `UTC` | the time zone of the cron expression, such as `Australia/Sydney` |
| `overlap` | `skip` | what to do when an earlier run of the schedule is still active |
| `catchup` | `latest` | which of the runs missed while the server was stopped to start |
| `max_catchup` | `10` | the most runs that `catchup: all` starts |
| `enabled` | `true` | whether it starts runs |

A change sends only the fields that differ. One of `cron` or `timezone` sets the next due time again, counted from now. This one switches a schedule off. When you switch it on again, it goes on from the next due time and starts none that it missed while it was off:

```bash title="docs/snippets/server/commands.sh:schedule-off"
curl -u user:password -X PATCH --json '{"enabled": false}' \
  http://127.0.0.1:8090/api/v1/schedules/1
```

---

## Overlap and Catch-Up

`overlap` decides what happens when a run is due and an earlier one of the same schedule has not ended:

- **`skip`:** no new run starts.
- **`allow`:** the new run starts beside the earlier one.
- **`replace`:** the earlier run is stopped, and the new one starts when it has ended. An earlier run goes on when the new one cannot start, such as after an upload with an error.

`catchup` decides what happens to the times that passed while the server was stopped:

- **`latest`:** one run starts, for the newest missed time.
- **`none`:** nothing starts for a time that is more than 60 seconds past.
- **`all`:** a run starts for each missed time, up to the newest `max_catchup`. With `skip` and `replace` they run one after another, oldest first.

---

## Times in a Scheduled Run

In a scheduled run, `now` and a time such as `-1d` count from the time the run was due, not from the time it started. The simulation's clock starts at the due time too, unless the schedule or the model sets `logical_start_time`. A dataset run that was due at 02:00 and starts at 11:00, because the server was down, therefore covers the same day.

When daylight saving time ends, one hour of the night comes twice. A schedule with a fixed hour, such as `30 2 * * *`, runs once that night, and an hourly one runs in both hours. When daylight saving time starts, one hour does not exist that night. A run due in that hour starts when the hour would have ended.

---

## Common Schedules

Each file below is a complete request.

### A Daily Demo

The shop runs in real time for 30 minutes from 14:00:

```json title="docs/snippets/server/schedules/daily-demo.json"
{
  "name": "Daily demo",
  "simulation": "shop",
  "cron": "0 14 * * *",
  "until": 1800
}
```

### Business Hours

It runs for 8 hours from 09:00 on working days, in local time:

```json title="docs/snippets/server/schedules/business-hours.json"
{
  "name": "Business hours",
  "simulation": "shop",
  "cron": "0 9 * * 1-5",
  "timezone": "Australia/Sydney",
  "until": 28800
}
```

### Continuous Run

With no `until`, the run goes on until the next midnight, when a fresh one replaces it. The schedule starts none before midnight, also after a restart of the server. Only when the server was stopped at midnight does it start the missed run at once. To have one until then, start it by hand and give it an `until` that ends it by midnight, because the schedule replaces only the runs it started itself:

```json title="docs/snippets/server/schedules/always-on.json"
{
  "name": "Always on",
  "simulation": "shop",
  "cron": "0 0 * * *",
  "overlap": "replace"
}
```

### A Weekly Load Test

`params` raises the arrival rate and the packers for this schedule only. Other schedules of the shop keep the model's values:

```json title="docs/snippets/server/schedules/weekly-load-test.json"
{
  "name": "Weekly load test",
  "simulation": "shop",
  "cron": "0 3 * * 6",
  "until": 3600,
  "params": {
    "Shop.arrival.orders.rate": 1.5,
    "Shop.resources.packers.current_cap": 5
  }
}
```

### A Planned Fault

A fault at a known time is a `scenario` of the model, not a setting of the schedule, so it is a simulation of its own. This one is the shop with these steps added:

=== "YAML"

    ```yaml title="docs/snippets/server/shop-fault/main.yaml:fault"
    scenario:
      - {at: 5 min, path: Shop.resources.packers.current_cap, value: 1}
      - {at: 15 min, path: Shop.resources.packers.current_cap, value: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/server/shop-fault-builder/main.py:fault"
    app.add_step(at="5 min", path="Shop.resources.packers.current_cap", value=1)
    app.add_step(at="15 min", path="Shop.resources.packers.current_cap", value=2)
    ```

=== "Low-level"

    ```python title="docs/snippets/server/shop-fault-low-level/main.py:fault"
    app.add_step(at="5 min", path="Shop.resources.packers.current_cap", value=1)
    app.add_step(at="15 min", path="Shop.resources.packers.current_cap", value=2)
    ```

Upload it from its own folder, with `main.py` in place of `main.yaml` for the Builder and the Low-level form, then schedule it:

```bash title="docs/snippets/server/commands.sh:upload-fault"
curl -u user:password -X PUT -F "files=@main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/shop-fault
```

```json title="docs/snippets/server/schedules/planned-fault.json"
{
  "name": "Planned fault",
  "simulation": "shop-fault",
  "cron": "30 10 * * 1",
  "until": 1800
}
```

### A Repeatable Test

A fixed seed and a fixed start time give the same records every night, so a difference downstream comes from the pipeline and not from the data:

```json title="docs/snippets/server/schedules/repeatable-test.json"
{
  "name": "Repeatable test",
  "simulation": "shop",
  "cron": "0 4 * * *",
  "factor": 0,
  "until": 3600,
  "seed": 7,
  "logical_start_time": "2026-01-01T00:00:00"
}
```

---

## Troubleshooting

- **An error on the schedule:** `last_error` says why its last due time could not be handled.
- **A `failed` run appears instead:** the current version of the simulation has an error, or the schedule's values no longer fit it. The run's `error` says which.
- **A message on the pages that the scheduler has not run:** the scheduler looks for due schedules every 5 seconds, and [`GET /api/v1/health`](backup-upgrade-monitoring.md#health-check) answers `503` when its last look is more than 30 seconds old. Look at the [server's own log](backup-upgrade-monitoring.md#server-log).

---

## Full Files

??? example "A Planned Fault"

    === "YAML"

        ```yaml title="docs/snippets/server/shop-fault/main.yaml"
        # The shop of ../shop/main.yaml with a planned fault: after five minutes one of the two
        # packers leaves, and ten minutes later comes back.
        # tests/docs/test_docs_server.py uploads it and adds its schedule.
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

        scenario:
          - {at: 5 min, path: Shop.resources.packers.current_cap, value: 1}
          - {at: 15 min, path: Shop.resources.packers.current_cap, value: 2}
        ```

    === "Builder"

        ```python title="docs/snippets/server/shop-fault-builder/main.py"
        """The shop that the Server pages upload, builder API, with a planned fault. An order comes every 2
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


        app.add_step(at="5 min", path="Shop.resources.packers.current_cap", value=1)
        app.add_step(at="15 min", path="Shop.resources.packers.current_cap", value=2)
        ```

    === "Low-level"

        ```python title="docs/snippets/server/shop-fault-low-level/main.py"
        """The shop that the Server pages upload, low-level API, with a planned fault. An order comes every 2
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

        app.add_step(at="5 min", path="Shop.resources.packers.current_cap", value=1)
        app.add_step(at="15 min", path="Shop.resources.packers.current_cap", value=2)
        ```

??? example "Add a Schedule, and Common Schedules"

    ```json title="docs/snippets/server/schedules/nightly-dataset.json"
    {
      "name": "Nightly dataset",
      "simulation": "shop",
      "cron": "0 2 * * *",
      "factor": 0,
      "until": 86400,
      "logical_start_time": "-1d",
      "catchup": "all"
    }
    ```

    ```json title="docs/snippets/server/schedules/daily-demo.json"
    {
      "name": "Daily demo",
      "simulation": "shop",
      "cron": "0 14 * * *",
      "until": 1800
    }
    ```

    ```json title="docs/snippets/server/schedules/business-hours.json"
    {
      "name": "Business hours",
      "simulation": "shop",
      "cron": "0 9 * * 1-5",
      "timezone": "Australia/Sydney",
      "until": 28800
    }
    ```

    ```json title="docs/snippets/server/schedules/always-on.json"
    {
      "name": "Always on",
      "simulation": "shop",
      "cron": "0 0 * * *",
      "overlap": "replace"
    }
    ```

    ```json title="docs/snippets/server/schedules/weekly-load-test.json"
    {
      "name": "Weekly load test",
      "simulation": "shop",
      "cron": "0 3 * * 6",
      "until": 3600,
      "params": {
        "Shop.arrival.orders.rate": 1.5,
        "Shop.resources.packers.current_cap": 5
      }
    }
    ```

    ```json title="docs/snippets/server/schedules/planned-fault.json"
    {
      "name": "Planned fault",
      "simulation": "shop-fault",
      "cron": "30 10 * * 1",
      "until": 1800
    }
    ```

    ```json title="docs/snippets/server/schedules/repeatable-test.json"
    {
      "name": "Repeatable test",
      "simulation": "shop",
      "cron": "0 4 * * *",
      "factor": 0,
      "until": 3600,
      "seed": 7,
      "logical_start_time": "2026-01-01T00:00:00"
    }
    ```
