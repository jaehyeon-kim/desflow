# Record Format

Everything that a simulation publishes is a record. This page lists the fields of a record and the values they hold. They are the same whichever way you write the model, and every 1.x release keeps their names, types and order, as the [Compatibility Policy](https://jaehyeon.me/desflow/latest/about/compatibility/#stable-parts-of-1x) says.

| Kind          | What it says                                                     | Which sinks get it                                         |
| ------------- | ---------------------------------------------------------------- | ---------------------------------------------------------- |
| **event**     | something happened to an entity: an order was packed             | every sink                                                 |
| **telemetry** | a value at a moment: one packer is busy                          | every sink, but file and table sinks only through a router |
| **label**     | what a scenario step changed, to check a detector against        | a sink with `when: labels`                                 |
| **trace**     | the engine is about to process this event, with `stats.trace` on | a sink with `when: trace`                                  |

This is how the console prints one telemetry record and the three events of one task:

```text
[TEL] {'sim_ts': 10.0, 'timestamp': '...', 'path_id': 'Shop.stats.resources.packers.in_use', 'value': 1}
[EVT] {'sim_ts': 1.6063438520913942, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 1.6063438520913942, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 5.58163205023515, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
```

[Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/#format-of-each-sink) shows what the other sinks write, and [`when`](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/#filter-records-by-sink) gives a sink fewer records.

______________________________________________________________________

## Record Shape

Your own code gets a record as a dictionary with these keys, in this order: a router, a `when` function or a sink that you write.

| Field         | Type                   | Telemetry             | Event                                | Label                                         |
| ------------- | ---------------------- | --------------------- | ------------------------------------ | --------------------------------------------- |
| `stream_type` | string                 | `"telemetry"`         | `"event"`                            | `"label"`                                     |
| `sim_ts`      | float                  | simulation seconds    | simulation seconds                   | simulation seconds                            |
| `timestamp`   | string                 | logical time          | logical time                         | logical time                                  |
| `path_id`     | string                 | the name of the value |                                      |                                               |
| `key`         | string                 |                       | the entity's key, such as `orders-1` |                                               |
| `task`        | string or null         |                       | the task's name, or `None`           |                                               |
| `instance`    | any JSON value or null |                       | the task's instance id, or `None`    |                                               |
| `path`        | string or null         |                       |                                      | the registry path the step changed, or `None` |
| `old`         | any JSON value or null |                       |                                      | the value before the step, or `None`          |
| `new`         | any JSON value or null |                       |                                      | the value after the step, or `None`           |
| `label`       | object                 |                       |                                      | the step's `record` mapping                   |
| `value`       | any JSON value         | a single value        | the event's value                    |                                               |

A JSON Lines sink writes two labels like this:

```text
{"stream_type":"label","sim_ts":30.0,"timestamp":"...","path":"Shop.arrival.orders.rate","old":0.5,"new":1.5,"label":{"fault":"order_surge","cause":"flash sale"}}
{"stream_type":"label","sim_ts":45.0,"timestamp":"...","path":null,"old":null,"new":null,"label":{"fault":"label_printer_offline"}}
```

A trace record has the fields of a telemetry record. Its `value` holds the priority, the number and the type of the event:

```json
{"stream_type": "trace", "sim_ts": 0.0, "timestamp": "...", "path_id": "trace", "value": {"priority": 0, "event_id": 2, "event": "Initialize"}}
```

[Trace the Events](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#trace-the-events) switches it on.

______________________________________________________________________

## Field Values

- **`sim_ts`** is the simulation time in seconds, always a float and never rounded: `5` reads `5.0`.
- **`timestamp`** is `logical_start_time` plus the simulation time, as ISO 8601 text in the [time zone](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/#time-zone) of the run, such as `2026-10-03T12:00:00.000+10:00`. It is cut to the millisecond, so it can differ from `sim_ts` by less than that.
- **`key`** is the arrival's name and a counter from 1, such as `orders-1`, on every event of the entity. [Record Keys](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/values-and-records/#record-keys) shows how to choose another. `key` and `path_id` are always text: `bytes` are decoded, and any other type, such as an `int`, raises a Pydantic `ValidationError`.
- **`task` and `instance`** are the name of the task and the number of its run, from 0. A process of your own can pass anything here, and it is written as it is.
- **`value`, `old`, `new` and `label`** become plain JSON values at any depth. A Pydantic V2 model becomes a dictionary, a datetime becomes ISO text, and a NaN or an infinity becomes `null`. So a capacity with no limit reads `null`.

```python
class Reading(BaseModel):
    sensor: str
    celsius: float
    taken_at: datetime


def readings(context: SimulationContext):
    while True:
        yield context.env.timeout(30.0)
        reading = Reading(
            sensor="spindle", celsius=float("nan"), taken_at=datetime.now()
        )
        # The model becomes a dict, taken_at an ISO string, and NaN becomes None
        context.env.publish_event("sensor-spindle", reading)
```

______________________________________________________________________

## Events of a Task

A task publishes three events for each run that is served, all with the same `key`, `task` and `instance`:

The **finished** event holds exactly what the task returns, or its `payload` in YAML. The value of every other event starts with these four fields:

```json
{"path_id": "Shop.service.packing", "sim_id": "Shop", "service": "packing", "status": "queued"}
```

| `status`      | When it is published                                                                                                                              | More fields                               |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `queued`      | the task joins the queue of its resource, or its `wait` starts                                                                                    |                                           |
| `started`     | it gets its unit, or its service starts                                                                                                           |                                           |
| `balked`      | its `balk` condition held, or its resource already had `queue_limit` requests. It replaces `queued`, unless the task was preempted and asks again | `resource`, when a resource refused it    |
| `reneged`     | its `patience` ran out in the queue                                                                                                               |                                           |
| `failed`      | its `fail` condition held, its wait failed or its function raised. It replaces the finished event                                                 | `reason`                                  |
| `interrupted` | an `interrupt` reached it. It keeps a unit that it holds, unless `on_interrupt` is `abandon`                                                      | `cause`                                   |
| `preempted`   | a request of a higher priority took its unit                                                                                                      | `resource`, `preempted_by`, `usage_since` |
| `resumed`     | it holds its units again after an interrupt or a preemption, and goes on                                                                          |                                           |

- **`cause`** is the value that the interrupt was given, or `null`. When a `subscribe` interrupts the task, it is `{"event": name, "value": value}`, with the name of the task or process subscribed to, or `null` for another event.
- **`preempted_by`** is the key of the entity that took the unit, or `null` when a process that is not a task took it.
- **`usage_since`** is the simulation time at which the task got the unit it lost.

**A simpler task publishes less.** One with a service and no resource has no `queued`. One with no service, resource or `get` has only the finished event. Without a service, `path_id`, `sim_id` and `service` are left out.

**Do not split `path_id`,** because a name may hold `.service.` itself. Read `sim_id` and `service`.

**A breakdown** publishes two events with the name of the resource as `key`, and `task` and `instance` empty: `{"status": "down", "reason": "failure"}` and, after the repair, `{"status": "repaired", "reason": "failure"}`. [Model Breakdowns](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/model-breakdowns/index.md) uses them.

A process of your own publishes what it passes to `env.publish_event(key, value, task=..., instance=...)`.

______________________________________________________________________

## Telemetry Names

`path_id` is the name of the value:

| Published by                                                                                                                                       | `path_id`                                                                                                                                                                                             |
| -------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| the built-in statistics                                                                                                                            | `<sim_id>.stats.` and a name of [Statistic Definitions](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/statistic-definitions/index.md), such as `Shop.stats.resources.packers.in_use` |
| [replications](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/#records-of-replications), once at the end | `<sim_id>.stats.<measure>.replication.<i>` for each replication from 1, then `<sim_id>.stats.<measure>.mean`, `.half_width` and `.n`                                                                  |
| `context.publish(name, value)` and a `telemetry` function in YAML                                                                                  | `<sim_id>.<name>`                                                                                                                                                                                     |
| `env.publish_telemetry(path_id, value)`                                                                                                            | `path_id`, as given                                                                                                                                                                                   |
| the [lag monitor](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#lag), in a run in real time                                        | `system.simulation.lag_seconds`                                                                                                                                                                       |
| a sink with [delivery faults](https://jaehyeon.me/desflow/latest/test-your-systems/all-delivery-faults/index.md)                                   | `system.faults.<sink>.<counter>`, every 60 simulation seconds or every `report_interval`, and once at the end. The counters are `dropped`, `repeated`, `delayed`, `nulled`, `shifted` and `changed`   |

```python
@app.telemetry_loop(interval=10.0)
def report(context: SimulationContext):
    # path_id is Shop.packers_free: the sim_id is added in front
    packers = context.get_resource("packers")
    context.publish("packers_free", packers.capacity - packers.in_use)
```

```python
env = DynamicRealtimeEnvironment(factor=0.0)
env.setup_egress([ConsoleEgress()])
env.publish_telemetry("warehouse.power_kw", 412.5)  # path_id exactly as given
# key, task, instance and value as given; task and instance are optional
env.publish_event("orders-17", {"status": "shipped"}, task="ship", instance=16)
# A ground-truth label, which only a when: labels sink receives
env.publish_label({"fault": "slow_packing"}, path="Shop.service.packing.scale")
```

______________________________________________________________________

## Reserved Payload Keys

A key of `value` that starts and ends with two underscores belongs to desflow. Four of them choose where a sink writes the record, and the sink removes the key first:

| Key          | Sink                                         | Names                                                                                                                                                                                                                                                   |
| ------------ | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `__topic__`  | `KafkaEgress`                                | [the topic](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/route-records-to-topics/index.md). Telemetry always goes to `telemetry_topic`                                                                                               |
| `__table__`  | `IcebergStorageEgress`                       | [the table](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/write-to-iceberg-tables/index.md), as `namespace.table`                                                                                                         |
| `__table__`  | `PostgresEgress`                             | [the table](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/redis-and-postgresql/#postgresql), in the sink with this `table_name`                                                                                           |
| `__path__`   | `ParquetStorageEgress`, `JsonlStorageEgress` | [the file](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/files-s3-and-cloud-storage/#write-a-file-for-each-day), from the working directory or the root of the sink's `filesystem`, not from the folder of `default_path` |
| `__stream__` | `RedisEgress`                                | [the stream](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/redis-and-postgresql/#redis)                                                                                                                                   |

- **A router wins over the key.** That is `topic_router`, `table_router` or `path_router`.
- **A sink drops every reserved key that it does not use,** before its router sees the record, and warns once for each key. The other sinks of the run still get it. Only `PostgresEgress` keeps such a key, as data.
- **To keep a key of your own,** write `source`, not `__source__`.
- **When PostgreSQL and Iceberg read the same `__table__`,** write the namespace into it, or give Iceberg a `table_router`. Iceberg skips a record whose table has no namespace, with a warning.

______________________________________________________________________

## Full Files

Full files

```python
"""The publishing calls of the Record Format page.

tests/docs runs this file unpaced with a console sink, so every record shown is
built for real.
"""

from datetime import datetime

from pydantic import BaseModel

from desflow import ConsoleEgress, DynamicRealtimeEnvironment, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0.0).add_egress(ConsoleEgress())
app.add_resource("packers", current_cap=1, max_cap=1)


@app.telemetry_loop(interval=10.0)
def report(context: SimulationContext):
    # path_id is Shop.packers_free: the sim_id is added in front
    packers = context.get_resource("packers")
    context.publish("packers_free", packers.capacity - packers.in_use)


class Reading(BaseModel):
    sensor: str
    celsius: float
    taken_at: datetime


def readings(context: SimulationContext):
    while True:
        yield context.env.timeout(30.0)
        reading = Reading(
            sensor="spindle", celsius=float("nan"), taken_at=datetime.now()
        )
        # The model becomes a dict, taken_at an ISO string, and NaN becomes None
        context.env.publish_event("sensor-spindle", reading)


app.add_process(readings)

env = DynamicRealtimeEnvironment(factor=0.0)
env.setup_egress([ConsoleEgress()])
env.publish_telemetry("warehouse.power_kw", 412.5)  # path_id exactly as given
# key, task, instance and value as given; task and instance are optional
env.publish_event("orders-17", {"status": "shipped"}, task="ship", instance=16)
# A ground-truth label, which only a when: labels sink receives
env.publish_label({"fault": "slow_packing"}, path="Shop.service.packing.scale")

if __name__ == "__main__":
    try:
        env.run(until=1)
    finally:
        env.teardown()
    app.run(until=60)
```
