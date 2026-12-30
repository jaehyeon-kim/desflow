# Builder API

The builder describes a model in Python: a method call for each resource, store and arrival, and a function for each task. This page builds one shop from top to bottom. Orders arrive, a packer takes a box and packs, a label is printed, and a courier collects the parcel.

______________________________________________________________________

## Structure of a Builder Program

The calls only describe the model. `run()` then builds everything and starts the clock:

So a call that needs the running shop, such as `context.spawn` or `context.env`, belongs inside a task or a process. Anywhere else it raises `RuntimeError`.

______________________________________________________________________

## Write the Model

### Create the Context

These imports cover the whole page:

```python
import logging
from collections.abc import Generator
from datetime import datetime
from typing import Any

from desflow import ConsoleEgress, SimulationContext, Transfer, Upstream
```

```python
app = SimulationContext(
    sim_id="Shop",
    factor=0.0,  # 0.0 unpaced, 1.0 real time
    random_seed=42,  # the same draws on every run
    logical_start_time=datetime(2026, 10, 1, 9, 0),  # what simulation time 0 is
)
```

`factor` is the speed, and `random_seed` makes the run repeatable. [Time and Run Control](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/index.md) explains the clock.

### Declare Resources, Stores and Containers

```python
app.add_resource("packers", current_cap=2, max_cap=5)  # 2 packers now, room for 5
app.add_container("boxes", current_cap=200, max_cap=200, level=100)  # an amount
app.add_store("parcels", current_cap=20, max_cap=50)  # items, waiting for a courier
app.add_variable("conveyor_speed", 1.5)  # any other live value
```

A packer is held while working and then given back. Boxes are an amount that is used up. Parcels are separate items in a store. See [Resources and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/index.md) and [Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/index.md).

### Add Distributions

A service declares a duration once, under a name:

```python
app.add_service("packing", dist="triangular", low=1, mode=2, high=4)
app.add_service("labelling", dist="constant", value=0.5)
```

[Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/index.md) shows the distributions to choose from. An invalid value, such as a negative mean time, raises an error at this call.

### Write the Tasks

```python
@app.task(
    service_id="packing",
    resource_id="packers",
    get=Transfer(container="boxes", amount=1),  # one box, once it has a packer
    next="print_label",  # the task that follows
)
def pack_order(task_id: int) -> dict[str, Any]:
    # The value of the finished event: exactly this dictionary
    return {"event_type": "order_packed"}


@app.task(service_id="labelling", put=Transfer(store="parcels"))  # a timed step
def print_label(task_id: int, upstream: Upstream) -> dict[str, Any]:
    # upstream is what pack_order handed on; the payload becomes the parcel
    return {"event_type": "label_printed", "packed_by": upstream.task_id}


@app.task(get=Transfer(store="parcels"))
def collect(task_id: int, item: dict[str, Any]) -> dict[str, Any]:
    return {"event_type": "parcel_collected", "label": item["event_type"]}
```

You write only what is special about the task. Queueing for the packer, taking the box, waiting for the service time and publishing the records are done for you. The dictionary that you return is the record of the finished task. For a field that changes from order to order, such as a price, return a `Template`, imported from `desflow.values`, with the `gen` mappings of YAML, as [Choices, Numbers and Nulls](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/choices-numbers-and-nulls/#choose-and-draw) shows.

A setting with several parts is a class, such as `Transfer` here. [Setting Classes](https://jaehyeon.me/desflow/latest/reference/api/settings/index.md) lists them, and each has the names of the YAML keys. Your editor completes the names, and a wrong one raises an error at that line.

Ask for `upstream`, `entity` or `item` as an argument, and you get the result of the task before, the order itself, or what was taken from the store. [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/index.md) shows how to branch.

The type hints are optional. The package has its own, so `mypy --strict` and your editor check your calls. The type of `entity` is `Entity`, also from `desflow`. A task is `Any` to mypy after `@app.task`, so mypy does not check a call of the task itself.

### Start Them from Arrivals

```python
# An order every 2 s on average, keyed orders-1, ..., each starting pack_order
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.add_arrival("couriers", dist="constant", value=10, spawn="collect")  # every 10 s
```

The orders are called `orders-1`, `orders-2` and so on. To choose the task for each order yourself, write [a loop](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/#arrivals-start-tasks) with `@app.arrival_loop`.

______________________________________________________________________

## Add Scenarios and Connectors

### Measure the Run

```python
app.with_stats("typical", interval=30)  # readings, counts, waits, every 30 s
```

[Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md) lists the statistics.

### Add a Process

A process is anything that goes on beside the tasks. Here the conveyor gets a little faster every 10 seconds:

```python
def speed_drift(context: SimulationContext, step: float) -> Generator[Any, Any, None]:
    """Raises the conveyor speed a little every 10 simulation seconds."""
    path = "Shop.variables.conveyor_speed"
    while True:
        yield context.env.timeout(10.0)
        speed = context.env.registry.get(path).value
        context.env.registry.update(path, speed + step)


app.add_process(speed_drift, step=0.1)
```

### Change a Value at a Set Time

```python
# A third packer from 1 minute
app.add_step(at="1 min", path="Shop.resources.packers.current_cap", value=3)
```

[Scenarios and Incidents](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/scenarios-and-incidents/index.md) shows more steps, such as one that repeats every day.

### Attach a Sink

```python
app.add_egress(ConsoleEgress(), batch_size=100, flush_interval=1.0)
app.with_batching(batch_size=1_000, flush_interval=5.0)  # defaults for other sinks
```

[Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/index.md) lists the places that records can go to. `add_ingress` brings changes in from outside during a live run, as [Receive Messages (Ingress)](https://jaehyeon.me/desflow/latest/run-live/receive-messages/index.md) shows.

______________________________________________________________________

## Run the Model

```python
if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
    )
    app.run(until="2 min")
```

The console writes to Python's log, so the script switches the log on first. The first records:

```text
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 2.730810375595254, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 2.730810375595254, 'timestamp': '...', 'key': 'orders-1', 'task': 'print_label', 'instance': 0, 'value': {'path_id': 'Shop.service.labelling', 'sim_id': 'Shop', 'service': 'labelling', 'status': 'started'}}
[EVT] {'sim_ts': 3.230810375595254, 'timestamp': '...', 'key': 'orders-1', 'task': 'print_label', 'instance': 0, 'value': {'event_type': 'label_printed', 'packed_by': 0}}
[EVT] {'sim_ts': 4.934338901219139, 'timestamp': '...', 'key': 'orders-2', 'task': 'pack_order', 'instance': 1, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 4.934338901219139, 'timestamp': '...', 'key': 'orders-2', 'task': 'pack_order', 'instance': 1, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 5.0244486188135875, 'timestamp': '...', 'key': 'orders-3', 'task': 'pack_order', 'instance': 2, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
```

This lists the values that can change during the run, before it starts:

```python
paths = app.compile_parameters()  # the SimParameter that run() registers
```

______________________________________________________________________

## From YAML to Python

Nearly every key of a blueprint has an argument with the same name. [Python Rules](https://jaehyeon.me/desflow/latest/reference/python-rules/index.md) lists them with examples, and says what the builder refuses. These have no argument:

| In YAML                                     | In Python                                    |
| ------------------------------------------- | -------------------------------------------- |
| `count`, `keys` and `stagger` of an arrival | call `add_arrival` in a loop                 |
| `run.before`                                | call your function before `app.run()`        |
| `simulation.log_level`                      | `logging.getLogger("desflow").setLevel(...)` |

The whole file is in [Full Files](#full-files).

______________________________________________________________________

## Full Files

Full files

```python
"""The Builder API page: a whole simulation in one Python file, step by step.

Run it with `python builder.py`: it runs unpaced for 2 simulation minutes and prints
every record to the terminal.
"""

import logging
from collections.abc import Generator
from datetime import datetime
from typing import Any

from desflow import ConsoleEgress, SimulationContext, Transfer, Upstream


app = SimulationContext(
    sim_id="Shop",
    factor=0.0,  # 0.0 unpaced, 1.0 real time
    random_seed=42,  # the same draws on every run
    logical_start_time=datetime(2026, 10, 1, 9, 0),  # what simulation time 0 is
)

app.add_resource("packers", current_cap=2, max_cap=5)  # 2 packers now, room for 5
app.add_container("boxes", current_cap=200, max_cap=200, level=100)  # an amount
app.add_store("parcels", current_cap=20, max_cap=50)  # items, waiting for a courier
app.add_variable("conveyor_speed", 1.5)  # any other live value

app.add_service("packing", dist="triangular", low=1, mode=2, high=4)
app.add_service("labelling", dist="constant", value=0.5)


@app.task(
    service_id="packing",
    resource_id="packers",
    get=Transfer(container="boxes", amount=1),  # one box, once it has a packer
    next="print_label",  # the task that follows
)
def pack_order(task_id: int) -> dict[str, Any]:
    # The value of the finished event: exactly this dictionary
    return {"event_type": "order_packed"}


@app.task(service_id="labelling", put=Transfer(store="parcels"))  # a timed step
def print_label(task_id: int, upstream: Upstream) -> dict[str, Any]:
    # upstream is what pack_order handed on; the payload becomes the parcel
    return {"event_type": "label_printed", "packed_by": upstream.task_id}


@app.task(get=Transfer(store="parcels"))
def collect(task_id: int, item: dict[str, Any]) -> dict[str, Any]:
    return {"event_type": "parcel_collected", "label": item["event_type"]}


# An order every 2 s on average, keyed orders-1, ..., each starting pack_order
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.add_arrival("couriers", dist="constant", value=10, spawn="collect")  # every 10 s

app.with_stats("typical", interval=30)  # readings, counts, waits, every 30 s


def speed_drift(context: SimulationContext, step: float) -> Generator[Any, Any, None]:
    """Raises the conveyor speed a little every 10 simulation seconds."""
    path = "Shop.variables.conveyor_speed"
    while True:
        yield context.env.timeout(10.0)
        speed = context.env.registry.get(path).value
        context.env.registry.update(path, speed + step)


app.add_process(speed_drift, step=0.1)

# A third packer from 1 minute
app.add_step(at="1 min", path="Shop.resources.packers.current_cap", value=3)

app.add_egress(ConsoleEgress(), batch_size=100, flush_interval=1.0)
app.with_batching(batch_size=1_000, flush_interval=5.0)  # defaults for other sinks

paths = app.compile_parameters()  # the SimParameter that run() registers

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
    )
    app.run(until="2 min")
```
