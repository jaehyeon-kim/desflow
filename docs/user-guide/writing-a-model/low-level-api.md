# Low-level API

With the low-level API you write every step yourself, as in SimPy. Choose it when the builder cannot do what you need, or when you have a SimPy program: it runs here [with one line changed](../../simpy/coming-from-simpy.md#start-with-one-line). For a new model, take YAML or the builder first, also when you know SimPy. Live parameters, records and statistics are there for you to add, each with a few lines.

If only one part of your model needs this, keep the builder or YAML and add [a process](../tasks-and-processes/processes.md#what-a-process-can-do).

---

## Six Steps

![The six calls of a low-level run, in order: create the environment, register the parameters, attach the connectors, create the resources, start the processes, run and tear down](../../assets/diagrams/low-level-steps.png)

---

## Set Up the Shop

### Create the Environment

```python title="docs/snippets/pages/low_level.py:imports"
import logging

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    DynamicRealtimeEnvironment,
    DynamicResource,
    DynamicStore,
    Sampler,
    SimParameter,
    time_to_seconds,
)
```

```python title="docs/snippets/pages/low_level.py:environment"
env = DynamicRealtimeEnvironment(factor=0.0)  # unpaced; 1.0 follows the wall clock
```

### Register the Parameters

```python title="docs/snippets/pages/low_level.py:parameters"
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        # An order every 2 s on average (rate 0.5)
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
        service={"packing": DistributionConfig(dist="normal", mean=1.5, std=0.3)},
        resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
        containers={"boxes": ContainerConfig(current_cap=100, max_cap=100, level=100)},
        stores={"finished": CapacityConfig(current_cap=50, max_cap=50)},
        variables={"boxes_per_order": 1.0},
    )
)
```

Each value now has a path, such as `Shop.arrival.orders.rate`, and can change during the run. Do this first, because everything below reads from it. [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows the paths.

### Attach the Connectors

```python title="docs/snippets/pages/low_level.py:connectors"
env.setup_egress([ConsoleEgress()])  # starts the egress thread
# env.setup_ingress([KafkaIngress(...)]) would start the ingress thread
env.setup_stats("Shop", "basic", interval=60)  # readings and counts every minute
```

**Without `setup_egress`, your records go nowhere**, and no error tells you. [Choose a Sink (Egress)](../live-runs-and-connectors/egress.md) lists the sinks.

### Create Resources, Containers and Stores

```python title="docs/snippets/pages/low_level.py:resources"
packers = DynamicResource(env, "Shop", "packers")  # reads Shop.resources.packers.*
boxes = DynamicContainer(env, "Shop", "boxes")  # starts at its level, 100
finished = DynamicStore(env, "Shop", "finished")
sampler = Sampler(seed=42)  # a random stream per distribution, from one seed
```

Give the `Sampler` a seed. Without one, every draw returns the average, so nothing in the shop is random. See [Repeat a Run](../model-parts/arrivals-and-services.md#repeat-a-run).

---

## Write the Processes

### Pack One Order

A process is a function that `yield`s when it waits. This one does by hand what a task of the builder does for you:

```python title="docs/snippets/pages/low_level.py:order"
def order(env, key, task_id):
    """One order: queue for a packer, take a box, pack, then store the result."""
    path_id = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish(
        {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
    )
    env.stats.task_queued("pack_order", task_id)  # what @app.task reports for you
    with packers.request() as request:
        yield request
        count = env.registry.get("Shop.variables.boxes_per_order").value
        yield boxes.get(count)  # waits if the stock is too low
        publish(
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            }
        )
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        yield finished.put({"order": key})
        publish({"event_type": "order_packed"})
    env.stats.task_finished("pack_order", task_id)
    env.stats.flow_finished("orders")
```

The service time is read after the order has its packer. So a change of the packing time counts for all orders that still wait.

### Let Orders Arrive

```python title="docs/snippets/pages/low_level.py:arrivals"
def arrivals(env):
    gap = env.registry.get_config("Shop.arrival.orders")  # the live config object
    task_id = 0
    while True:
        yield env.timeout(sampler.sample(gap))  # each draw reads the current rate
        env.process(order(env, f"orders-{task_id + 1}", task_id))  # the entity key
        task_id += 1
```

`gap` is the live object, not a copy. When the rate changes, the next draw uses the new one.

For a random field of a record, such as a price, draw from `sampler.generator("price")`, as [Choices, Numbers and Nulls](../../how-to/generate-data/choices-and-numbers.md#choose-and-draw) shows.

### Measure Something Yourself

```python title="docs/snippets/pages/low_level.py:telemetry"
def telemetry(env):
    """A reading of your own, beside the built-in statistics."""
    while True:
        env.publish_telemetry("Shop.boxes_per_packer", boxes.level / packers.capacity)
        yield env.timeout(10.0)
```

### Change the Shop from Inside

```python title="docs/snippets/pages/low_level.py:control"
def refill_and_rush(env):
    """Refills boxes every minute, and doubles arrivals after five minutes."""
    while True:
        yield env.timeout(60.0)
        missing = boxes.capacity - boxes.level
        if missing > 0:  # SimPy refuses a put of 0
            yield boxes.put(missing)
        if env.now >= 300 and env.registry.get("Shop.arrival.orders.rate").value < 1.0:
            env.registry.update("Shop.arrival.orders.rate", 1.0)
            env.registry.update("Shop.resources.packers.current_cap", 2)
```

---

## Start and Run

```python title="docs/snippets/pages/low_level.py:start"
env.process(arrivals(env))
env.process(telemetry(env))
env.process(refill_and_rush(env))
```

```python title="docs/snippets/pages/low_level.py:run"
logging.basicConfig(
    level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
)
try:
    env.run(until=time_to_seconds("10 min"))  # until is in simulation seconds
finally:
    env.teardown()  # flushes the buffers and stops the threads
```

**Always call `teardown` in `finally`.** It writes the last records, also after an error or Ctrl+C. `until` is in seconds, and `time_to_seconds` reads a text such as `"10 min"`.

To stop in between and look, call `env.run(until=...)` several times, as [Drive a Run from Python](../time-and-pacing/drive-a-run.md#run-in-segments) shows.

---

## When Something Goes Wrong

Nobody checks the model for you before the run, so a mistake shows only when its line is reached. [Rules of the Python APIs](../../reference/python-rules.md#low-level-checks) lists the cases, and the calls for things that YAML does with a key.

The complete file is [`docs/snippets/pages/low_level.py`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/pages/low_level.py).
