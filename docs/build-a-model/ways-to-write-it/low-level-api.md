# Low-level API

With the low-level API you write every step yourself, as in SimPy. Choose it when the builder cannot do what you need, or when you have a SimPy program: it runs here [with one line changed](../../reference/simpy/coming-from-simpy.md#start-with-one-line). For a new model, take YAML or the builder first, also when you know SimPy. Live parameters, records and statistics each need a few lines of your own code.

If only one part of your model needs this, keep the builder or YAML and add [a process](../custom-logic-in-code/processes.md#what-a-process-can-do).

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
        stores={"finished": CapacityConfig(current_cap=1000, max_cap=1000)},
        variables={"boxes_per_order": 1.0},
    )
)
```

Each value now has a path, such as `Shop.arrival.orders.rate`, and can change during the run. Do this first, because everything below reads from it. [Change Values Live](../../run-live/change-values-live.md) shows the paths.

### Attach the Connectors

```python title="docs/snippets/pages/low_level.py:connectors"
env.setup_egress([ConsoleEgress()])  # starts the egress thread
# env.setup_ingress([KafkaIngress(...)]) would start the ingress thread
env.setup_stats("Shop", "basic", interval=60)  # readings and counts every minute
```

**Without `setup_egress`, your records go nowhere**, and no error tells you. [Choose a Sink (Egress)](../../generate-and-send-data/write-records-out/choose-a-sink.md) lists the sinks.

### Create Resources, Containers and Stores

```python title="docs/snippets/pages/low_level.py:resources"
packers = DynamicResource(env, "Shop", "packers")  # reads Shop.resources.packers.*
boxes = DynamicContainer(env, "Shop", "boxes")  # starts at its level, 100
finished = DynamicStore(env, "Shop", "finished")
sampler = Sampler(seed=42)  # a random stream per distribution, from one seed
```

Give the `Sampler` a seed. Without one, every draw returns the average, so nothing in the shop is random. See [Repeat a Run](../when-things-happen/arrivals-and-services.md#repeat-a-run).

---

## Write the Processes

### Task Process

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

### Arrival Process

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

For a random field of a record, such as a price, draw from `sampler.generator("price")`, as [Choices, Numbers and Nulls](../../generate-and-send-data/fields-and-values/choices-numbers-and-nulls.md#choose-and-draw) shows.

### Custom Statistics

```python title="docs/snippets/pages/low_level.py:telemetry"
def telemetry(env):
    """A reading of your own, beside the built-in statistics."""
    while True:
        env.publish_telemetry("Shop.boxes_per_packer", boxes.level / packers.capacity)
        yield env.timeout(10.0)
```

### Change Parameters from a Process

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

To pause the run and read its state, call `env.run(until=...)` several times, as [Drive a Run from Python](../time-and-run-control/drive-a-run-from-python.md#run-in-segments) shows.

---

## Use It with the Commands

`env.run()` starts one run from your script. To use the [`desflow` commands](../../cli/index.md) and the [server](../../server/index.md), give the function that builds the model to a `SimulationContext`. It takes the environment and the sampler, and returns the processes that start the arrivals:

```python title="docs/snippets/cli/shop_low_level.py:model"
def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]
```

```python title="docs/snippets/cli/shop_low_level.py:context"
def shop() -> SimulationContext:
    """A new shop, for the commands and for functions such as replicate."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    return app.add_low_level(model)


# The desflow commands read this context
app = shop()
```

`desflow run shop_low_level.py` now works, and so do `check`, `test`, `warmup`, `experiment` and `serve`. The context sets the seed and the speed, `add_egress` and `add_ingress` connect it, and `app.run()` starts it from Python. The whole file is in [Full Files](#full-files).

A file can also hold a [`LowLevelModel`](../../reference/api/studies.md#desflow.LowLevelModel), as `shop = LowLevelModel(model, sim_id="Shop")`, in place of the context. It is shorter, and has no sinks of its own, so the function `model` sets them up with `env.setup_egress`. They receive the records of `desflow run` and of the server. `--sample`, `--stdout`, `check`, replications and experiments leave them out. With `split` it [runs on several cores](../../generate-and-send-data/size-and-speed/runs-that-share-data.md).

**One command does not work: `desflow explain`.** It calculates from what a model declares: which task an arrival starts, which resource the task uses, and what comes next. A YAML or a Builder model writes these down. In a low-level model they are lines of your own code, which take effect only when the model runs. Measure how busy a resource is with [`desflow run --replications`](../../cli/run.md#repeat-a-run).

---

## Order at One Instant

You need this only when the order of two events at the same time matters. The one that was planned first goes first:

```python title="docs/snippets/full/run-length/same_time.py:same-time"
env = DynamicRealtimeEnvironment(factor=0)
packed = []


def pack(name, seconds):
    yield env.timeout(seconds)
    packed.append(name)


env.process(pack("first", 5))
env.process(pack("second", 5))  # due at the same time: runs after "first"
env.process(pack("at the end", 10))
env.run(until=10)
print(packed)  # ['first', 'second']: nothing due at 10 runs
```

**A failure or an urgent order at the moment a service ends** also follows this rule. If it was planned before the service began, it goes first: the order publishes `interrupted` or `preempted`, has 0 seconds left, and is finished at the same moment.

The end of the run goes before all others at that time. A `fire` with a `priority` can go before its neighbours too. This is SimPy's rule. [Scenarios](../when-things-happen/scenarios-and-incidents.md#write-a-scenario) says when a scenario step comes.

---

## Errors

`desflow check` builds the parameters and the resources, but it does not run your processes. So a mistake in a process shows only when its line is reached. [Python Rules](../../reference/python-rules.md#low-level-checks) lists the cases, and the calls for things that YAML does with a key.

---

## Full Files

??? example "Set Up the Shop"

    ```python title="docs/snippets/pages/low_level.py"
    """A complete low-level simulation, as the Low-level API page explains it step by step.

    One packing team with a stock of boxes and a store of packed orders. Run it with
    `python low_level.py`: it runs unpaced for 10 simulation minutes and prints every record
    to the terminal.
    """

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

    env = DynamicRealtimeEnvironment(factor=0.0)  # unpaced; 1.0 follows the wall clock

    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            # An order every 2 s on average (rate 0.5)
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="normal", mean=1.5, std=0.3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
            containers={"boxes": ContainerConfig(current_cap=100, max_cap=100, level=100)},
            stores={"finished": CapacityConfig(current_cap=1000, max_cap=1000)},
            variables={"boxes_per_order": 1.0},
        )
    )

    env.setup_egress([ConsoleEgress()])  # starts the egress thread
    # env.setup_ingress([KafkaIngress(...)]) would start the ingress thread
    env.setup_stats("Shop", "basic", interval=60)  # readings and counts every minute

    packers = DynamicResource(env, "Shop", "packers")  # reads Shop.resources.packers.*
    boxes = DynamicContainer(env, "Shop", "boxes")  # starts at its level, 100
    finished = DynamicStore(env, "Shop", "finished")
    sampler = Sampler(seed=42)  # a random stream per distribution, from one seed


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


    def arrivals(env):
        gap = env.registry.get_config("Shop.arrival.orders")  # the live config object
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(gap))  # each draw reads the current rate
            env.process(order(env, f"orders-{task_id + 1}", task_id))  # the entity key
            task_id += 1


    def telemetry(env):
        """A reading of your own, beside the built-in statistics."""
        while True:
            env.publish_telemetry("Shop.boxes_per_packer", boxes.level / packers.capacity)
            yield env.timeout(10.0)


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


    env.process(arrivals(env))
    env.process(telemetry(env))
    env.process(refill_and_rush(env))

    if __name__ == "__main__":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )
        try:
            env.run(until=time_to_seconds("10 min"))  # until is in simulation seconds
        finally:
            env.teardown()  # flushes the buffers and stops the threads
        assert (
            packers.capacity == 2
            and env.registry.get("Shop.arrival.orders.rate").value == 1.0
        )
        # Nothing stops the packing: a full store would, because nobody empties it
        assert len(finished.items) > 300
    ```

??? example "Use It with the Commands"

    ```python title="docs/snippets/cli/shop_low_level.py"
    """The shop of the Command Line pages, low-level API: two packers, 4 seconds an order."""

    import itertools

    from desflow import (
        CapacityConfig,
        ConsoleEgress,
        DistributionConfig,
        DynamicResource,
        SimParameter,
        SimulationContext,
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
        env.stats.flow_started("orders")
        env.stats.task_queued("pack", task_id)
        with packers.request() as request:
            yield request
            publish({**step, "status": "started"})
            env.stats.task_started("pack", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
            publish({"event_type": "order_packed"})
            env.stats.task_finished("pack", task_id)
        env.stats.flow_finished("orders")


    def orders(env, sampler, packers):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(pack(env, sampler, packers, task_id))


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        packers = DynamicResource(env, "Shop", "packers")
        return [env.process(orders(env, sampler, packers))]


    def shop() -> SimulationContext:
        """A new shop, for the commands and for functions such as replicate."""
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        return app.add_low_level(model)


    # The desflow commands read this context
    app = shop()

    if __name__ == "__main__":
        app.add_egress(ConsoleEgress(format="json"))
        app.run(until="10 min")
    ```

??? example "Order at One Instant"

    ```python title="docs/snippets/full/run-length/same_time.py"
    """The order of events that are due at the same time.

    Run it with: python same_time.py
    """

    from desflow import DynamicRealtimeEnvironment

    env = DynamicRealtimeEnvironment(factor=0)
    packed = []


    def pack(name, seconds):
        yield env.timeout(seconds)
        packed.append(name)


    env.process(pack("first", 5))
    env.process(pack("second", 5))  # due at the same time: runs after "first"
    env.process(pack("at the end", 10))
    env.run(until=10)
    print(packed)  # ['first', 'second']: nothing due at 10 runs
    env.teardown()
    ```
