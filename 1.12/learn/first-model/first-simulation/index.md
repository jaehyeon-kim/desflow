# First Simulation

A shop packs customer orders. It has one packer, an order arrives every 2 seconds on average, and packing takes 1.5 seconds. This page builds the shop, runs it, and reads from its records how long an order waits.

The registry in the picture holds the numbers of the shop, such as the packing time.

If the words entity, resource and queue are new to you, read [What Is Discrete-Event Simulation?](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md) first. To follow along, [install desflow](https://jaehyeon.me/desflow/latest/get-started/installation/#install-the-package).

Each step shows the code in three tabs: a **YAML** file, the **Builder** in Python and the **Low-level** API. Pick one, and every page of the site follows your choice. All three give the same records, so nothing is lost by staying with YAML, which needs no Python. [YAML or Python](https://jaehyeon.me/desflow/latest/get-started/yaml-or-python/index.md) compares them.

______________________________________________________________________

## Describe the Shop

A model starts with what the shop has: a packer, a packing time and a stream of orders.

**YAML:**

```yaml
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
```

**Builder:**

```python
app = (
    # 1 simulated second = 1 real second; a seed gives the same arrivals every run
    SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
    .add_resource("packers", current_cap=1, max_cap=1)
    # Every order takes exactly 1.5 seconds to pack
    .add_service("packing", dist="constant", value=1.5)
    # One order every 2 seconds on average; each arrival spawns pack_order
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
)
```

**Low-level:**

```python
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={"packing": DistributionConfig(dist="constant", value=1.5)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)
SEED = 42  # the same arrival times on every run
```

- **`sim_id`** is the name of the model. Names in the records begin with it, such as `Shop.service.packing`.
- **`packers`** is the resource. `current_cap: 1` means that one packer works now, and `max_cap` is the most there can ever be.
- **`packing`** is the service, the time the work takes. It is `constant`, so every order takes exactly 1.5 seconds.
- **`orders`** is the arrival. Each order starts the task `pack_order`, which you write in the next step. `rate: 0.5` means half an order a second on average, which is one every 2 seconds. You can also write `mean: 2 s`, which says the same. `exponential` makes the gaps uneven, as they are when customers do not know of each other: some orders come close together and others far apart.
- **`factor`** is the speed. With `1.0` the shop runs in real time, which is nice to watch. With `0` it runs as fast as your computer can, so a whole day takes seconds.
- **`random_seed`** makes the run draw the same gaps every time, so your records match the ones below. [Randomness and Seeds](https://jaehyeon.me/desflow/latest/learn/first-model/randomness-and-seeds/index.md) shows what another seed does.

______________________________________________________________________

## Write the Task

An order waits for a packer, holds the packer while it is packed, and lets the packer go. In desflow this work is a **task**. The task publishes three records on the way: `queued` when the order joins the queue, `started` when the packer takes it, and a last one when it is packed.

**YAML:**

```yaml
tasks:
  pack_order:
    service: packing
    resource: packers
    # The value of the finished event
    payload: {event_type: order_packed}
```

`spawn: pack_order` on the arrival, in the step above, starts the task for every order. `payload` is what the last record says. Every task needs one, and you choose what is in it.

**Builder:**

```python
@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id: int):
    # Requests a packer, waits the packing time, releases the packer.
    # The returned dictionary is the value of the finished event.
    return {"event_type": "order_packed"}
```

`@app.task` publishes the three events and handles the packer for you. `spawn="pack_order"` on the arrival, in the step above, starts the task for every order.

**Low-level:**

```python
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
```

These are SimPy constructs. `pack_order` is a **process**: a generator function that the environment runs, pausing at each `yield` until the event it yielded happens. `env.timeout(...)` is an event that happens after a delay. `packers.request()` is an event that happens when a packer is free, and leaving the `with` block releases the packer. `env.process(...)` starts a process. [SimPy Compatibility](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/index.md) describes what desflow adds to them.

______________________________________________________________________

## Print the Records

A **sink** is where the records go. This one prints them. [Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/index.md) lists the others, such as Kafka and files.

**YAML:**

```yaml
egress:
  - {type: Console}
```

**Builder:**

```python
app.add_egress(ConsoleEgress())
```

**Low-level:**

```python
SINKS = [ConsoleEgress()]  # passed to env.setup_egress in run below
```

______________________________________________________________________

## Run the Model

The last part says how long to run, here the first 20 seconds:

**YAML:**

```yaml
run: {until: 20}
```

**Builder:**

```python
if __name__ == "__main__":
    app.run(until=20)
```

**Low-level:**

```python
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

1. Copy the file of your tab from [Full Files](#full-files) into a text editor, such as VS Code or Notepad, not Word. In YAML the spaces at the start of a line matter, so keep them as they are. In Notepad, choose **All files** when you save, or it adds `.txt` to the name.
1. Save it as plain text, under the name in the command below.
1. Open a terminal and go to the folder of the file: `cd ~/Documents/shop`. In WSL2 that folder is `/mnt/c/Users/<your name>/Documents/shop`.
1. Run it:

**YAML:**

```bash
desflow run first_shop.yaml
```

**Builder:**

```bash
# With uv
uv run --no-project --with desflow first_shop.py

# With pip
python first_shop.py
```

**Low-level:**

```bash
# With uv
uv run --no-project --with desflow first_shop_low_level.py

# With pip
python first_shop_low_level.py
```

The run takes 20 real seconds, because `factor: 1.0` makes one simulated second last one real second. Lines that start with `[EVT]` are the events. Lines that start with `[TEL]` are measurements, and lines with `[INFO]` say what desflow itself does. You can ignore both for now. These are the events of the first 6 seconds:

```text
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 0.6283113312939436, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 2.1283113312939435, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 4.934338901219139, 'timestamp': '...', 'key': 'orders-2', 'task': 'pack_order', 'instance': 1, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 4.934338901219139, 'timestamp': '...', 'key': 'orders-2', 'task': 'pack_order', 'instance': 1, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 5.0244486188135875, 'timestamp': '...', 'key': 'orders-3', 'task': 'pack_order', 'instance': 2, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
```

Three fields are enough to read them:

- **`sim_ts`** is the time in the simulation, in seconds. It jumps, from 0.628 to 2.128 and then to 4.934, because nothing happens in between.
- **`key`** names the order, so you can follow `orders-1` from line to line.
- **`status`** says what happened. The last record of an order has no `status`. It carries the `payload` that you wrote.

[Record Format](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/record-format/index.md) describes the other fields.

You do not have to wait 20 seconds each time. Run at full speed and look at the first five events only:

**YAML:**

```bash
desflow run first_shop.yaml --sample 5
```

Add `--watch` and it runs again each time you save the file. This needs one more package, `pip install "desflow[watch]"`.

**Builder:**

```bash
desflow run first_shop.py --sample 5
```

**Low-level:**

A script has no `--sample`. Give `run` a speed and an earlier end instead. `factor=0` is full speed, and the fifth event comes at 4.93 seconds:

```bash
python -c "from first_shop_low_level import run; run(until=5, factor=0)"
```

Each event has the word `[EVT]` in front, as in the run above.

```text
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"event","sim_ts":2.1283113312939435,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"event_type":"order_packed"}}
{"stream_type":"event","sim_ts":4.934338901219139,"timestamp":"...","key":"orders-2","task":"pack_order","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":4.934338901219139,"timestamp":"...","key":"orders-2","task":"pack_order","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
```

______________________________________________________________________

## Read the Mean Wait

An order's wait is its `started` time minus its `queued` time. The picture draws the records on a line of time, with waiting in yellow and packing in blue:

- `orders-1` and `orders-2` find the packer free, so they do not wait.
- `orders-3` arrives at 5.024, just after `orders-2`. It starts at 6.434, when `orders-2` is packed. **It waits 1.410 seconds.**
- `orders-4` arrives while `orders-3` is still waiting. Two orders are ahead of it, so it waits longer, 1.684 seconds.

Nobody wrote these waits into the model. They come from two orders that happened to arrive close together. So one packer is fast enough on average, and some orders still wait. Four orders are too few to say how long the wait is in general. The next pages measure it over many.

The complete file also has a `tests` entry with the answer that it expects. [Automate the Checks](https://jaehyeon.me/desflow/latest/learn/studies/checking-a-model/#automate-the-checks) explains such tests.

______________________________________________________________________

## Key Takeaways

- A model has entities that arrive, resources they wait for, and services that take time. A task says what one entity does.
- You put in arrivals and packing times. The waits come out of the run.
- An order's wait is its `started` time minus its `queued` time.

______________________________________________________________________

## Full Files

Full files

The complete first shop, which the documentation tests run:

**YAML:**

```yaml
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

**Builder:**

```python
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

**Low-level:**

```python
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
