# Coming from SimPy

A desflow model runs on SimPy, so knowledge of SimPy applies to it. This page lists what desflow changes and the form each SimPy construct takes. It then takes a plain SimPy model, in the structure most tutorials teach, and shows where each part goes.

[SimPy Examples](https://jaehyeon.me/desflow/latest/examples/simpy-examples/index.md) rewrites the seven examples that ship with SimPy, and an assistant with the [Agent Skill](https://jaehyeon.me/desflow/latest/ai/agent-skill/index.md) can [port a SimPy program](https://jaehyeon.me/desflow/latest/ai/what-to-ask/#a-port-of-a-simpy-program) for you.

______________________________________________________________________

## Start with One Line

Your program runs on desflow with one line changed, after `from desflow import DynamicRealtimeEnvironment`. This is the constructor of the [shop below](#model-class):

```python
def __init__(self, run_number):
    self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
    self.random = random.Random(run_number)
    self.packers = simpy.Resource(self.env, capacity=G.packers)
    self.waits = []
```

It gives exactly the same numbers as before, because the processes, the resources and the random draws are still yours. This one line gives the program desflow's clock and nothing else: the program writes no records, keeps no statistics, and no value can be changed from outside. The [low-level API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md) adds them one at a time.

**To get all of them,** write the shop as a desflow model. Start with [YAML](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/index.md), and take the [builder](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/builder-api/index.md) when much of your model is Python logic. [When to Use Which Form](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/when-to-use-which-form/index.md) shows where the limit is.

**Check your unit of time.** SimPy has none, and desflow counts in seconds. The numbers of a program in minutes stay right, but dates, pacing and durations such as `"5 min"` would read each minute as a second. Multiply its times by 60 first.

______________________________________________________________________

## Each Construct in desflow

Each row has a construct and its form in the three ways of writing a model:

| SimPy construct                             | YAML                                                                          | Builder                                                          | Low-level                                         | Checks                                                                                                           |
| ------------------------------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------- | ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `Environment`: `run`, `step`, `peek`, `now` | `run.until`                                                                   | `app.run(until=)`, `app.step()`, `app.peek()`                    | `env.run(until=)`                                 | [Environment](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#environment)               |
| `timeout`                                   | a task with `service` and no `resource`                                       | `@app.task(service_id=...)`                                      | `yield env.timeout(delay)`                        | [Events and Timeout](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#events-and-timeout) |
| Events and callbacks                        | `signals:`, `on:`, `listen:`                                                  | `add_signal`, `on=`, `listen=`                                   | `Signal`, `event.callbacks.append(fn)`            | [Events and Timeout](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#events-and-timeout) |
| Processes and waiting for one               | `wait: {task: ...}`                                                           | `wait=Wait(task=...)`, `context.call(...)`                       | `yield env.process(child())`                      | [Processes](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#processes)                   |
| Interrupts                                  | `interrupt:`, `on_interrupt`                                                  | `context.interrupt(...)`, `on_interrupt=`                        | `process.interrupt(cause)`                        | [Interrupts](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#interrupts)                 |
| `AnyOf`, `AllOf`                            | `wait: {any: ...}`, `wait: {all: ...}`                                        | `wait=Wait(any=...)`, `wait=Wait(all=...)`                       | `yield a \| b`, `yield a & b`                     | [Conditions](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#conditions)                 |
| `Resource`, `PriorityResource`              | `resource: packers`, `queue: priority` or `queue: lifo`                       | `@app.task(resource_id=...)`, `add_resource(queue=...)`          | `with packers.request() as req: yield req`        | [Resources](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#resources)                   |
| `PreemptiveResource`                        | `preempt: true, queue: priority`                                              | `add_resource(queue="priority", preempt=True)`                   | `DynamicResource(queue="priority", preempt=True)` | [Resources](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#resources)                   |
| `Container`                                 | `put` and `get` with `container` and `amount`                                 | `put=Transfer(container=...)`, `get=Transfer(container=...)`     | `yield stock.put(2)`, `yield stock.get(1)`        | [Containers](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#containers)                 |
| `Store`, `FilterStore`, `PriorityStore`     | `put` and `get` with `store`, `filter`, `priority: true`                      | `put=Transfer(store=...)`, `get=Transfer(store=..., filter=...)` | `parcels.get(filter=...)`                         | [Stores](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#stores)                         |
| A worker that loops on a store              | an arrival with `initial: 1`, and a task with `get` whose `next` names itself | the same, or `add_process`                                       | `while True: item = yield parcels.get()`          | [Stores](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#stores)                         |
| `RealtimeEnvironment`                       | `simulation.factor`, `simulation.strict`                                      | `SimulationContext(factor=, strict=)`                            | `DynamicRealtimeEnvironment(factor=)`             | [Real-Time](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/#real-time)                   |

A model needs no Python for any of these. Code that you have already can stay as it is. The low-level API runs a SimPy generator unchanged. In the Builder, `add_process` gives your generator the context and not `env`, so pass it on: `app.add_process(lambda context: ticker(context.env))` for a generator `ticker(env)`. Such a process reaches the resources of the model with `context.get_resource("packers")`, and waits in the same queue as the tasks. [Processes](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/#a-process) shows more. The last column links to [SimPy Compatibility](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/index.md), which says what is supported in each form and where one differs from SimPy.

______________________________________________________________________

## Differences from SimPy

desflow keeps SimPy's event list, clock, processes and resources. It changes these things:

| Part                          | In SimPy                                                                                                                  | In desflow                                                                                                                                                                                                                                               |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Code around the model         | you write the classes for the parameters, the entity and the model, and the loop over runs                                | [three ways to write a model](https://jaehyeon.me/desflow/latest/get-started/yaml-or-python/index.md), and `replicate` for the loop                                                                                                                      |
| Clock and pacing              | `Environment` runs without waiting, and `RealtimeEnvironment` follows the wall clock                                      | one class, `DynamicRealtimeEnvironment`, does both: `factor=0` runs without waiting, and `go_live_at` switches to real time partway through a run                                                                                                        |
| A model behind the wall clock | `strict=True` raises `RuntimeError`                                                                                       | the same, and with `strict=False` telemetry reports how far it is behind. [Strict Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#strict-pacing) gives the defaults                                                                |
| Dates                         | the clock is a number                                                                                                     | `logical_start_time` gives every record a date and time                                                                                                                                                                                                  |
| A run in parts                | repeated `env.run(until=...)`; `sync()` restarts the real-time reference                                                  | `advance(until)`, and `resume_pacing()` after a pause. `sync()` works too                                                                                                                                                                                |
| Processes                     | generators started with `env.process`                                                                                     | the same, and the builder adds `@app.task`, `spawn=` on an arrival, `@app.telemetry_loop` and `add_process`, which write the common ones for you                                                                                                         |
| Random times                  | none built in: a model calls `random` or NumPy itself                                                                     | twelve named [distributions](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution) with checked parameters. Each place that draws has a random sequence of its own, made from the run's seed |
| Resources                     | `Resource`, `Container` and `Store` keep the capacity they were created with: assigning a new one raises `AttributeError` | `DynamicResource`, `DynamicContainer` and `DynamicStore` follow a capacity in the registry, so it can change during a run. A resource that shrinks lets busy units finish                                                                                |
| Parameters                    | Python variables, changed only by the model's own code                                                                    | a registry of named paths, changed by connectors, scenarios or processes, with each change checked                                                                                                                                                       |
| Output                        | whatever the model prints or logs                                                                                         | events and telemetry with a fixed shape, written to Kafka, Redis, PostgreSQL, files or Iceberg on background threads                                                                                                                                     |
| Statistics                    | you collect them and work out the intervals                                                                               | [collected during the run](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md), with replications, experiments and `explain`                                                                                    |

A task also puts the usual steps in a fixed order, which can differ from the order in your code:

- **Your function runs before the service time**, so its payload shows the shop as it was when the work began.
- **A `put` happens before the resource is free again.** When the store is full, the task keeps its packer while it waits.
- **An interrupted task goes on afterwards** with the time it had left. In SimPy, an `Interrupt` that nobody catches ends the process.
- **An order that is interrupted while it waits goes to the back of the queue.** In SimPy, a process that waits for the same request again keeps its place.

[Steps of a Task](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/#steps-of-a-task) has the whole list. Where your code needs another order, keep that part as a SimPy process.

**Speed:** a desflow model makes records about as fast as a SimPy program that builds the same records itself. [Performance](https://jaehyeon.me/desflow/latest/reference/performance/index.md) has the figures for each form and each sink.

______________________________________________________________________

## Four Classes

Most SimPy tutorials split a model into four classes: the parameters, the entity, the model and the trial. The structure is that of [HSMA: the little book of DES](https://des.hsma.co.uk/recommended_structure_classes_for_des_models.html) by Dan Chalk, Sammi Rosser and Amy Heather. The table says where each class goes in desflow, and the sections after it show each on the packing shop, with code of our own.

| In a plain SimPy model                                                                             | In desflow                                                                                                                                                               |
| -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| The global parameters class: arrival and packing times, packers, run length, number of runs        | Arguments of `add_arrival`, `add_service` and `add_resource`, which are registry paths a run can change, and `add_variable` (`variables` in YAML) for values of your own |
| The entity class: the thing that moves through the model, with the facts it remembers              | An entity with `attributes`, and statistics that record each order's wait and service for you                                                                            |
| The model class: one run, with its environment, resources, arrival generator and journey generator | `SimulationContext`, with `spawn=` on the arrival for the arrival generator and `@app.task` for the journey                                                              |
| The trial class: a loop that builds a model for each run number and collects one result per run    | `replicate`, which runs a model `n` times from spawned seeds and gives an interval over the runs                                                                         |

______________________________________________________________________

## Global Parameters

In the usual structure one class holds every number the model reads, and the model reads them as `G.packers`. This is the shop's.

```python
class G:
    """Global parameters: read as G.packers, never instantiated."""

    arrival_mean = 2.0  # seconds between orders
    pack_time = 1.5  # seconds to pack an order
    packers = 1
    run_length = 3600  # seconds
    runs = 10
```

In desflow these numbers are arguments of the parts they describe:

| In `G`                                         | In the builder                                                                           |
| ---------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `arrival_mean = 2.0`                           | `add_arrival("orders", dist="exponential", mean=2.0)`                                    |
| `pack_time = 1.5`                              | `add_service("packing", dist="constant", value=1.5)`                                     |
| `packers = 1`                                  | `add_resource("packers", current_cap=1, max_cap=10)`                                     |
| `run_length` and `runs`                        | arguments of `run` and `replicate`, because they belong to the run and not to the system |
| a number of your own, such as a conveyor speed | `add_variable`, or `variables` in YAML                                                   |

The model reads each value from a registry whenever it needs it, under a path such as `Shop.resources.packers.current_cap`. So a value can change while the run goes on, which a value in `G` cannot. [Change Values Live](https://jaehyeon.me/desflow/latest/run-live/change-values-live/index.md) lists the paths.

______________________________________________________________________

## Entity Class

The entity class is what travels through the model. Here an order carries its number and the time it waited.

```python
class Order:
    """The entity: what travels through the model, and what it remembers."""

    def __init__(self, order_id):
        self.id = order_id
        self.wait = 0.0
```

In desflow an arrival creates an entity for you, and `attributes` on the arrival give it starting facts, such as `attributes={"express": 0}`. A task can read them to decide what comes next, and change them when it finishes. You do not store the wait yourself: the task records when the order queued, started and finished, and the statistics report the mean wait and service time of every task. [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/#attributes-of-an-entity) explains attributes.

______________________________________________________________________

## Model Class

The model class is one run. Its constructor makes the environment and the resources, one generator creates the arriving orders, and another is the journey of one order.

```python
class Model:
    """One run of the shop."""

    def __init__(self, run_number):
        self.env = simpy.Environment()
        self.random = random.Random(run_number)
        self.packers = simpy.Resource(self.env, capacity=G.packers)
        self.waits = []

    def generate_orders(self):
        order_id = 0
        while True:
            order_id += 1
            self.env.process(self.pack_order(Order(order_id)))
            yield self.env.timeout(self.random.expovariate(1 / G.arrival_mean))

    def pack_order(self, order):
        arrived = self.env.now
        with self.packers.request() as request:
            yield request
            order.wait = self.env.now - arrived
            self.waits.append(order.wait)
            yield self.env.timeout(G.pack_time)

    def run(self):
        self.env.process(self.generate_orders())
        self.env.run(until=G.run_length)
        return statistics.mean(self.waits)
```

In desflow, `SimulationContext` is that class. It makes the SimPy environment, and the resources from the `add_` calls.

The arrival generator becomes `spawn=` on the arrival, which names the task to start for each order. The journey is `@app.task`, which requests the resource, waits, holds it for the service time and releases it. The task replaces the `pack_order` method above, and it also publishes `queued`, `started` and a finished event as records. If the journey is more than one task, a task names the next one, as [A Flow of Tasks](https://jaehyeon.me/desflow/latest/learn/shop-logic/flow-of-tasks/index.md) shows.

______________________________________________________________________

## Trial Class

The trial class runs the model once for each run number and keeps one result per run. Here the run number also seeds the random generator, so each run differs and each can be repeated.

```python
class Trial:
    """The runs of one design: one result for each."""

    def run_trial(self):
        return [Model(run).run() for run in range(G.runs)]
```

In desflow this loop is `replicate`. It runs the model `n` times, gives each run its own seed spawned from one seed, reads the statistics at the end of each run, and returns the [interval](https://jaehyeon.me/desflow/latest/learn/concepts/output-analysis/#interval-and-half-width) for each measure you name. You do not write the loop, the seeding or the interval. [Number of Runs and Warm-up](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md) explains the options, and [Trusting Results](https://jaehyeon.me/desflow/latest/learn/studies/trusting-results/index.md) uses it on the shop.

______________________________________________________________________

## Shop in desflow

Here is the whole shop in desflow, with the trial loop beside it. It uses the builder, so that you can compare Python with Python. [YAML or Python](https://jaehyeon.me/desflow/latest/get-started/yaml-or-python/index.md) shows the same shop as a YAML file, which is shorter and is the form to start with. The model is one function that builds a context, and the loop is one call.

```python
def shop() -> SimulationContext:
    """The same shop: parameters in the registry, the entity and the statistics built in."""
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", dist="exponential", mean=2.0, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1.5)
    app.add_resource("packers", current_cap=1, max_cap=10)
    app.with_stats("typical", interval=3600)

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


def trial():
    """The trial loop is `replicate`: one seed for each run, and an interval over the runs."""
    result = replicate(
        shop, 10, seed=42, until=3600, measures=["tasks.pack_order.wait_mean"]
    )
    return result.summary[0]
```

Three parts of the desflow version have no line in the SimPy one:

- `spawn="pack_order"` starts the task for each order and hands the order to it, so every record of the task carries the order's key, such as `orders-1`.
- The dictionary the task returns is the payload of its finished event, so `{"event_type": "order_packed"}` is published as a record.
- `with_stats("typical", interval=3600)` switches on the built-in statistics, such as the mean wait that `replicate` reads, and publishes them every hour of simulated time.

[Builder API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/builder-api/#write-the-tasks) describes each call, and [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/#choose-a-level) lists the levels.

Both versions run 10 times for one hour from an empty shop. Each line below gives the mean wait over the 10 runs and the half-width of its 95% interval. The two versions draw different random numbers, so the values differ, but they agree within their intervals. [Check Your Port](#check-your-port) shows how to make them equal:

```text
plain SimPy: mean wait 2.30 ± 0.20 s over 10 runs
desflow:     mean wait 2.18 ± 0.24 s over 10 runs
```

You no longer write the parameters class, the bookkeeping of results and the trial loop. You gain [records](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/record-format/index.md), pacing and live parameters. A model can still be a SimPy generator inside desflow, through the [Low-level API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md).

______________________________________________________________________

## Check Your Port

To prove that a port is correct, let the SimPy program draw the numbers that desflow draws. Then every order must arrive, start and finish at the same time in both:

```python
# The random sequences that desflow uses with random_seed=42
sampler = Sampler(seed=42)
gaps = sampler.generator("arrival.orders")
packing = sampler.generator("service.packing")
```

Each place that draws has a sequence with its own name: `arrival.<name>`, `service.<name>`, `tasks.<task>.service_time` for a time written in the task, `tasks.<task>.patience` for a patience, and `breakdown.<resource>.time_to_failure` and `breakdown.<resource>.repair` for a breakdown. Use them in place of `random`, with the same distribution, such as `gaps.exponential(2.0)` for a mean of 2. **Draw at the same moment too:** desflow draws a service time when the packer is granted, not when the order arrives. In a program that draws on arrival, the orders get other times as soon as one leaves the queue or overtakes another. A `lognormal` is the exception: NumPy takes the mean of the logarithm, and desflow the mean of the times. Draw it with `sampler.sample(...)`, as [Bank Renege](https://jaehyeon.me/desflow/latest/examples/simpy-examples/bank-renege/index.md) does:

```python
theirs, ours = simpy_shop(), desflow_shop()
assert theirs == ours  # the same finishing time for each order
print(len(ours), "orders finish at the same times")
```

```text
1819 orders finish at the same times
```

The port has a second task, `note`, only to write down when each order was done: a task's own function runs before its service time. To compare more than the finishing times, [keep the records in memory](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/keep-records-in-memory/index.md): they hold the time of each step of each order.

______________________________________________________________________

## Full Files

Four Classes, and Shop in desflow

```python
"""Coming from SimPy: a plain SimPy shop in the usual four-class structure, and the same shop in desflow.

One packer, orders every 2 seconds on average (exponential gaps) and 1.5 seconds of packing.
Both versions run 10 times for one simulated hour from an empty shop, and each reports the mean wait
of each run. The check asserts that the two mean waits differ by less than the sum of their 95% half-widths,
and the values the page shows: 2.30 ± 0.20 s for plain SimPy and 2.18 ± 0.24 s for desflow.
The SimPy model on desflow's environment gives exactly the numbers of plain SimPy.
"""

import random
import statistics

import simpy

from desflow import DynamicRealtimeEnvironment, SimulationContext, replicate


class G:
    """Global parameters: read as G.packers, never instantiated."""

    arrival_mean = 2.0  # seconds between orders
    pack_time = 1.5  # seconds to pack an order
    packers = 1
    run_length = 3600  # seconds
    runs = 10


class Order:
    """The entity: what travels through the model, and what it remembers."""

    def __init__(self, order_id):
        self.id = order_id
        self.wait = 0.0


class Model:
    """One run of the shop."""

    def __init__(self, run_number):
        self.env = simpy.Environment()
        self.random = random.Random(run_number)
        self.packers = simpy.Resource(self.env, capacity=G.packers)
        self.waits = []

    def generate_orders(self):
        order_id = 0
        while True:
            order_id += 1
            self.env.process(self.pack_order(Order(order_id)))
            yield self.env.timeout(self.random.expovariate(1 / G.arrival_mean))

    def pack_order(self, order):
        arrived = self.env.now
        with self.packers.request() as request:
            yield request
            order.wait = self.env.now - arrived
            self.waits.append(order.wait)
            yield self.env.timeout(G.pack_time)

    def run(self):
        self.env.process(self.generate_orders())
        self.env.run(until=G.run_length)
        return statistics.mean(self.waits)


class PortedModel(Model):
    """The same model on desflow's environment: one line differs."""

    def __init__(self, run_number):
        self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
        self.random = random.Random(run_number)
        self.packers = simpy.Resource(self.env, capacity=G.packers)
        self.waits = []


class Trial:
    """The runs of one design: one result for each."""

    def run_trial(self):
        return [Model(run).run() for run in range(G.runs)]


def shop() -> SimulationContext:
    """The same shop: parameters in the registry, the entity and the statistics built in."""
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", dist="exponential", mean=2.0, spawn="pack_order")
    app.add_service("packing", dist="constant", value=1.5)
    app.add_resource("packers", current_cap=1, max_cap=10)
    app.with_stats("typical", interval=3600)

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


def trial():
    """The trial loop is `replicate`: one seed for each run, and an interval over the runs."""
    result = replicate(
        shop, 10, seed=42, until=3600, measures=["tasks.pack_order.wait_mean"]
    )
    return result.summary[0]


if __name__ == "__main__":
    waits = Trial().run_trial()
    mean = statistics.mean(waits)
    spread = (
        statistics.stdev(waits) * 2.262 / len(waits) ** 0.5
    )  # 95% half-width, 9 degrees of freedom
    print(f"plain SimPy: mean wait {mean:.2f} ± {spread:.2f} s over {len(waits)} runs")
    assert [PortedModel(run).run() for run in range(G.runs)] == waits
    row = trial()
    print(
        f"desflow:     mean wait {row['mean']:.2f} ± {row['half_width']:.2f} s over {row['n']} runs"
    )
    assert abs(mean - row["mean"]) <= spread + row["half_width"]
    assert abs(mean - 2.30) < 0.005 and abs(spread - 0.20) < 0.005
    assert abs(row["mean"] - 2.18) < 0.005 and abs(row["half_width"] - 0.24) < 0.005
```

Check Your Port

```python
"""Coming from SimPy: a SimPy shop and its desflow port, order by order, on the same random numbers.

The SimPy program draws from the random sequences that desflow uses, so every order must finish at
the same time in both. The script fails when one differs.
"""

import simpy

from desflow import Sampler, SimulationContext

HOUR = 3600


def simpy_shop():
    """The shop in plain SimPy: the finishing time of each order."""
    # The random sequences that desflow uses with random_seed=42
    sampler = Sampler(seed=42)
    gaps = sampler.generator("arrival.orders")
    packing = sampler.generator("service.packing")
    env = simpy.Environment()
    packers = simpy.Resource(env, capacity=1)
    finished = []

    def pack_order():
        with packers.request() as request:
            yield request
            yield env.timeout(float(packing.exponential(1.5)))
        finished.append(env.now)

    def orders():
        while True:
            yield env.timeout(float(gaps.exponential(2.0)))
            env.process(pack_order())

    env.process(orders())
    env.run(until=HOUR)
    return finished


def desflow_shop():
    """The port: the finishing time of each order, from its records."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_arrival("orders", dist="exponential", mean=2.0, spawn="pack_order")
    app.add_service("packing", dist="exponential", mean=1.5)
    app.add_resource("packers", current_cap=1, max_cap=1)
    finished = []

    @app.task(service_id="packing", resource_id="packers", next="note")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    @app.task()
    def note(task_id, context):
        finished.append(context.env.now)
        return {"event_type": "noted"}

    app.run(until=HOUR)
    return finished


if __name__ == "__main__":
    theirs, ours = simpy_shop(), desflow_shop()
    assert theirs == ours  # the same finishing time for each order
    print(len(ours), "orders finish at the same times")
```
