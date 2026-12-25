# Model Parts

A model is made of a few kinds of parts. This page is the map: which block models what, and what it is called in each way of writing. Each block has a page of its own.

---

## What It Is

An **entity** is the thing that flows through a model: an order, a visitor, a support call. It enters through an arrival and does the work its task describes. While it works, it holds a resource, and it may take from or add to a store or container. Then it goes on to the next task. [What Is DES?](../../learn/what-is-des.md) explains discrete-event simulation, the kind of simulation these blocks build. Look at how the blocks connect:

![An arrival spawns a task for each entity. The task draws its service time, requests a resource, gets from and puts to containers and stores, and names the next task. Processes run anything else; the registry holds every value live; the statistics measure the run; and everything publishes records](../../assets/diagrams/building-blocks.png)

| Block | What it models | YAML | Builder | Low-level | Page |
|---|---|---|---|---|---|
| Arrival | how often an entity enters, and what it starts with | `arrivals` | `add_arrival`, `@app.arrival_loop` | a process that waits for a drawn gap | [Arrivals and Services](arrivals-and-services.md), [Arrivals from Data](arrivals-from-data.md) |
| Service | how long a piece of work takes | `services` | `add_service` | a `DistributionConfig` drawn with a `Sampler` | [Arrivals and Services](arrivals-and-services.md) |
| Task | what one entity does, with its events | `tasks` | `@app.task` | a SimPy process | [Tasks](../tasks-and-processes/tasks.md) |
| Resource | packers, benches, lanes: whole units held by a task | `resources` | `add_resource` | `DynamicResource` | [Units and Queues](../resources/units-and-queues.md) |
| Container | an amount, such as a stock of boxes, that tasks take and add | `containers` | `add_container` | `DynamicContainer` | [Stores and Containers](stores-and-containers.md) |
| Store | items, such as parcels on a shelf, that tasks put and get | `stores` | `add_store` | `DynamicStore` | [Stores and Containers](stores-and-containers.md) |
| Task flow | the task that follows a finished one, and what the entity carries | `next`, `attributes`, `set` | `next=`, `attributes=`, `set=` | `Router`, `Entity` | [Task Flow](task-flow.md) |
| Process | anything else that runs over time: a break, a drift, a schedule | `processes` | `add_process` | `env.process` | [Processes](../tasks-and-processes/processes.md) |
| Statistics | what the run measures about itself | `stats` | `with_stats` | `env.setup_stats`, `env.stats` | [Statistics](../results/statistics.md) |
| Variable | any other live value, such as a speed | `variables` | `add_variable` | `SimParameter(variables=...)` | [Live Parameters](../live-runs-and-connectors/live-parameters.md) |

The [shop tutorial](../../learn/first-model/first-simulation.md), in the Learn section, puts them together one at a time, in a small shop.

---

## How to Use It

Find what happens in your process, and read the page beside it:

| In your process | Read |
|---|---|
| Orders come faster at some hours, or packers work in shifts | [Vary Arrivals by Time](../../how-to/modelling/time-varying-arrivals.md) |
| The arrivals are already recorded, or come from Kafka | [Arrivals from Data](arrivals-from-data.md) |
| One arrival brings many things, such as the items of an order | [Many Entities](../../how-to/generate-data/many-entities.md) |
| Work goes on to another step, or back for rework | [Task Flow](task-flow.md) |
| A step is added or takes over part-way through a run | [Switch a Task On Mid-run](../../how-to/modelling/switch-a-task-on.md) |
| Several orders are served together, such as a tray in an oven | [Serve Entities Together](../../how-to/modelling/serve-entities-together.md) |
| Work waits for another step, a signal or a time | [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md) |
| Urgent work goes first | [Priority and Preemption](../resources/priority-and-preemption.md) |
| Customers leave a long queue | [Add Reneging and Balking](../../how-to/modelling/reneging-and-balking.md) |
| Machines fail and are repaired | [Model Breakdowns](../../how-to/modelling/breakdowns.md) |
| Work needs two things at once, or passes from one to the next | [Several Resources](../resources/several-resources.md), [Hand Off to a Resource](../../how-to/modelling/multi-resource-handoffs.md) |
| Classes of work share a resource in set parts | [Share Work by Weight](../../how-to/modelling/share-by-weight.md) |
| Workers differ in speed or in what they can do | [Named Units](../resources/units-and-queues.md#named-units) |
| A new line opens during the run | [Add Resources Mid-run](../../how-to/modelling/dynamic-topology.md) |
| Stock runs out and is filled again | [Stores and Containers](stores-and-containers.md) |
| A program outside the model decides | [Decisions](../tasks-and-processes/decisions.md) |

[Tasks and Processes](../tasks-and-processes/index.md) and [Resources](../resources/index.md) explain the two parts that every model has.

A model declares its blocks, and its tasks use them by name: a task names its service and its resource, and an arrival names the task it starts. [YAML or Python](../writing-a-model/index.md) shows a whole model in each form. If your process already leaves an event log, [Event Logs](event-logs.md) writes the model from it.

---

## How It Works

When the run starts, `run()` builds the environment, registers every block's parameters in the registry, builds the resources, stores and containers, and starts the arrivals and processes. [What run() Does](../tasks-and-processes/tasks.md#what-run-does) lists the steps in order. From then on, each block reads its live values from the registry: a distribution reads its parameters at each draw, and a resource follows its capacity path.
