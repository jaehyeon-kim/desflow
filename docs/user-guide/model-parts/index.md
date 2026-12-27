# Build a Model

Every model is built from the same few parts. An order comes in (**arrival**), somebody works on it (**task**) for some time (**service**), and for that a packer is needed (**resource**). Then it goes to the next step. This page helps you find the part you need.

You do not have to invent the numbers, or even the model. There are two ways to use what you have recorded:

- **From your data:** you write the model, and your data gives its inputs. [Fit a Distribution](../../how-to/analysis/fit-a-distribution.md) turns measured times into a distribution, and [Replay and Message Arrivals](arrivals-from-data.md) replays recorded arrivals.
- **From an event log (process mining):** desflow reads the history of a real process and writes the whole model: its steps, routes, times and people. Start with [Build a Model from a Log](../../how-to/analysis/build-from-a-log.md).

---

## Find What Happens in Your Process

| In your process | Read |
|---|---|
| Orders come faster at some hours, or packers work in shifts | [Opening Hours and Rush Times](../../how-to/modelling/time-varying-arrivals.md) |
| The arrivals are already recorded, or come from Kafka | [Replay and Message Arrivals](arrivals-from-data.md) |
| One arrival brings many things | [Many Entities](../../how-to/generate-data/many-entities.md) |
| An order has several items, each a record of its own | [Give an Order Several Items](../../how-to/generate-data/look-up-other-records.md#give-an-order-several-items) |
| Work goes on to another step, or back for rework | [Task Flow, Routing and Rework](task-flow.md) |
| A step is added or takes over part-way through a run | [Switch a Task On Mid-run](../../how-to/modelling/switch-a-task-on.md) |
| Several orders are served together, such as the parcels of one van | [Serve in Batches](../../how-to/modelling/serve-entities-together.md) |
| Work waits for another step, a signal or a time | [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md) |
| Urgent work goes first | [Priority and Urgent Orders](../resources/priority-and-preemption.md) |
| Customers leave a long queue | [Customers Who Leave a Queue](../../how-to/modelling/reneging-and-balking.md) |
| A packing station fails and is repaired | [Model Breakdowns](../../how-to/modelling/breakdowns.md) |
| Work needs two things at once, or passes from one to the next | [Hold Several Resources](../resources/several-resources.md) |
| There is little room between two machines, so the first has to stop | [Little Room Between Two Machines](../resources/several-resources.md#little-room-between-two-machines) |
| Classes of work share a resource in set parts | [Share Work by Weight](../../how-to/modelling/share-by-weight.md) |
| Workers differ in speed or in what they can do | [Worker Skills, Speeds and Hours](../resources/named-units.md#speeds-and-working-hours) |
| A new line opens during the run | [Add Resources Mid-run](../../how-to/modelling/dynamic-topology.md) |
| Stock runs out and is filled again | [Stock: Stores and Containers](stores-and-containers.md) |
| A program outside the model decides | [Decisions by Other Programs](../tasks-and-processes/decisions.md) |

---

## All Parts and Their Names

What moves through the model, such as an order or a parcel, is an **entity**. This is how the parts work together:

![An arrival spawns a task for each entity. The task draws its service time, requests a resource, gets from and puts to containers and stores, and names the next task. Processes run anything else; the registry holds every value live; the statistics measure the run; and everything publishes records](../../assets/diagrams/building-blocks.png)

Each part has a name in YAML, in the builder and in the low-level API:

| Block | What it models | YAML | Builder | Low-level | Page |
|---|---|---|---|---|---|
| Arrival | how often an entity enters, and what it starts with | `arrivals` | `add_arrival`, `@app.arrival_loop` | a process that waits for a drawn gap | [Arrivals and Services](arrivals-and-services.md), [Replay and Message Arrivals](arrivals-from-data.md) |
| Service | how long a piece of work takes | `services` | `add_service` | a `DistributionConfig` drawn with a `Sampler` | [Arrivals and Services](arrivals-and-services.md) |
| Task | what one entity does, with its events | `tasks` | `@app.task` | a SimPy process | [Tasks](../tasks-and-processes/tasks.md) |
| Resource | packers, benches, lanes: whole units held by a task | `resources` | `add_resource` | `DynamicResource` | [Units and Queues](../resources/units-and-queues.md) |
| Container | an amount, such as a stock of boxes, that tasks take and add | `containers` | `add_container` | `DynamicContainer` | [Stock: Stores and Containers](stores-and-containers.md) |
| Store | items, such as parcels on a shelf, that tasks put and get | `stores` | `add_store` | `DynamicStore` | [Stock: Stores and Containers](stores-and-containers.md) |
| Task flow | the task that follows a finished one, and what the entity carries | `next`, `attributes`, `set` | `next=`, `attributes=`, `set=` | `Router`, `Entity` | [Task Flow, Routing and Rework](task-flow.md) |
| Process | anything else that runs over time: a break, a drift, a schedule | `processes` | `add_process` | `env.process` | [Processes](../tasks-and-processes/processes.md) |
| Statistics | what the run measures about itself | `stats` | `with_stats` | `env.setup_stats`, `env.stats` | [Built-in Statistics](../results/statistics.md) |
| Variable | any other live value, such as a speed | `variables` | `add_variable` | `SimParameter(variables=...)` | [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) |

A task names the service and the resource that it uses, and an arrival names the task that it starts. [Tasks and Processes](../tasks-and-processes/index.md) shows one task from start to end in a picture. New to this? The [tutorial](../../learn/first-model/first-simulation.md) adds the parts one by one. [YAML or Python](../writing-a-model/index.md) shows one whole model in each form.
