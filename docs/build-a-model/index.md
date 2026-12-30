# Build a Model

Every model is built from the same few parts. An **arrival** brings an order in, a **task** works on it, a **service** sets how long that takes, and a **resource** is the packer it needs. This page explains the parts, and then lists the pages of each group.

---

## Terms

What moves through the model, such as an order or a parcel, is an **entity**. This is how the parts work together:

![An arrival spawns a task for each entity. The task draws its service time, requests a resource, gets from and puts to containers and stores, and names the next task. Processes run anything else; the registry holds every value live; the statistics measure the run; and everything publishes records](../assets/diagrams/building-blocks.png)

Each part has a name in YAML, in the builder and in the low-level API:

| Block | What it models | YAML | Builder | Low-level | Page |
|---|---|---|---|---|---|
| Arrival | how often an entity enters, and what it starts with | `arrivals` | `add_arrival`, `@app.arrival_loop` | a process that waits for a drawn gap | [Arrivals and Services](when-things-happen/arrivals-and-services.md), [Replay Recorded Arrivals](build-from-your-data/replay-recorded-arrivals.md) |
| Service | how long a piece of work takes | `services` | `add_service` | a `DistributionConfig` drawn with a `Sampler` | [Arrivals and Services](when-things-happen/arrivals-and-services.md) |
| Task | what one entity does, with its events | `tasks` | `@app.task` | a SimPy process | [Tasks](tasks-and-routes/tasks.md) |
| Resource | packers, benches, lanes: whole units held by a task | `resources` | `add_resource` | `DynamicResource` | [Units and Queues](resources-and-queues/units-and-queues.md) |
| Container | an amount, such as a stock of boxes, that tasks take and add | `containers` | `add_container` | `DynamicContainer` | [Stock: Stores and Containers](stock/stores-and-containers.md) |
| Store | items, such as parcels on a shelf, that tasks put and get | `stores` | `add_store` | `DynamicStore` | [Stock: Stores and Containers](stock/stores-and-containers.md) |
| Task flow | the task that follows a finished one, and what the entity carries | `next`, `attributes`, `set` | `next=`, `attributes=`, `set=` | `Router`, `Entity` | [Task Flow, Routing, Rework](tasks-and-routes/task-flow-routing-rework.md) |
| Process | anything else that runs over time: a break, a drift, a schedule | `processes` | `add_process` | `env.process` | [Processes](custom-logic-in-code/processes.md) |
| Statistics | what the run measures about itself | `stats` | `with_stats` | `env.setup_stats`, `env.stats` | [Built-in Statistics](../run-a-study/measure-one-run/built-in-statistics.md) |
| Variable | any other live value, such as a speed | `variables` | `add_variable` | `SimParameter(variables=...)` | [Change Values Live](../run-live/change-values-live.md) |

A task names the service and the resource that it uses, and an arrival names the task that it starts. [Tasks and Routes](tasks-and-routes/index.md) shows one task from start to end in a picture. The [tutorial](../learn/first-model/first-simulation.md) adds the parts one by one. [YAML or Python](../get-started/yaml-or-python.md) shows one whole model in each form.

---

## Pages by Group

### Ways to Write It

| You want to | Read |
|---|---|
| choose between YAML and Python | [When to Use Which Form](ways-to-write-it/when-to-use-which-form.md) |
| write a model in one form | [YAML Blueprints](ways-to-write-it/yaml-blueprints.md), [Builder API](ways-to-write-it/builder-api.md), [Low-level API](ways-to-write-it/low-level-api.md) |
| write a condition or a calculation in YAML | [Expressions](ways-to-write-it/expressions.md) |
| have the keys completed and checked as you type | [Set Up Your Editor](ways-to-write-it/set-up-your-editor.md) |

### When Things Happen

| In your process | Read |
|---|---|
| Orders come at random, and work takes a random time | [Arrivals and Services](when-things-happen/arrivals-and-services.md) |
| Several orders come together, only so many come, or many sources run side by side | [Start Entities](when-things-happen/start-entities.md) |
| A value changes at a set time, or something goes wrong at random | [Scenarios and Incidents](when-things-happen/scenarios-and-incidents.md) |
| Orders come faster at some hours, or the shop closes at night | [Opening Hours and Rush Times](when-things-happen/opening-hours-and-rush-times.md) |

### Tasks and Routes

| In your process | Read |
|---|---|
| An order needs one step of work | [Tasks](tasks-and-routes/tasks.md) |
| Work goes on to another step, or back for rework | [Task Flow, Routing, Rework](tasks-and-routes/task-flow-routing-rework.md) |
| A step can fail | [Failures and Errors](tasks-and-routes/failures-and-errors.md) |
| Several orders are served together, such as the parcels of one van | [Serve in Batches](tasks-and-routes/serve-in-batches.md) |
| A step is added or takes over part-way through a run | [Switch a Task On Mid-run](tasks-and-routes/switch-a-task-on-mid-run.md) |

### Resources, Queues and Stock

| In your process | Read |
|---|---|
| Orders wait for a free packer | [Units and Queues](resources-and-queues/units-and-queues.md) |
| Urgent work goes first | [Priority and Urgent Orders](resources-and-queues/priority-and-urgent-orders.md) |
| Customers leave a long queue | [Leave or Skip a Queue](resources-and-queues/leave-or-skip-a-queue.md) |
| Workers differ in speed or in what they can do | [Individual Workers](resources-and-queues/individual-workers.md) |
| Work needs two things at once, or a full belt stops a machine | [Hold Several Resources](resources-and-queues/hold-several-resources.md) |
| A packing station fails and is repaired | [Model Breakdowns](resources-and-queues/model-breakdowns.md) |
| A new line opens during the run | [Add Resources Mid-run](resources-and-queues/add-resources-mid-run.md) |
| Stock runs out and is filled again | [Stock: Stores and Containers](stock/stores-and-containers.md) |
| The newest item leaves first, or a full store sends items elsewhere | [Advanced Stores](stock/advanced-stores.md) |

### Waiting and Signals

| In your process | Read |
|---|---|
| Work waits for another step, a signal or a time | [Signals and Waiting](waiting-and-signals/signals-and-waiting.md) |
| Work waits for the first of several things, or for all | [Wait for One or All](waiting-and-signals/wait-for-one-or-all.md) |
| An order is put aside, or a request is taken back | [Advanced Waiting](waiting-and-signals/advanced-waiting.md) |
| One event causes another at the same moment | [Actions on Events](waiting-and-signals/actions-on-events.md) |

### Time and Logic

| You want to | Read |
|---|---|
| set the date, the start and the end of a run | [Time and Run Control](time-and-run-control/index.md) |
| run something beside the orders, such as a break | [Processes](custom-logic-in-code/processes.md) |
| use a Python function in a blueprint | [Call Python from YAML](custom-logic-in-code/call-python-from-yaml.md) |
| let a program outside the model decide | [External Decisions](custom-logic-in-code/external-decisions.md) |
| give out units by a rule of your own | [Custom Resource Types](custom-logic-in-code/custom-resource-types.md) |

### Build from Your Data

[Build from Your Data](build-from-your-data/index.md) compares the three ways.

| You have | You get | Read |
|---|---|---|
| a log of every step of a real process | a whole model | [Discover a Model](build-from-your-data/discover-a-model.md) |
| measured times of one step, or the times between arrivals | one distribution for a model that you write | [Fit a Distribution](build-from-your-data/fit-a-distribution.md) |
| the arrivals of a real day | the same arrivals in a model that you write | [Replay Recorded Arrivals](build-from-your-data/replay-recorded-arrivals.md) |

[Best Practices](best-practices.md) has advice for models that others will read.
