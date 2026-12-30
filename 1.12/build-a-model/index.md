# Build a Model

Every model is built from the same few parts. An **arrival** brings an order in, a **task** works on it, a **service** sets how long that takes, and a **resource** is the packer it needs. This page explains the parts, and then lists the pages of each group.

______________________________________________________________________

## Terms

What moves through the model, such as an order or a parcel, is an **entity**. This is how the parts work together:

Each part has a name in YAML, in the builder and in the low-level API:

| Block      | What it models                                                    | YAML                        | Builder                            | Low-level                                     | Page                                                                                                                                                                                                                                                             |
| ---------- | ----------------------------------------------------------------- | --------------------------- | ---------------------------------- | --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Arrival    | how often an entity enters, and what it starts with               | `arrivals`                  | `add_arrival`, `@app.arrival_loop` | a process that waits for a drawn gap          | [Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/index.md), [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md) |
| Service    | how long a piece of work takes                                    | `services`                  | `add_service`                      | a `DistributionConfig` drawn with a `Sampler` | [Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/index.md)                                                                                                                                      |
| Task       | what one entity does, with its events                             | `tasks`                     | `@app.task`                        | a SimPy process                               | [Tasks](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/index.md)                                                                                                                                                                        |
| Resource   | packers, benches, lanes: whole units held by a task               | `resources`                 | `add_resource`                     | `DynamicResource`                             | [Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/index.md)                                                                                                                                              |
| Container  | an amount, such as a stock of boxes, that tasks take and add      | `containers`                | `add_container`                    | `DynamicContainer`                            | [Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/index.md)                                                                                                                                            |
| Store      | items, such as parcels on a shelf, that tasks put and get         | `stores`                    | `add_store`                        | `DynamicStore`                                | [Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/index.md)                                                                                                                                            |
| Task flow  | the task that follows a finished one, and what the entity carries | `next`, `attributes`, `set` | `next=`, `attributes=`, `set=`     | `Router`, `Entity`                            | [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/index.md)                                                                                                                                |
| Process    | anything else that runs over time: a break, a drift, a schedule   | `processes`                 | `add_process`                      | `env.process`                                 | [Processes](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/index.md)                                                                                                                                                            |
| Statistics | what the run measures about itself                                | `stats`                     | `with_stats`                       | `env.setup_stats`, `env.stats`                | [Built-in Statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md)                                                                                                                                               |
| Variable   | any other live value, such as a speed                             | `variables`                 | `add_variable`                     | `SimParameter(variables=...)`                 | [Change Values Live](https://jaehyeon.me/desflow/latest/run-live/change-values-live/index.md)                                                                                                                                                                    |

A task names the service and the resource that it uses, and an arrival names the task that it starts. [Tasks and Routes](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/index.md) shows one task from start to end in a picture. The [tutorial](https://jaehyeon.me/desflow/latest/learn/first-model/first-simulation/index.md) adds the parts one by one. [YAML or Python](https://jaehyeon.me/desflow/latest/get-started/yaml-or-python/index.md) shows one whole model in each form.

______________________________________________________________________

## Pages by Group

### Ways to Write It

| You want to                                     | Read                                                                                                                                                                                                                                                                                                                            |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| choose between YAML and Python                  | [When to Use Which Form](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/when-to-use-which-form/index.md)                                                                                                                                                                                                     |
| write a model in one form                       | [YAML Blueprints](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/index.md), [Builder API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/builder-api/index.md), [Low-level API](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/low-level-api/index.md) |
| write a condition or a calculation in YAML      | [Expressions](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/expressions/index.md)                                                                                                                                                                                                                           |
| have the keys completed and checked as you type | [Set Up Your Editor](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/set-up-your-editor/index.md)                                                                                                                                                                                                             |

### When Things Happen

| In your process                                                                   | Read                                                                                                                                      |
| --------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Orders come at random, and work takes a random time                               | [Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/index.md)               |
| Several orders come together, only so many come, or many sources run side by side | [Start Entities](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/start-entities/index.md)                             |
| A value changes at a set time, or something goes wrong at random                  | [Scenarios and Incidents](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/scenarios-and-incidents/index.md)           |
| Orders come faster at some hours, or the shop closes at night                     | [Opening Hours and Rush Times](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/opening-hours-and-rush-times/index.md) |

### Tasks and Routes

| In your process                                                    | Read                                                                                                                              |
| ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| An order needs one step of work                                    | [Tasks](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/tasks/index.md)                                         |
| Work goes on to another step, or back for rework                   | [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/index.md) |
| A step can fail                                                    | [Failures and Errors](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/failures-and-errors/index.md)             |
| Several orders are served together, such as the parcels of one van | [Serve in Batches](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/serve-in-batches/index.md)                   |
| A step is added or takes over part-way through a run               | [Switch a Task On Mid-run](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/switch-a-task-on-mid-run/index.md)   |

### Resources, Queues and Stock

| In your process                                                     | Read                                                                                                                                    |
| ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| Orders wait for a free packer                                       | [Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/index.md)                     |
| Urgent work goes first                                              | [Priority and Urgent Orders](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/index.md) |
| Customers leave a long queue                                        | [Leave or Skip a Queue](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/leave-or-skip-a-queue/index.md)           |
| Workers differ in speed or in what they can do                      | [Individual Workers](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/individual-workers/index.md)                 |
| Work needs two things at once, or a full belt stops a machine       | [Hold Several Resources](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/hold-several-resources/index.md)         |
| A packing station fails and is repaired                             | [Model Breakdowns](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/model-breakdowns/index.md)                     |
| A new line opens during the run                                     | [Add Resources Mid-run](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/add-resources-mid-run/index.md)           |
| Stock runs out and is filled again                                  | [Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/index.md)                   |
| The newest item leaves first, or a full store sends items elsewhere | [Advanced Stores](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/index.md)                                      |

### Waiting and Signals

| In your process                                        | Read                                                                                                                     |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| Work waits for another step, a signal or a time        | [Signals and Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/index.md) |
| Work waits for the first of several things, or for all | [Wait for One or All](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/wait-for-one-or-all/index.md) |
| An order is put aside, or a request is taken back      | [Advanced Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/advanced-waiting/index.md)       |
| One event causes another at the same moment            | [Actions on Events](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/actions-on-events/index.md)     |

### Time and Logic

| You want to                                      | Read                                                                                                                          |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| set the date, the start and the end of a run     | [Time and Run Control](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/index.md)                        |
| run something beside the orders, such as a break | [Processes](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/index.md)                         |
| use a Python function in a blueprint             | [Call Python from YAML](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/call-python-from-yaml/index.md) |
| let a program outside the model decide           | [External Decisions](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/external-decisions/index.md)       |
| give out units by a rule of your own             | [Custom Resource Types](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/custom-resource-types/index.md) |

### Build from Your Data

[Build from Your Data](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/index.md) compares the three ways.

| You have                                                  | You get                                     | Read                                                                                                                                |
| --------------------------------------------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| a log of every step of a real process                     | a whole model                               | [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md)                 |
| measured times of one step, or the times between arrivals | one distribution for a model that you write | [Fit a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md)             |
| the arrivals of a real day                                | the same arrivals in a model that you write | [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md) |

[Best Practices](https://jaehyeon.me/desflow/latest/build-a-model/best-practices/index.md) has advice for models that others will read.
