# Resources and Queues

A **resource** has a limited number of units, such as packers, benches or loading bays. An entity holds a unit while it is served, and waits in a queue when all units are busy.

Items that are used up, such as boxes and parcels, are not resources. For these, see [Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/index.md).

______________________________________________________________________

## Pages

| You want to                                                                            | Read                                                                                                                                         |
| -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| set the number of units                                                                | [Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#declare-a-resource)               |
| change the number of units during a run                                                | [Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#change-the-capacity-during-a-run) |
| limit how many can wait                                                                | [Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#queue-limit)                      |
| serve urgent orders first                                                              | [Priority and Urgent Orders](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/priority-and-urgent-orders/index.md)      |
| let entities leave a queue                                                             | [Leave or Skip a Queue](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/leave-or-skip-a-queue/index.md)                |
| give units names, speeds or skills                                                     | [Individual Workers](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/individual-workers/index.md)                      |
| need a picker and a bench together                                                     | [Hold Several Resources](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/hold-several-resources/index.md)              |
| let a machine break down                                                               | [Model Breakdowns](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/model-breakdowns/index.md)                          |
| add a resource while the model runs                                                    | [Add Resources Mid-run](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/add-resources-mid-run/index.md)                |
| share packers between kinds of orders in set parts, or give out units by your own rule | [Custom Resource Types](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/custom-resource-types/index.md)                |
