# Live Runs and Connectors

A live run changes its parameters while it runs, can start its entities from messages, and sends its records out as they happen. Three parts do this: the registry of live parameters, the ingress connectors that bring changes and messages in, and the egress connectors that write the records. The diagram on [How desflow Works](https://jaehyeon.me/desflow/latest/user-guide/how-desflow-works/index.md) shows how one run moves through them.

______________________________________________________________________

## What It Is

- **Live parameters** sit in the registry under named paths, such as `Shop.service.packing.mean`. An arrival rate, a number of packers or a stock level can change while the run goes on.
- **Ingress** connectors bring data in from outside: parameter changes from a file you edit, Kafka, Redis, PostgreSQL or a local schedule, and [messages that start entities](https://jaehyeon.me/desflow/latest/user-guide/model-parts/arrivals-from-data/#start-an-entity-from-each-message) from Kafka or Redis.
- **Egress** connectors, or sinks, write the records the run publishes: to the console, Kafka, Redis, PostgreSQL, Parquet or JSON Lines files, Iceberg tables, an HTTP address or an OpenTelemetry receiver. They can also keep them in memory as tables for the Python program that runs the model.
- **Delivery faults** make one sink receive some records late, more than once, damaged or not at all, to test a pipeline that reads them.

A task can also ask a program outside the model what to do: see [Decisions](https://jaehyeon.me/desflow/latest/user-guide/tasks-and-processes/decisions/index.md).

______________________________________________________________________

## Pages in This Section

- [Live Parameters](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/live-parameters/index.md): how to name a parameter, the ways to change it, how to record what a change was for, and what happens to a value once it arrives.
- [Ingress](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/ingress/index.md): each source connector, the message it reads, how to send one, and when the change lands.
- [Egress](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/index.md): each sink, how to choose which records each one gets, and how records travel from a task to a sink.
- [Delivery Faults](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/delivery-faults/index.md): each fault, how to switch one on for a while, and how to check a pipeline against what was sent.

______________________________________________________________________

## How to Use It

- A value that should change during a run is a registry path, such as a service's mean or a resource's capacity, or a `variables` entry for any other value.
- An `ingress` entry in YAML, or `add_ingress` in the builder, adds a source of changes, or of messages when it names an `arrival`.
- An `egress` entry, or `add_egress`, adds a sink.

______________________________________________________________________

## How It Works

A run uses three threads. The ingress thread runs the sources, which put `(path, value)` pairs on a queue, and the ingress monitor applies them to the registry every 0.1 simulation seconds. A message for an arrival goes the same way and starts an entity in place of a change. The SimPy thread runs the model, which follows each change: a distribution uses the new parameters from its next draw, and a resource changes its capacity. Each record the model publishes goes into a buffer for each sink, and the egress thread writes full batches to the sinks. [How desflow Works](https://jaehyeon.me/desflow/latest/user-guide/how-desflow-works/#threads-and-queues) shows the threads and the queues between them.
