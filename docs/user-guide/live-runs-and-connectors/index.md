# Run Live

A live run keeps pace with real time, and its parameters can change while it runs: at set times, from Python code, or from a file, Kafka, Redis or PostgreSQL.

---

## Pages

- **Set the dates and the speed.** Choose the start date and the time zone of the records. Run in real time or faster, or write last month at full speed and then go live. See [Dates and Speed of a Run](../time-and-pacing/clocks-and-pacing.md).
- **Change parameters during a run.** Capacities, rates and service times each have an address, called a path. See [Change Values During a Run](live-parameters.md).
- **Plan changes and incidents.** A scenario changes values at set times, and an incident starts at random. See [Scenarios and Random Incidents](scenarios.md).
- **Receive changes from outside.** A file, Kafka, Redis or PostgreSQL can change values, and [messages can start orders](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message). See [Change Values from Outside](ingress.md). [Use an Outside Model](outside-models.md) shows each visitor the products that another program chooses.
- **Control a run from Python.** Run in segments, and read and change the model between them, also inside a web service. See [Drive a Run from Python](../time-and-pacing/drive-a-run.md).

To send the records to Kafka, a database or files, see [Choose a Sink (Egress)](egress.md).

To test other systems with these records, start at [Test Your Systems](../../testing/index.md). A sink can make some records late, double or broken: see [Delivery Fault Settings](delivery-faults.md). [Decisions by Other Programs](../tasks-and-processes/decisions.md) lets another program decide for the shop.

---

## Three Threads

A thread is a part of a program that works beside the others. A run has three, so a slow database does not stop the shop at once:

![The ingress thread puts parameter changes on a queue that the ingress monitor applies to the registry; the SimPy thread buffers records and hands full batches to a queue per egress, which the egress thread writes to the sinks](../../assets/diagrams/runtime-threads.png)

- **Simulation:** runs the shop, and puts its records into a buffer.
- **Egress:** takes full buffers and writes them to Kafka, files or a database. When it falls far behind, the simulation waits for it, as [Backpressure and Failures](egress.md#backpressure-and-failures) explains.
- **Ingress:** listens for changes and puts them into a queue. The simulation looks there ten times in each simulated second.
