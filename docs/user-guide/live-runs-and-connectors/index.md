# Run Live

A live run keeps pace with the clock, and you can change it while it goes: take a packer away, or let a Kafka topic send the changes.

---

## What You Can Do

- **Set the dates and the speed.** Choose the start date and the time zone of the records. Run in real time or faster, or write last month at full speed and then go live. See [Dates and Speed of a Run](../time-and-pacing/clocks-and-pacing.md).
- **Change the shop while it runs.** Fewer packers, more orders, slower machines: every number has an address, called its path. See [Change Values During a Run](live-parameters.md).
- **Let something happen on purpose.** The price goes up at noon, or a payment service fails at random. See [Scenarios and Random Incidents](scenarios.md).
- **Listen to the outside.** A file, Kafka, Redis or PostgreSQL can change values, and [messages can start orders](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message). See [Change Values from Outside](ingress.md). [Use an Outside Model](outside-models.md) shows each visitor the products that another program chooses.
- **Let your own program drive it.** Stop, look, change and go on, also inside a web service. See [Drive a Run from Python](../time-and-pacing/drive-a-run.md).

To send the records to Kafka, a database or files, see [Choose a Sink (Egress)](egress.md).

Do you want to test other systems with these records? Start at [Test Your Systems](../../testing/index.md). A sink can make some records late, double or broken: see [Delivery Fault Settings](delivery-faults.md). [Decisions by Other Programs](../tasks-and-processes/decisions.md) lets another program decide for the shop.

---

## Three Threads

A thread is a part of a program that works beside the others. A run has three, so a slow database does not stop the shop at once:

![The ingress thread puts parameter changes on a queue that the ingress monitor applies to the registry; the SimPy thread buffers records and hands full batches to a queue per egress, which the egress thread writes to the sinks](../../assets/diagrams/runtime-threads.png)

- **Simulation:** runs the shop, and puts its records into a buffer.
- **Egress:** takes full buffers and writes them to Kafka, files or a database. When it falls far behind, the simulation waits for it, as [When a Sink Is Slow or Breaks](egress.md#when-a-sink-is-slow-or-breaks) explains.
- **Ingress:** listens for changes and puts them into a queue. The simulation looks there ten times in each simulated second.
