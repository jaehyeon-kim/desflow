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

## One Run, Three Workers

The model, the listening and the writing each have a thread of their own, so a slow database does not stop the shop at once. Changes from outside are looked at ten times in each simulated second. Records are collected and written in batches. [How desflow Works](../how-desflow-works.md#threads-and-queues) shows this in a picture.
