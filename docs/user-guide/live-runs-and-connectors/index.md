# Live Runs and Connectors

So far the shop lives inside one program. This section connects it to the world: records go out to Kafka or a database, orders come in from a topic, and somebody turns a knob while it runs.

---

## Four Things You Can Do

- **Send the records somewhere.** A **sink** writes them to Kafka, PostgreSQL, files and more. See [Egress](egress.md).
- **Change the shop while it runs.** Fewer packers, more orders, slower machines: every number has an address, called its path. See [Change Values During a Run](live-parameters.md).
- **Let something happen on purpose.** The price goes up at noon, or a payment service fails at random. See [Scenarios and Incidents](scenarios.md).
- **Listen to the outside.** A file, Kafka, Redis or PostgreSQL can change values, and [messages can start orders](../model-parts/arrivals-from-data.md#start-an-entity-from-each-message). See [Ingress](ingress.md).

Two more pages help when you test other systems with these records. [Delivery Faults](delivery-faults.md) makes some records late, double or broken. [Decisions](../tasks-and-processes/decisions.md) lets another program decide for the shop.

---

## One Run, Three Workers

The model, the listening and the writing each have a thread of their own, so a slow database does not stop the shop at once. Changes from outside are looked at ten times in each simulated second. Records are collected and written in batches. [How desflow Works](../how-desflow-works.md#threads-and-queues) shows this in a picture.
