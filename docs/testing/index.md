# Test Your Systems

desflow tests a system outside the model: a data pipeline, an alert, a detector or an AI agent. The simulation plants a fault, such as late records or slow packing, and writes down what it planted and when. The answer of the system is then compared with this record, which real data seldom has.

For finished models and data sets to copy, see [Examples](../gallery/index.md).

---

## Test Types

| You want to test | What desflow does | Read |
|---|---|---|
| a data pipeline | sends the records to two places, one of them with some records late, twice or missing | [Test a Data Pipeline](../how-to/analysis/test-on-faulty-records.md) |
| an alert or a detector | plants a problem at a known time, such as a rush of orders, and writes the time down | [Test an Alert](../how-to/analysis/test-a-pipeline.md) |
| an AI agent | hides a fault in a simulation on the server, lets the agent look and act, and scores its answer | [Test an AI Agent](../server/test-an-agent.md), or [train one](../server/openenv.md) |

[Test on Every Code Change](run-in-ci.md) runs the comparison before a change is merged. [Delivery Fault Settings](../user-guide/live-runs-and-connectors/delivery-faults.md) lists every fault that a sink can make.

Two related pages are in other sections. To test a machine learning model, take data in which the right answers are marked, such as [Training and Test Data](../gallery/data-generation/training-and-test-data.md). To connect a program that makes decisions in the model, such as a recommender, see [Decisions by Other Programs](../user-guide/tasks-and-processes/decisions.md).

---

## Fault Types

- **Faults in the delivery.** The process runs normally, but its records arrive late or twice. A correct pipeline still gives the right totals.
- **Faults in the process.** The records arrive in order, but a part of the process has changed, such as slower packing. A correct detector or agent reports the change and when it began.

To test the model itself, and not a system that reads its records, see [Test a Model](../how-to/analysis/test-a-model.md). To notice any change of the records that it makes, see [Test Records without Kafka](run-in-ci.md#test-records-without-kafka).
