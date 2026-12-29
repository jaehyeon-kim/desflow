# Test Your Systems

desflow tests a system outside the model: a data pipeline, an alert, a detector or an AI agent. The simulation plants a fault, such as late records or slow packing, and writes down what it planted and when. The answer of the system is then compared with this record, which real data seldom has.

For finished models and data sets to copy, see [Examples](../examples/index.md).

---

## Test Types

| You want to test | What desflow does | Read |
|---|---|---|
| a data pipeline | sends the records to two places, one of them with some records late, twice or missing | [Data Pipeline Tests](test-a-data-pipeline.md) |
| an alert or a detector | plants a problem at a known time, such as a rush of orders, and writes the time down | [Alert Tests](test-an-alert.md) |
| an AI agent | hides a fault in a simulation on the server, lets the agent look and act, and scores its answer | [AI Agent Tests](test-an-ai-agent.md) |
| an AI agent, while you train it | gives the agent a reward for each attempt to find and repair a fault | [AI Agent Training](openenv-environment.md) |

[Delivery Faults](all-delivery-faults.md) lists every fault that a sink can make.

Two related pages are in other sections. To test a machine learning model, take data in which the right answers are marked, such as [Training and Test Data](../examples/ready-made-data-sets/training-and-test-data.md). To connect a program that makes decisions in the model, such as a recommender, see [External Decisions](../build-a-model/custom-logic-in-code/external-decisions.md).

---

## Fault Types

- **Faults in the delivery.** The process runs normally, but its records arrive late or twice. A correct pipeline still gives the right totals.
- **Faults in the process.** The records arrive in order, but a part of the process has changed, such as slower packing. A correct detector or agent reports the change and when it began.

To test the model itself, and not a system that reads its records, see [Test a Model](../run-a-study/check-the-model/test-a-model.md). To notice any change of the records that it makes, see [Test All Records](../run-a-study/check-the-model/test-a-model.md#test-all-records).
