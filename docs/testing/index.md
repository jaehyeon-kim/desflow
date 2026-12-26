# Test Your Systems

Does your pipeline cope with late records? Does your alert fire when something breaks? Does your AI agent find the cause? With real data you often cannot tell, because nobody wrote down what really happened. A simulation knows, because it planted the fault itself. So you can compare the answer of your system with the truth.

These pages are for a system that you built. For finished models and data sets to copy, see [Examples](../gallery/index.md).

---

## Find Your Test

| You want to test | What desflow does | Read |
|---|---|---|
| a data pipeline | sends the records to two places, one of them with some records late, twice or missing | [Test a Data Pipeline](../how-to/analysis/test-on-faulty-records.md) |
| an alert or a detector | plants a problem at a known time, such as a rush of orders, and writes the time down | [Test an Alert](../how-to/analysis/test-a-pipeline.md) |
| an AI agent | hides a fault in a simulation on the server, lets the agent look and act, and scores its answer | [Test an AI Agent](../server/test-an-agent.md), or [train one](../server/openenv.md) |

You then compare the answer of your system with the truth. [Test on Every Code Change](run-in-ci.md) does it by itself, before a change is merged. [Delivery Fault Settings](../user-guide/live-runs-and-connectors/delivery-faults.md) lists every fault that a sink can make.

Two related pages are in other sections. To test a machine learning model, take data in which the right answers are marked, such as [Training and Test Data](../gallery/data-generation/training-and-test-data.md). To let your program decide for the shop, such as a recommender, see [Decisions by Other Programs](../user-guide/tasks-and-processes/decisions.md).

---

## Two Kinds of Fault

- **Faults in the delivery.** The shop runs well, but its records arrive late or twice. A good pipeline still gives the right totals.
- **Faults in the shop.** The records arrive well, but packing has become slow. A good detector or agent says so, and says when it began.

To test the model itself, and not a system that reads its records, see [Test a Model](../how-to/analysis/test-a-model.md). To notice any change of the records that it makes, see [Test Records without Kafka](run-in-ci.md#test-records-without-kafka).
