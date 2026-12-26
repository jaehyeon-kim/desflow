# Test Your Systems

Does your pipeline cope with late records? Does your alert fire when something breaks? Does your AI agent find the cause? With real data you often cannot tell, because nobody wrote down what really happened. A simulation knows, because it planted the fault itself. So you can compare the answer of your system with the truth.

These pages are for a system that you built. For finished models and data sets to copy, see [Examples](../gallery/index.md).

---

## Find Your Test

| You want to test | What desflow does | Read |
|---|---|---|
| a data pipeline | sends some records late, twice, damaged or not at all, and keeps the right ones in a second place | [Test a Data Pipeline](../how-to/analysis/test-on-faulty-records.md) |
| an alert, a detector or a machine learning model | changes the shop at a known time, such as a sudden rush of orders, and writes down when | [Score Alerts with True Labels](../how-to/analysis/test-a-pipeline.md) |
| an AI agent | hides a fault in a simulation on the server, lets the agent look and act, and scores its answer | [Test an AI Agent](../server/test-an-agent.md) |
| a program that makes decisions, such as a recommender | asks the program for each decision, and shows what the answers do to the queues | [Decisions by Other Programs](../user-guide/tasks-and-processes/decisions.md) |

[Delivery Faults: Late, Lost and Repeated Records](../user-guide/live-runs-and-connectors/delivery-faults.md) lists every fault that a sink can make. [Scenarios and Random Incidents](../user-guide/live-runs-and-connectors/scenarios.md) shows how to change the shop at a set time.

---

## Two Kinds of Fault

- **Faults in the delivery.** The shop runs well, but its records arrive late or twice. A good pipeline still gives the right totals.
- **Faults in the shop.** The records arrive well, but packing has become slow. A good detector or agent says so, and says when it began.

To test the model itself, and not a system that reads its records, see [Test a Model](../how-to/analysis/test-a-model.md).
