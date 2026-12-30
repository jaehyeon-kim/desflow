# Run Live

A live run keeps pace with real time, and its parameters can change while it runs: at set times, from Python code, or from a file, Kafka, Redis or PostgreSQL.

---

## Pages

| You want to | Read |
|---|---|
| run in real time, or faster | [Speed and Pacing](speed-and-pacing.md) |
| write last month at full speed, and then go on live | [Go Live](speed-and-pacing.md#go-live) |
| change a capacity, a rate or a service time from your code | [Change Values Live](change-values-live.md) |
| let a file, Kafka, Redis or PostgreSQL change values | [Receive Messages (Ingress)](receive-messages.md) |
| start an order for each message of Kafka or Redis | [Messages That Start Orders](receive-messages.md#messages-that-start-orders) |
| read changes from a system that desflow has no source for | [Write an Ingress](../generate-and-send-data/write-records-out/custom-connectors.md#write-an-ingress) |
| let another program, such as a machine learning model, choose values | [Use an Outside Model](use-an-outside-model.md) |

Pages of other sections that a live run often needs:

- [Dates and time zone](../build-a-model/time-and-run-control/index.md#logical-start-time) of the records.
- [Scenarios and Incidents](../build-a-model/when-things-happen/scenarios-and-incidents.md) change values at set times or at random.
- [Run Inside a Web Service](../build-a-model/time-and-run-control/drive-a-run-from-python.md#run-inside-a-web-service) runs the model in segments and reads it between them.
- [External Decisions](../build-a-model/custom-logic-in-code/external-decisions.md) waits for the answer of another program at each decision.
- [Choose a Sink (Egress)](../generate-and-send-data/write-records-out/choose-a-sink.md) sends the records to Kafka, a database or files. A slow sink slows the run down.
