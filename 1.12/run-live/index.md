# Run Live

A live run keeps pace with real time, and its parameters can change while it runs: at set times, from Python code, or from a file, Kafka, Redis or PostgreSQL.

______________________________________________________________________

## Pages

| You want to                                                          | Read                                                                                                                                |
| -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| run in real time, or faster                                          | [Speed and Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/index.md)                                           |
| write last month at full speed, and then go on live                  | [Go Live](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/#go-live)                                                    |
| change a capacity, a rate or a service time from your code           | [Change Values Live](https://jaehyeon.me/desflow/latest/run-live/change-values-live/index.md)                                       |
| let a file, Kafka, Redis or PostgreSQL change values                 | [Receive Messages (Ingress)](https://jaehyeon.me/desflow/latest/run-live/receive-messages/index.md)                                 |
| start an order for each message of Kafka or Redis                    | [Messages That Start Orders](https://jaehyeon.me/desflow/latest/run-live/receive-messages/#messages-that-start-orders)              |
| read changes from a system that desflow has no source for            | [Write an Ingress](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/custom-connectors/#write-an-ingress) |
| let another program, such as a machine learning model, choose values | [Use an Outside Model](https://jaehyeon.me/desflow/latest/run-live/use-an-outside-model/index.md)                                   |

Pages of other sections that a live run often needs:

- [Dates and time zone](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/#logical-start-time) of the records.
- [Scenarios and Incidents](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/scenarios-and-incidents/index.md) change values at set times or at random.
- [Run Inside a Web Service](https://jaehyeon.me/desflow/latest/build-a-model/time-and-run-control/drive-a-run-from-python/#run-inside-a-web-service) runs the model in segments and reads it between them.
- [External Decisions](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/external-decisions/index.md) waits for the answer of another program at each decision.
- [Choose a Sink (Egress)](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/choose-a-sink/index.md) sends the records to Kafka, a database or files. A slow sink slows the run down.
