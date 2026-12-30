# Build from Your Data

Records of the real process can give you a whole model, or one part of a model that you write. What you recorded decides:

- **You recorded every step of each order: use the log.** desflow finds the steps, their order, the times and the workers in it, and writes the whole model. This is process mining. See [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md).
- **You recorded only one thing, or you have a model already: use it as an input.** You write the model, because you know the steps. The data fills in one part of it:
  - how long a step takes, or how often orders come: [Fit a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md);
  - when the orders of certain days came: [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md).

______________________________________________________________________

## One Shop, Three Ways

The pages of this section use the same shop, a packing line. A picker fetches each order from the shelves. Three packers sort it, pack it and check it, and the picker sends it off. Its log holds ten days:

```text
order,step,started,ended,worker
orders-7,Pick,00:14:10,00:16:30,pickers
orders-7,Sort,00:22:25,00:27:03,packers
orders-7,Pack,00:51:55,01:03:42,packers
orders-7,Check,01:31:21,01:32:31,packers
```

|                     | Discover a model                                         | Fit a distribution                                        | Replay recorded arrivals                                         |
| ------------------- | -------------------------------------------------------- | --------------------------------------------------------- | ---------------------------------------------------------------- |
| **The data**        | the whole log                                            | one column of it: how long each packing took              | two columns of it: which order came, and when                    |
| **The question**    | How does this line work, and what if it had two packers? | My model has a step for packing. Which time do I give it? | What would have happened in these ten days with two packers?     |
| **You get**         | the whole model, and a report                            | `lognormal`, 901 seconds on average                       | your model, with the 1,462 orders of the log at their real times |
| **You write**       | nothing, but you check the report                        | the rest of the model                                     | the rest of the model                                            |
| **Orders in a run** | random, like those in the log                            | random, like those in the log                             | those of the log, the same in every run                          |

______________________________________________________________________

## When to Use Which

| Your case                                                                                                 | Use                                                                                                                                            |
| --------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| A system records each step, such as an order system or a ticket desk, and you want a model of the process | [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md)                            |
| You do not know exactly how the process runs                                                              | [Discover a Model](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/index.md)                            |
| You have a model, and a log can supply all its numbers                                                    | [Measure a Model You Wrote](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/discover-a-model/#measure-a-model-you-wrote) |
| Nobody records the steps, but somebody has timed one of them                                              | [Fit a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md)                        |
| You have only a list of the times at which orders came, and ask about days like these                     | [Fit a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/fit-a-distribution/index.md)                        |
| You have the same list, and ask about exactly these days                                                  | [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md)            |
| You want to check your model against days that you have measured                                          | [Replay Recorded Arrivals](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/index.md)            |

**Without data of the process,** start with a distribution from [Arrivals and Services](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/index.md). A few sample records or a schema say what the data looks like, and not how the process runs: [Records from Sample or Schema](https://jaehyeon.me/desflow/latest/generate-and-send-data/fields-and-values/records-from-sample-or-schema/index.md) makes records like them.

______________________________________________________________________

## Where the Data Can Be

|                    | Files                               | Cloud storage              | Databases and topics       |
| ------------------ | ----------------------------------- | -------------------------- | -------------------------- |
| `desflow discover` | CSV, Parquet, JSON Lines, XES, OCEL | S3, Google Cloud, Azure    | PostgreSQL, Iceberg, Kafka |
| `desflow fit`      | CSV. In Python, any list of numbers |                            |                            |
| `replay`           | CSV, Parquet                        | S3 and other object stores | PostgreSQL                 |

[Log Sources and Formats](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/log-sources-and-formats/index.md) shows the settings for a log, and [Read the Rows from Storage or a Database](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/replay-recorded-arrivals/#read-the-rows-from-storage-or-a-database) those for a replay.
