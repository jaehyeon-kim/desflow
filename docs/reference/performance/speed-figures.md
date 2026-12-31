# Speed Figures

This page shows how many records a second desflow makes and writes, with Kafka, with each other sink, with the built-in statistics and with several runs. [Tune Performance](../../generate-and-send-data/size-and-speed/tune-performance.md) shows how to make a run faster, and [Read a Profile](read-a-profile.md) how to find its slowest step.

**Measurement:** desflow 1.13.0 on an Apple silicon Mac with Python 3.12.13, on 31 December 2026 and 1 January 2027. Each figure is the fastest of 15 rounds for the statistics and of 5 rounds for the other tables. Every row with Kafka has the same settings, with lz4 at level 3. All services run on the same computer.

All figures are records a second. The time to start a run does not count.

---

## Kafka

Every program sends the records of the same shop, which packs each order and ships most of them. The shop is written in [YAML](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/performance_shop.yaml), [Builder](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/performance_shop_builder.py) and [Low-level](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/performance_shop_low_level.py). SimPy + client is the same shop in SimPy alone, with the same Python client:

| Program | JSON | Avro |
|---|---|---|
| Kafka's tool `kafka-producer-perf-test` | 876,152 | - |
| Python client | 603,368 | 212,698 |
| SimPy + client | 417,796 | 211,654 |
| Low-level | 488,496 | 190,407 |
| Builder | 465,468 | 195,458 |
| YAML | 467,843 | 192,733 |
| YAML, split into 4 runs | 1,332,936 | 658,575 |
| YAML, split into 8 runs | 2,184,926 | 1,159,608 |

- **Without a simulation:** Kafka's tool and the Python client take the records from memory and encode each one while they send it. The tool is a Java program, and it has no Avro row because Kafka comes without a library for Avro.
- **Split:** each run has its own packers and shippers, and the runs share nothing.
- **Other formats:** Protobuf and JSON Schema are almost twice as fast as Avro. The benchmark measures them too.

---

## Other Sinks

The same shop as one run. SimPy + client writes with the Python client of each sink:

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| None, the records are only counted | 491,487 | 569,657 | 558,631 | 571,604 |
| PostgreSQL | 410,981 | 436,198 | 406,182 | 424,494 |
| Redis | 405,832 | 428,001 | 417,671 | 421,715 |
| HTTP, a batch in each request | 265,858 | 345,096 | 332,248 | 339,106 |
| HTTP, one record in each request | 2,888 | 3,079 | 3,074 | 3,033 |
| Iceberg | 294,574 | 326,715 | 321,687 | 325,798 |
| Parquet | 362,587 | 404,020 | 392,997 | 394,216 |
| JSON Lines | 323,015 | 364,191 | 357,476 | 359,403 |
| Console | 416,343 | 495,814 | 477,450 | 489,070 |
| OpenTelemetry | - | - | 53,265 | 49,378 |
| Kafka and PostgreSQL | 340,455 | 326,020 | 307,372 | 307,982 |
| Kafka and Parquet | 305,851 | 330,396 | 317,143 | 309,740 |
| PostgreSQL, Redis and JSON Lines | 252,106 | 260,144 | 242,767 | 243,649 |
| Kafka, PostgreSQL, Redis, HTTP and Parquet | 170,462 | 189,994 | 177,416 | 180,355 |

OpenTelemetry has figures for Builder and YAML only, because a low-level model sends no traces.

---

## Cost of the Statistics

The same shop without a sink, at each [level of the statistics](../../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level). This is a measurement of its own, so its first row differs a little from the row without a sink above:

| Level | Low-level | Builder | YAML |
|---|---|---|---|
| `none` | 588,852 | 558,631 | 577,730 |
| `minimal` | 484,723 | 460,423 | 474,236 |
| `basic` | 351,157 | 339,881 | 346,274 |
| `typical` | 313,360 | 310,897 | 315,007 |
| `all` | 236,990 | 231,419 | 233,327 |

---

## Runs That Share Data

This is another shop, whose runs share the status of each customer and one stock. It writes JSON to Kafka. As one run in YAML it makes 297,597 records a second. The speed of a [split](../../generate-and-send-data/size-and-speed/runs-that-share-data.md) depends on the window, which is the simulated time between two exchanges:

| Window | Exchange | 4 runs | 8 runs |
|---|---|---|---|
| 1 minute | internal | 372,830 | 260,052 |
| 10 minutes | internal | 744,964 | 829,259 |
| 1 hour | internal | 842,850 | 1,166,748 |
| 1 day | internal | 855,912 | 1,160,579 |
| 1 hour | Redis | 766,413 | 801,966 |

The internal exchange goes from process to process on one computer. Redis is for runs on several computers. Here all runs were on one, so the row shows what the exchange through Redis costs. [Choose the Window](../../generate-and-send-data/size-and-speed/runs-that-share-data.md#choose-the-window) helps to set it.

---

## Why Some Rows Are Slower

- **Avro:** the process that sends the records sets the speed. It takes 5.10 µs a record in desflow and 4.61 µs in the SimPy program. desflow looks for reserved keys, checks the record with the schema of the registry, and builds each message so that a bad record costs only itself.
- **Several sinks:** desflow gives every record to each sink separately. The SimPy program gives the same batch to every client.
- **Builder and YAML beside Low-level:** they run every model with one general loop, and a low-level model has functions written for it alone. The difference is at most 7%, so choose the form that you like to write.
- **8 runs are not 8 times as fast as one:** programs that work at the same time share the memory and the power of the processor. At the end of each window the runs also exchange their changes and wait for the slowest one. [`desflow profile --split`](read-a-profile.md#profile-a-split) shows the time of each cause for a model.

In most rows desflow is faster than SimPy + client, for two reasons. It draws up to 256 [random numbers](../../generate-and-send-data/size-and-speed/tune-performance.md#random-numbers) at once, and it reuses the text of a timestamp within an hour.

---

## Run the Benchmark

One command measures every figure of this page, in a clone of the repository:

```bash
bash benchmarks/run.sh
```

The [README of the folder](https://github.com/jaehyeon-kim/desflow/blob/main/benchmarks/README.md) says what the command needs, which data it removes and how each row is measured. [results.md](https://github.com/jaehyeon-kim/desflow/blob/main/benchmarks/results.md) has the seconds of every round.
