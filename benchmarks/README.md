# Benchmarks

The figures of the [Speed Figures page](https://jaehyeon.me/desflow/latest/reference/performance/speed-figures/) come from one command. It needs [uv](https://docs.astral.sh/uv/), Docker, and a JDK of version 17 or later for Kafka's own tool. Stop your containers and close other programs first, because they slow a run down. **The command first removes the containers of the odctl profiles `kafka-lite`, `postgres` and `valkey` with all their data**, and does so again at its end:

```bash
bash benchmarks/run.sh
```

It measures the statistics, starts new and empty services with `odctl up kafka-lite postgres valkey`, measures every program with Kafka, the split and the other sinks, and removes the services. It prints the tables and the seconds of every round, and keeps them in `benchmarks/results.md`. `bash benchmarks/run.sh 1` is a trial with one round, which it keeps in `benchmarks/results-trial.md`.

Then copy the tables to the page Speed Figures, with the version, the date, the rounds and the computer.

## Measure One Part

| Command | Measures |
|---|---|
| `python benchmarks/sinks.py kafka kafka-avro` | one run with Kafka, in JSON and Avro |
| `python benchmarks/sinks.py parquet none` | one or more sinks. Without a name, every row of Other Sinks |
| `python benchmarks/sinks.py kafka-protobuf kafka-json-schema` | the two other formats of a schema registry, which only desflow is measured with |
| `python benchmarks/sinks.py kafka+parquet` | several sinks in one run |
| `python benchmarks/sinks.py none --stats basic` | a level of the statistics |
| `python benchmarks/kafka_clients.py` | Kafka without a model: the Python client in JSON and Avro, and Kafka's `kafka-producer-perf-test` in JSON |
| `python benchmarks/split.py` | the split with Kafka: runs that share nothing, in JSON and Avro, and runs that share data, in the three forms and with several windows |
| `python benchmarks/split.py --store redis://user:password@127.0.0.1:6379/0` | the same, and the split whose runs pass their changes through Redis |

Put `uv run --all-extras` in front of each. `--rounds` sets how often each form runs. The sinks `kafka`, `kafka-avro`, `postgres` and `redis` need their service: start it with odctl first. Redis needs more memory than odctl gives it: `docker update --memory 8g --memory-swap 8g valkey`. `split.py` and `kafka_clients.py` need `odctl up kafka-lite`, and `kafka_clients.py` also the JDK. For other services, set `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL`, `POSTGRES_URL` or `REDIS_URL`. Use services for tests, because the script empties its topics, tables and streams.

## Same Work in Each Kafka Row

Every program sends the records of the same shop from this computer to the same Kafka, with the same producer settings, and encodes each record while it sends:

| Program | Records | Encodes | Way to the producer |
|---|---|---|---|
| `kafka-producer-perf-test` | from memory | JSON | in one Java program |
| Python client | from memory | JSON, Avro | a queue and a second process |
| SimPy + client | from its simulation | JSON, Avro | a queue and a second process |
| Low-level, Builder, YAML | from their simulation | JSON, Avro | a queue and a second process |

- **Producer settings:** lz4 at level 3, a wait of 10 ms, batches of 131,072 bytes, `acks=1`, one batch at a time, and a topic with one partition and one replica.
- **Python client:** it is the program of SimPy + client without the simulation, so the difference between the two rows is the simulation.
- **`kafka-producer-perf-test`:** by itself, the tool sends finished bytes. `EncodeRecords.java` is a producer interceptor that it loads: it takes the next record, encodes it as JSON and adds its key. The tool has no Avro row, because Kafka comes without a library for Avro.
- **Split:** `split.py` runs the YAML model of this shop with 4 and 8 runs, which write to one topic. Each run has its own packers and shippers, and its own process that sends.
- **Speed:** each program sends a short and a long run, of the same two lengths in every row. The speed is the difference in records divided by the difference in seconds, so the time to start does not count.

The rows of the other sinks have the same two lengths. The runs without a sink, with the statistics and with OpenTelemetry are shorter, and those with a request for each record are the shortest. OpenTelemetry has only Builder and YAML, because a low-level model sends no traces.

## Why Rows Differ

The figures are processor time for one record, measured on the same computer. A cause that was not measured is named as such:

- **Avro:** the process that sends is the limit. It takes 5.10 µs a record in desflow and 4.61 µs in the SimPy program. Of the difference, building the message takes 0.30 µs, looking for reserved keys 0.08 µs, and the check with the schema of the registry 0.06 µs. desflow builds each message on its own, so that a bad record costs only itself.
- **Several sinks:** one more step gives each record to every sink, which takes about 0.16 µs a record. The SimPy program gives the same batch to every client.
- **Builder and YAML beside Low-level:** with Kafka they execute 1 to 8 percent fewer instructions for a record than Low-level, and each instruction takes 2 to 12 percent longer. So they do no extra work. The records, the sinks, the garbage collector and the Parquet writer were measured and are not the cause. The likely cause, which was not measured, is that one general loop runs every model, and the processor predicts its next step less well than in a function written for one model.
- **Split:** programs that work at the same time share the memory and the power of the processor. At the end of each window the runs exchange their changes and wait for the slowest one, so a short window costs more. An exchange through Redis takes longer than one between the processes of one command. `desflow profile <file> --split 8` shows the seconds of each cause.
- **desflow beside SimPy + client:** desflow draws up to 256 random numbers at once, and the SimPy program one at a time. desflow also reuses the text of a timestamp within an hour, and the SimPy program writes each one anew.

## Parts of One Run

`throughput.py` runs one low-level workload, 5,000 simulation seconds of 10 orders a second, at `factor: 0` with a fixed seed, and gives the median of seven runs. Each line changes one thing, so the effect of a change is the ratio of two lines. These are from an arm64 Mac (macOS 26) with Python 3.12.13. "Run" is `env.run()` alone, and "total" adds the teardown, which waits until every sink has taken every batch:

| Configuration | Run, seconds | Total, seconds | Records |
|---|---|---|---|
| core only, nothing published | 0.248 | 0.248 | 0 |
| as shipped, counting sink | 0.531 | 1.138 | 157,771 |
| as shipped, with `gc.freeze()` after setup | 0.485 | 1.092 | 157,771 |
| `ConsoleEgress`, to `/dev/null` | 0.648 | 1.251 | 157,771 |

- **Console:** in the total, which covers the run and the teardown, logging a batch with one call takes 0.11 seconds more than a counting sink. A terminal is slower than `/dev/null`, so a run that prints to one costs more than this.
- **Teardown:** about 0.6 seconds of every total is the teardown. Once the queues are empty, it waits half a second for a file sink to close its last file, so a short run spends most of its time there.

The table below shows where the time of the run "as shipped" goes. It comes from a sampling profile: a thread reads the main thread's stack every 0.2 milliseconds, as py-spy does from outside the process (py-spy needs root on macOS):

| Part | Share of the run |
|---|---|
| SimPy's scheduler | 28 percent |
| publishing a record: the value made JSON-safe | 18 percent |
| publishing a record: building it, its timestamp, buffering and flushing | 21 percent |
| resource request and release | 14 percent |
| drawing samples | 9 percent |
| SimPy events and processes | 8 percent |
| the model's own generators and the rest | 3 percent |

A draw through `Sampler.sample` costs about 360 nanoseconds, against 200 for numpy's `Generator.normal` alone. A request granted and released costs about 1,760 nanoseconds, and a timeout about 260.

**Python versions.** The run "as shipped" takes 0.517 seconds on Python 3.11.15, 0.531 on 3.12.13, 0.492 on 3.13.14 and 0.556 on 3.14.6. No version is more than 13 percent faster than another.

**PyPy.** desflow does not install on PyPy, because orjson, which it depends on, does not support PyPy. With the other dependencies installed by hand, the run "as shipped" took 0.851 seconds on PyPy 3.11.15, 1.6 times slower than CPython 3.12. Drawing samples, which goes through numpy, took 23 percent of a short profile (96 samples), against 9 percent on CPython.

Run `uv run --all-extras python benchmarks/throughput.py configs` to measure your machine, and `micro`, `profile` or `sinks` for the other parts.
