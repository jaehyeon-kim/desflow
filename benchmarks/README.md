# Benchmarks

`sinks.py` measures the records a second of one shop with each sink, in the three forms and in SimPy with the usual client of the sink. The [Performance page](https://jaehyeon.me/desflow/latest/reference/performance/) has its figures and says what it measures. Name the sinks to measure, and the level of the statistics with `--stats`:

```bash
uv run --all-extras python benchmarks/sinks.py parquet jsonl none
uv run --all-extras python benchmarks/sinks.py none --stats basic
```

The addresses of the services come from `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_URL` and `REDIS_URL`. Use services for tests, because the script empties its topics, tables and streams.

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
