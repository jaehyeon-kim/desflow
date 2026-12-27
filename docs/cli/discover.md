# desflow discover

Writes a model from the event log of a real process. It needs the `fit` extra: `uv tool install "desflow[fit]"`, or `pip install "desflow[fit]"`. [Build a Model from a Log](../how-to/analysis/build-from-a-log.md) works through a large log. This small one holds four orders, saved as `packing.csv`:

```csv title="docs/snippets/guides/packing.csv"
order,step,ready,begin,finish,who
1,Pick,2026-03-02T09:02:00,2026-03-02T09:02:00,2026-03-02T09:08:00,Ann
1,Pack,2026-03-02T09:08:00,2026-03-02T09:08:00,2026-03-02T09:55:00,Bob
2,Pick,2026-03-02T09:20:00,2026-03-02T09:20:00,2026-03-02T09:24:00,Ann
2,Pack,2026-03-02T09:24:00,2026-03-02T09:55:00,2026-03-02T10:31:00,Bob
3,Pick,2026-03-02T10:05:00,2026-03-02T10:05:00,2026-03-02T10:13:00,Ann
3,Pack,2026-03-02T10:13:00,2026-03-02T10:31:00,2026-03-02T11:24:00,Bob
4,Pick,2026-03-02T11:40:00,2026-03-02T11:40:00,2026-03-02T11:45:00,Ann
4,Pack,2026-03-02T11:45:00,2026-03-02T11:45:00,2026-03-02T12:20:00,Bob
```

The options from `--case` to `--resource` name the columns, and `--timezone` is the zone of the times. `--out` is the blueprint, and `--report` says what was found:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --out packing.yaml --report packing.md
```

It writes YAML, whichever form you work in. To go on in Python, load the file with `SimulationContext.from_yaml("packing.yaml")`. A low-level script cannot load it, so copy the numbers from the report.

## Change What It Does

`--noise` and `--overlap` change how the order of the steps is found. `--no-payloads` leaves out the other columns of the log. `--no-run` skips the test run at the end, and `--force` writes over files that exist:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --noise 0.1 --overlap 0.2 --no-payloads --no-run --out packing.yaml --force
```

With `--blueprint`, your own model stays as it is and only its numbers are measured. `--task` says which task an activity is:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --blueprint packing.yaml --task Pack=pack --out measured.yaml
```

## Let the Log Choose the Settings

`--tune` tries several settings and keeps the best, scored on cases it has not seen. It needs at least 200 cases, so this uses the log of [Build a Model from a Log](../how-to/analysis/build-from-a-log.md#full-files):

```bash
desflow run packing_line.yaml
desflow discover packing_log --tune --runs 20 --workers 2 --out found.yaml --report found.md
```

## Workers and Open Work

`--workers-differ` gives each worker a speed, hours and skills of its own. `--open-at` starts the model with the cases that were open at that time, and the report gives the expected end of each:

```bash
desflow discover packing_log --workers-differ --no-run --out workers.yaml --report workers.md
desflow discover packing_log --open-at 2026-03-09T10:00 --out open.yaml --report open.md
```

## Logs with Several Kinds of Object

In a log in the OCEL 2.0 format, `--object` names the kind that is a case. In [`orders.jsonocel`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/guides/orders.jsonocel), each order has one to three items:

```bash
desflow discover orders.jsonocel --object order --no-run --out by_order.yaml --report by_order.md
desflow run by_order.yaml --stdout > by_order.jsonl
desflow compare orders.jsonocel by_order.jsonl --object order
```

A log can also be in cloud storage, PostgreSQL, Iceberg or Kafka, as [Log Sources](../user-guide/model-parts/log-sources.md#databases-tables-and-topics) shows. [Discover Models and Compare Logs](../user-guide/model-parts/event-logs.md) describes the rest.

## Help

<!-- help: desflow discover -->
