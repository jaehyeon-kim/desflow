# desflow compare

Measures how far one event log is from another. A distance of 0 means equal. It needs the `fit` extra. Use it to see how close a model from [desflow discover](discover.md) comes to the log it was made from, because the records of a run are a log too. The first command makes that model:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --out packing.yaml --force
desflow run packing.yaml --stdout > packing.jsonl
desflow compare packing.csv packing.jsonl --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney
```

<!-- records: cli-compare -->
```text
log: 4 cases, 36.5 a day
simulated: 4 cases, 43 a day

measure               distance  noise  unit
order                        0      0  0 to 1
arrival_gaps              9.72     77  min
arrivals_by_hour         0.667         cases an hour
cycle_time                 6.7   10.5  min
resource_use      not compared         the logs name different resources; give the pools of the workers
```

The second log can come from a model of any form. A Python model prints the same records as `desflow run --stdout` with `ConsoleEgress(format="json")`, so `python shop.py > shop.jsonl` writes a log of the [builder shop](index.md#example-model).

The log names people and the model names pools, so `resource_use` is not compared. This also holds when one person works alone and the pool has their name. `--pools` gives a file that says who is in which pool:

```yaml title="docs/snippets/guides/pools.yaml"
ann: [Ann]

bob: [Bob]
```

`--ignore` leaves out an activity, and `--fields` chooses the other columns: `all` or `none`. `--json` prints the result for a script, in a shape that can change in 1.x:

```bash
desflow compare packing.csv packing.jsonl --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --pools pools.yaml --ignore Pick --fields all --json > distances.json
```

## Help

<!-- help: desflow compare -->

## Full Files

??? example "Full files"

    ```text title="docs/snippets/guides/packing.csv"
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

    ```yaml title="docs/snippets/guides/pools.yaml"
    ann: [Ann]

    bob: [Bob]
    ```
