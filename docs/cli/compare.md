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

`--ignore` leaves out an activity. `--fields all` compares every other column, and `--fields none` compares none. Without it, you see the ten that differ most. `--json` prints the result for a script, in a shape that can change in 1.x:

```bash
desflow compare packing.csv packing.jsonl --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --pools pools.yaml --ignore Pick --fields all --json > distances.json
```

## Read the Distances

Each row is one measure, and 0 means equal:

| Row | What is compared | Unit |
|---|---|---|
| `order` | the shares of each three activities in a row | 0 to 1 |
| `arrival_gaps` | the gaps between the arrivals of cases | minutes |
| `arrivals_by_hour` | the arrivals in each hour of the week | cases an hour |
| `cycle_time` | the time from a case's arrival to its last end | minutes |
| `resource_use` | the units of each pool that are busy, in each hour of the week | busy units |
| `batch_size Deliver` | the sizes of the batches of an activity that the first log does in batches, here `Deliver` | cases |
| `field Pay.amount` | the values of one field of an activity, here the amount of `Pay` | 0 to 1 |
| `field Pay.amount by tier` | the same inside each value of the field that it follows, here the tier of the customer | 0 to 1 |

**The noise gives the scale.** It compares the first half of the real log with its second half. The process differs from itself by that much, so a distance below the noise is no real difference. `arrivals_by_hour` and `resource_use` compare the hours of a week, so they have a noise only when the log is at least two weeks long. Without one, compare the distance with the size of the thing itself: 0.9 busy units is a lot for a pool of three, and little for a pool of thirty. When the noise is large, such as hours for a `cycle_time` of a day, the log is too short to tell a good model from a bad one.

A `field` row near 0 whose `by` row is large means: the values are right, but they stand in the wrong records. For example, the amounts are correct, but gold customers get those of the others.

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
