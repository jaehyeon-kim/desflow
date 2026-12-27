# desflow compare

Measures how far one event log is from another. A distance of 0 means equal. It needs the `fit` extra. Use it to see how close a model from [desflow discover](discover.md) comes to the log it was made from, because the records of a run are a log too:

```bash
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

The second log can come from a model of any form. A Python model prints the same records as `desflow run --stdout` with `ConsoleEgress(format="json")`, so `python shop.py > shop.jsonl` writes a log of the [builder shop](index.md#shop-of-these-pages).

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
