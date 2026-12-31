# Large runs on several cores

One run uses one processor core. Set `factor: 0`, write large batches to files, and time one run before you use more cores. `desflow profile <file> --until '10 days'` shows the steps of a run, the slowest first, with the time a record of each and the functions that take it. Its last lines name the slowest step and what to change. Add `--sinks` when the model has sinks: it writes the records and shows each sink as a step of its own.

A low-level model is faster when it draws with `sampler.sample(env.registry.get_config(path))` from a registered distribution, which draws in blocks, and not from a NumPy generator. It changes a number with `env.registry.update(path, value)`, unless it reads the report that `change` returns.

## Choose how to split

| The runs share | Do this |
| --- | --- |
| Nothing, or fixed data | Start separate runs, each with its own keys and `--seed`. They can write to the same folder |
| Data that several runs change, such as a customer's status or a stock | `run.split`, below |
| Workers or a queue | Keep everything that waits for them in one run, such as one warehouse for each run, or name them in `own` when each run may have its own |

Wrong: separate runs that read a status from Redis or a file while another run changes it. With `factor: 0` one run is at day 20 while another is at day 3.

## Split a model whose data changes

```yaml
run:
  until: 30 days
  split:
    runs: 4                      # at most the number of cores
    window: 1 hour               # how late a change of another run may arrive
    share: [tasks.review]        # rows or a variable: the newest change holds
    add: [variables.stock]       # numbers: the changes of all runs are added up
    own: [resources.packers]     # each run has its own; an arrival here starts whole in each
```

- `window` has no default, because the model must allow the delay. Ask the user how late a change may be seen, and say in the reply which delay the model has. A longer window is faster, up to a point: on the shop of the docs, with one record a second, 8 runs are slower than one with a window of a minute, and a day is no faster than an hour.
- A number in `add` that a record shows, such as the seats left, is what its own run knows. Two records can show the same number, and the runs together can go below a limit such as 0 before each knows of the others. Say so in the reply, with the window. A total is right after each window.
- desflow divides the arrivals and keeps keys, ids and sequences unique. A name that needs a rule and has none is refused with a message that says which lists it can go into.
- `desflow run model.yaml` starts all the runs. `--split 1` runs the model as one, and `--split` and `--window` change the file's values.
- The same seed, number of runs and window give the same records. Another number of runs gives other records, so compare totals and rates with one run, not single records.
- Refused: `factor` above 0, `go_live_at`, an ingress, a `stream` arrival, a `stop` condition, `segments`, and a sink that drops and creates its topic or table.
- For many keys, such as customers, keep the data in the rows of a task and read it with `lookup` and `latest_by`. A variable suits a few values.
- `desflow profile model.yaml --split 4` shows in seconds what keeps the split from a perfect quarter: the start, the programs at once, the exchange, and the waits for the slowest run. A long wait asks for a longer window. A large start asks for a longer period or no split. `--store <Redis URL>` measures the exchange through Redis, as between computers. It runs the model several times and writes to no sink unless `--sinks` is given.
- On several computers, each part runs `desflow run model.yaml --split 2 --part 1 --job <name>`, with the Redis address in `DESFLOW_SPLIT_STORE`. It needs the `redis` extra.

In the Builder: `app.split(runs=4, window="1 hour", share=["tasks.review"], add=["variables.stock"])`, with the whole model at the top level of the file and only `app.run()` under `if __name__ == "__main__":`. A function given to `add_process`, or under `processes` in YAML, runs in every run, so it divides its work with `part()`.

In Low-level: `LowLevelModel(shop, sim_id="Shop", split=Split(runs=4, window="1 hour", add=["variables.stock"]))`. The function divides its processes with `index, runs = part()`, and changes shared data with `env.registry.update(path, value)`. A Python dictionary of the file is not shared.
