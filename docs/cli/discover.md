# desflow discover

Writes a model from the event log of a real process. It needs the `fit` extra: `uv tool install "desflow[fit]"`, or `pip install "desflow[fit]"`. [Example: Packing Line](../build-a-model/build-from-your-data/packing-line.md) works through a large log. This small one holds four orders, saved as `packing.csv`:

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

## Discovery Settings

`--noise` and `--overlap` change how the order of the steps is found. `--no-payloads` leaves out the other columns of the log. `--no-run` skips the test run at the end, and `--force` writes over files that exist:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --noise 0.1 --overlap 0.2 --no-payloads --no-run --out packing.yaml --force
```

With `--blueprint`, your own model stays as it is and only its numbers are measured. `--task` says which task an activity is:

```bash
desflow discover packing.csv --case order --activity step --enabled ready --start begin --end finish --resource who --timezone Australia/Sydney --blueprint packing.yaml --task Pack=pack --out measured.yaml
```

## Order of the Steps

desflow splits the steps into groups that form a sequence, a choice, parallel branches or a loop. Each group is split further, until single steps are left. The method is called the Inductive Miner. Its advantage: in such a model, every case can reach the end.

The report prints the result as a tree, with `seq`, `xor`, `par` and `loop`. `tau` means that nothing happens on this branch.

- **Rare steps** are left out when no split is found, as `--noise` says.
- **Parallel** are two steps that overlap in more than 10% of the cases. `--overlap` changes this share.
- **A branch** gets a condition such as `attr.tier == 'gold'` when a field of the case decides it, and otherwise a share.

## Service Times, People and Hours

- **Service time** is the time from start to end, without the hours in which the place was closed. A [distribution](../build-a-model/when-things-happen/arrivals-and-services.md) is fitted to it. With few values, or when none is close, the values themselves are used. With more than 20,000 values, it is fitted to 20,000 of them, because more take longer and change little.
- **Pools:** people who do mostly the same steps are one group. It is as large as the number who work at the same time.
- **Hours:** a pool is open in the hours of the week in which it works in the log. An hour at the end of the day in which people only finish work, and nobody starts any, counts as closed. When fewer people work in some hours, the report names those hours too, such as `only 1 on Tue 16:00-17:00`. The model opens and closes it with a [step for each day](../build-a-model/when-things-happen/scenarios-and-incidents.md#repeat-a-step-every-day).
- **Unexplained waits** become a delay, when at least half of the cases have it and it takes more than 5% of the whole time. An example is paint that must dry.
- **Queue order:** if a pool serves some cases before others, its queue becomes a priority queue. The report then says that the pool does not serve in the order of arrival. Confirm this with the people who do the work. If it is not so, remove `queue: priority` and the `priority` of each task.

A log can give a `truncated_normal` with a mean below 0. That is correct: it is the mean of the normal curve before the part below 0 is cut off. The mean of the times that it draws is in the column **Mean, seconds** of the report.

## Batches

A step is a [batch](../build-a-model/tasks-and-routes/serve-in-batches.md) when somebody starts it for several cases at the same moment and ends them together, in at least half of the cases. It starts when it is full, when the first has waited long enough, or when the resource is free, whichever fits the log.

Logs with rounded times can look like batches that are none. desflow compares with times mixed at random, and an unclear case is only named in the report.

## Fields

Every other column becomes a [generator](../generators/index.md). The first kind in this list that fits is used:

| The values are | The model writes |
|---|---|
| the case itself | the key of the entity |
| UUIDs | a new UUID |
| emails, IP addresses, phone numbers, street addresses or names of people | invented ones |
| names of people that many cases share, such as the staff | labels such as `person_1`, with their shares |
| one value | that value |
| a fixed text with a number that rises, such as `T-00017` | a counter with the same text |
| times | a time, with the measured offset from the end of the activity |
| true and false | true or false, with the measured share |
| a few values that each occur often | a choice with their shares |
| other numbers | a fitted distribution, or a histogram; with fewer than 20 values, an even draw between rounded limits |
| texts of one form, such as `K-4821` | texts of that form |
| any other text | invented text |

**Place of a value.** One that stays the same for the whole case is drawn at the arrival. One that a step changes, such as a status, is set by that step.

**Values that depend on each other.** If the boxes of large orders cost more than those of small ones, the model draws the cost separately for each size. It needs at least 100 records for that. A total that is a sum or a product is computed.

## Tune the Settings

`--tune` tries several settings and keeps the best, scored on cases it has not seen. It needs at least 200 cases, so this uses the log of [Example: Packing Line](../build-a-model/build-from-your-data/packing-line.md). The first command writes it, from the model in [Full Files](#full-files):

```bash
desflow run packing_line.yaml
desflow discover packing_log --tune --runs 20 --workers 2 --out found.yaml --report found.md
```

`--tune` changes one part of the model after the other, and looks each time whether a run comes closer to the log:

| Stage | Settings | Distance |
|---|---|---|
| Arrivals | `arrival_period`: the part of the log that the arrivals are measured on, which is all of it, the part since their rate last changed, the last half or the last quarter | cases a day |
| Order | `noise` and `overlap` | `order` |
| Hours | `confidence`: the share of its working days on which a resource must work in an hour for the hour to be open; `participation`: a resource that does less than this share of its activities gets the hours of its pool | `resource_use` |
| Workers | `workers_differ`: whether each worker gets a speed, hours and skills of its own | `cycle_time` |
| Delays | `long_delay`: how long an unexplained wait must be, as a share of the mean cycle time, to become a delay; `delay_size`: what the length of each delay is multiplied by | `cycle_time` |

**No model is judged by the cases it was made from.** The last 20% of the cases are kept for the score. Of the rest, the first 80% make the trial models, and the others choose between them.

**Threshold for a change.** The distance must fall by at least 5%, and by more than chance explains. A part for which the log is too short is left as it is, and the report says so.

The score is the mean of ten runs with its 95% interval. Next to it stand the default settings and a simple model with exponential times. A distance of more than 3 times the noise of the log names the part to look at.

## Workers and Open Work

`--workers-differ` gives each worker a speed, hours and skills of its own. `--open-at` starts the model with the cases that were open at that time, and the report gives the expected end of each:

```bash
desflow discover packing_log --workers-differ --no-run --out workers.yaml --report workers.md
desflow discover packing_log --open-at 2026-03-09T10:00 --out open.yaml --report open.md
```

With `--workers-differ`, a person gets a speed of their own only if there is good evidence: at least 20 services, and a difference that chance hardly explains (more than 2 standard errors). The difficulty of the steps is taken into account. 1 is the mean of the group. A person has one speed for all steps.

## Object-Centric Logs

In a log in the OCEL 2.0 format, `--object` names the kind that is a case. In [`orders.jsonocel`](#full-files), each order has one to three items:

```bash
desflow discover orders.jsonocel --object order --no-run --out by_order.yaml --report by_order.md
desflow run by_order.yaml --stdout > by_order.jsonl
desflow compare orders.jsonocel by_order.jsonl --object order
```

A log can also be in cloud storage, PostgreSQL, Iceberg or Kafka, as [Databases, Tables and Topics](../build-a-model/build-from-your-data/log-sources-and-formats.md#databases-tables-and-topics) shows. [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md) describes the rest.

## Help

<!-- help: desflow discover -->

## Full Files

??? example "Discovery Settings"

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

??? example "Tune the Settings"

    ```yaml title="docs/snippets/yaml/packing_line.yaml"
    # A packing line that writes the event log of the Packing Line example page.
    #
    # A picker fetches each order from the shelves and sends it off at the end. Packers
    # sort, pack and check it. Three orders in ten need no box, and one packed order in
    # eight fails its check and is packed again. What the box costs depends on the size. The
    # events go to packing_log/ as JSON Lines. Run it with: desflow run packing_line.yaml
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 4
      logical_start_time: 2026-03-02T00:00:00

    resources:
      pickers: {current_cap: 1}
      packers: {current_cap: 3}

    services:
      pick: {dist: exponential, mean: 2 min}
      sort: {dist: gamma, shape: 4, scale: 80}
      pack: {dist: lognormal, mean: 900, std: 500}
      check: {dist: exponential, mean: 200}
      send: {dist: exponential, mean: 100}

    arrivals:
      orders:
        dist: exponential
        mean: 10 min
        spawn: pick
        attributes:
          size:
            gen: weighted
            options: {small: 5, medium: 3, large: 2}

    tasks:
      pick:
        service: pick
        resource: pickers
        attributes: [size]
        payload:
          activity: Pick
          resource: pickers
          order_number: {gen: sequence, start: 1, format: "O-{:05d}"}
          customer: {gen: fake, method: name}
        next: sort
      sort:
        service: sort
        resource: packers
        vars:
          wrapping:
            gen: weighted
            options: {box: 7, none: 3}
        payload:
          activity: Sort
          resource: packers
          wrapping: {gen: var, name: wrapping}
        # The answer is kept, so that the next step can follow it
        set:
          wrapping: {gen: var, name: wrapping}
        next:
          when:
            - {condition: attr.wrapping == 'box', task: pack}
          default: send
      pack:
        service: pack
        resource: packers
        attributes: [size]
        payload:
          activity: Pack
          resource: packers
          box_cost:
            gen: switch
            on: {gen: attr, name: size}
            cases:
              small: {gen: sample, dist: gamma, shape: 4, scale: 0.15, decimals: 2}
              medium: {gen: sample, dist: gamma, shape: 4, scale: 0.25, decimals: 2}
              large: {gen: sample, dist: gamma, shape: 4, scale: 0.5, decimals: 2}
        next: check
      check:
        service: check
        resource: packers
        payload: {activity: Check, resource: packers}
        next:
          weights: {send: 7, pack: 1}
      send:
        service: send
        resource: pickers
        payload: {activity: Send, resource: pickers}

    egress:
      # One file for each batch of events, in a folder of its own
      - type: Jsonl
        config: {default_path: packing_log/events.jsonl}

    run: {until: 10 days, drain: true}
    ```

??? example "Object-Centric Logs"

    ```json title="docs/snippets/guides/orders.jsonocel"
    {
      "objectTypes": [{"name": "order", "attributes": []}, {"name": "item", "attributes": []}],
      "eventTypes": [{"name": "Receive", "attributes": []}, {"name": "Pick", "attributes": []}, {"name": "Wrap", "attributes": []}, {"name": "Ship", "attributes": []}],
      "objects": [
        {"id": "order-1", "type": "order", "relationships": [{"objectId": "item-1", "qualifier": "has"}, {"objectId": "item-2", "qualifier": "has"}]},
        {"id": "item-1", "type": "item"},
        {"id": "item-2", "type": "item"},
        {"id": "order-2", "type": "order", "relationships": [{"objectId": "item-3", "qualifier": "has"}]},
        {"id": "item-3", "type": "item"},
        {"id": "order-3", "type": "order", "relationships": [{"objectId": "item-4", "qualifier": "has"}, {"objectId": "item-5", "qualifier": "has"}, {"objectId": "item-6", "qualifier": "has"}]},
        {"id": "item-4", "type": "item"},
        {"id": "item-5", "type": "item"},
        {"id": "item-6", "type": "item"},
        {"id": "order-4", "type": "order", "relationships": [{"objectId": "item-7", "qualifier": "has"}, {"objectId": "item-8", "qualifier": "has"}]},
        {"id": "item-7", "type": "item"},
        {"id": "item-8", "type": "item"}
      ],
      "events": [
        {"id": "e1", "type": "Receive", "time": "2026-03-02T09:00:00Z", "relationships": [{"objectId": "order-1", "qualifier": "of"}]},
        {"id": "e2", "type": "Pick", "time": "2026-03-02T09:06:00Z", "relationships": [{"objectId": "item-1", "qualifier": "of"}]},
        {"id": "e3", "type": "Wrap", "time": "2026-03-02T09:09:00Z", "relationships": [{"objectId": "item-1", "qualifier": "of"}]},
        {"id": "e4", "type": "Pick", "time": "2026-03-02T09:10:00Z", "relationships": [{"objectId": "item-2", "qualifier": "of"}]},
        {"id": "e5", "type": "Receive", "time": "2026-03-02T09:10:00Z", "relationships": [{"objectId": "order-2", "qualifier": "of"}]},
        {"id": "e6", "type": "Wrap", "time": "2026-03-02T09:13:00Z", "relationships": [{"objectId": "item-2", "qualifier": "of"}]},
        {"id": "e7", "type": "Pick", "time": "2026-03-02T09:16:00Z", "relationships": [{"objectId": "item-3", "qualifier": "of"}]},
        {"id": "e8", "type": "Wrap", "time": "2026-03-02T09:19:00Z", "relationships": [{"objectId": "item-3", "qualifier": "of"}]},
        {"id": "e9", "type": "Receive", "time": "2026-03-02T09:25:00Z", "relationships": [{"objectId": "order-3", "qualifier": "of"}]},
        {"id": "e10", "type": "Ship", "time": "2026-03-02T09:30:00Z", "relationships": [{"objectId": "order-1", "qualifier": "of"}]},
        {"id": "e11", "type": "Pick", "time": "2026-03-02T09:31:00Z", "relationships": [{"objectId": "item-4", "qualifier": "of"}]},
        {"id": "e12", "type": "Wrap", "time": "2026-03-02T09:34:00Z", "relationships": [{"objectId": "item-4", "qualifier": "of"}]},
        {"id": "e13", "type": "Pick", "time": "2026-03-02T09:35:00Z", "relationships": [{"objectId": "item-5", "qualifier": "of"}]},
        {"id": "e14", "type": "Wrap", "time": "2026-03-02T09:38:00Z", "relationships": [{"objectId": "item-5", "qualifier": "of"}]},
        {"id": "e15", "type": "Pick", "time": "2026-03-02T09:39:00Z", "relationships": [{"objectId": "item-6", "qualifier": "of"}]},
        {"id": "e16", "type": "Ship", "time": "2026-03-02T09:40:00Z", "relationships": [{"objectId": "order-2", "qualifier": "of"}]},
        {"id": "e17", "type": "Wrap", "time": "2026-03-02T09:42:00Z", "relationships": [{"objectId": "item-6", "qualifier": "of"}]},
        {"id": "e18", "type": "Receive", "time": "2026-03-02T09:50:00Z", "relationships": [{"objectId": "order-4", "qualifier": "of"}]},
        {"id": "e19", "type": "Ship", "time": "2026-03-02T09:55:00Z", "relationships": [{"objectId": "order-3", "qualifier": "of"}]},
        {"id": "e20", "type": "Pick", "time": "2026-03-02T09:56:00Z", "relationships": [{"objectId": "item-7", "qualifier": "of"}]},
        {"id": "e21", "type": "Wrap", "time": "2026-03-02T09:59:00Z", "relationships": [{"objectId": "item-7", "qualifier": "of"}]},
        {"id": "e22", "type": "Pick", "time": "2026-03-02T10:00:00Z", "relationships": [{"objectId": "item-8", "qualifier": "of"}]},
        {"id": "e23", "type": "Wrap", "time": "2026-03-02T10:03:00Z", "relationships": [{"objectId": "item-8", "qualifier": "of"}]},
        {"id": "e24", "type": "Ship", "time": "2026-03-02T10:20:00Z", "relationships": [{"objectId": "order-4", "qualifier": "of"}]}
      ]
    }
    ```
