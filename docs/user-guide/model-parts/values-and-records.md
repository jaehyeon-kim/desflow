# Values and Records of a Task

A record is more useful when its values belong together: the fee follows from the weight, the customer is one who signed up before, and the running total grows with every order. This page shows how a task draws values, uses them again, and reads what other tasks published.

---

## Draw a Value Once and Use It Again

Suppose that the record needs a weight, and also a fee that depends on the weight. Two generators would draw two different weights. So draw it once under a name, a **var**, and read it by that name:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:draws"
    pack:
      service: packing
      resource: packers
      # Drawn once for each order, so a second packing keeps the box
      vars_once:
        box: {gen: one_of, choices: [small, large]}
      # Drawn for each packing, when it starts because on_start is written
      vars:
        weight: {gen: uniform, low: 0.5, high: 5, decimals: 1}
      # Published as one record when the packing starts
      on_start:
        weight: {gen: var, name: weight}
      # Drawn after the service, and able to read the values above
      finish_vars:
        fee: {gen: expr, expr: "round(weight * 0.4, 2)"}
      payload:
        box: {gen: var, name: box}
        weight: {gen: var, name: weight}
        fee: {gen: var, name: fee}
        # The total of the order that came here
        total: {gen: upstream, path: total}
      # One packing in ten is done again
      next:
        weights: {pack: 1, finish: 9}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_values.py:draws"
    packed = Template(
        {
            "box": {"gen": "var", "name": "box"},
            "weight": {"gen": "var", "name": "weight"},
            "fee": {"gen": "var", "name": "fee"},
            # The total of the order that came here
            "total": {"gen": "upstream", "path": "total"},
        },
        name="tasks.pack",
    )


    @app.task(
        service_id="packing",
        resource_id="packers",
        # Drawn once for each order, so a second packing keeps the box
        vars_once={"box": {"gen": "one_of", "choices": ["small", "large"]}},
        # Drawn for each packing, when it starts because on_start is written
        vars={"weight": {"gen": "uniform", "low": 0.5, "high": 5, "decimals": 1}},
        # Published as one record when the packing starts
        on_start={"weight": {"gen": "var", "name": "weight"}},
        # Drawn after the service, and able to read the values above
        finish_vars={"fee": {"gen": "expr", "expr": "round(weight * 0.4, 2)"}},
        # One packing in ten is done again
        next=Next(weights={"pack": 1, "finish": 9}),
    )
    def pack(task_id):
        return packed
    ```

=== "Low-level"

    A process draws its values with its own `Sampler` generators and keeps them in Python variables, so it has no groups to order. A generator it names, such as `sampler.generator("pack.weight")`, draws from its own stream of the run's seed.

There are three places for a var, and they differ in when the value is drawn:

| Write it under | Drawn | Use it for |
|---|---|---|
| `vars` | each time the task runs | a weight, a price |
| `vars_once` | the first time this order comes to the task | the box, which stays the same when the order is packed again |
| `finish_vars` | after the work is done | a fee that you know only at the end |

`on_start` publishes one more record, at the moment when the task starts.

---

## Use a Value from an Earlier Record

An order should come from a customer who exists. These generators read what other tasks have published:

| You want | Generator |
|---|---|
| a value of some earlier record of another task, such as a customer who signed up | `lookup` |
| the last value of this task, such as a running total | `previous` |
| a value of the task that sent the order here | `upstream` |
| the mean, sum, smallest, largest or number of recent values | `aggregate` |

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:earlier"
    place_order:
      # A value drawn here is read by name below
      vars:
        total: {gen: uniform, low: 5, high: 200, decimals: 2}
      payload:
        # A customer who signed up earlier
        customer_id: {gen: lookup, task: sign_up, path: customer_id}
        total: {gen: var, name: total}
        # This stream's last running_total plus this order's total
        running_total:
          gen: add
          args:
            - {gen: previous, path: running_total, default: 0}
            - {gen: var, name: total}
      next: pack
    ```

    Such a generator can also set how long a task takes. With `service_time: {gen: previous, path: took, default: 2}`, a task takes as long as the last one took, and 2 seconds the first time.

    ??? example "A service time from each of the generators"

        ```yaml title="docs/snippets/yaml/task_reads.yaml:reads"
        deliver:
          # The mean weight of the last 5 packings over 1 kg, as seconds
          service_time:
            gen: aggregate
            task: pack
            path: weight
            last: 5
            where: weight > 1
            function: mean
          payload: {event_type: delivered}
          next: restock
        restock:
          # The newest weight of one customer, chosen from the newest row of each customer
          service_time:
            gen: lookup
            task: pack
            path: weight
            strategy: last
            latest_by: customer_id
          payload: {event_type: restocked}
          next: inspect
        inspect:
          # Two past weights, drawn without replacement, mostly from the older part of the
          # rows
          service_time:
            gen: expr
            expr: sum(weights)
            names:
              weights:
                gen: repeat
                times: 2
                value:
                  gen: lookup
                  task: pack
                  path: weight
                  distinct: true
                  histogram:
                    - {bin: 2, frequency: 8}
                    - {bin: 8, frequency: 2}
          payload: {event_type: inspected}
          next: settle
        settle:
          # As long as the last settling took, and 2 s for the first
          service_time: {gen: previous, path: took, default: 2}
          payload:
            took: {gen: uniform, low: 1, high: 3, decimals: 1}
          next: finish
        finish:
          # As long as the settling that came before took
          service_time: {gen: upstream, path: took}
          payload: {event_type: finished}
        ```

=== "Builder"

    ```python title="docs/snippets/pages/task_values.py:earlier"
    order = Template(
        {
            # A customer who signed up earlier
            "customer_id": {"gen": "lookup", "task": "sign_up", "path": "customer_id"},
            "total": {"gen": "var", "name": "total"},
            # This stream's last running_total plus this order's total
            "running_total": {
                "gen": "add",
                "args": [
                    {"gen": "previous", "path": "running_total", "default": 0},
                    {"gen": "var", "name": "total"},
                ],
            },
        },
        name="tasks.place_order",
    )


    # A value drawn here is read by name below
    @app.task(
        history=10,
        vars={"total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2}},
        next="pack",
    )
    def place_order(task_id):
        return order
    ```

    A task can also take its time from earlier records. Give it the mapping inside `generator(...)`, as `service_time=generator({"gen": "aggregate", "task": "pack", "path": "weight", "last": 5, "function": "mean"})`. The task that it reads, here `pack`, needs `history=`.

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:earlier"
    customers = ["c-1", "c-2"]  # each sign-up adds one
    totals = deque(maxlen=10)  # the last ten
    running = 0.0

    def place_order(env, key, stream):
        nonlocal running
        yield env.timeout(1)
        total = round(stream.uniform(5, 200), 2)
        totals.append(total)
        running += total
        customer_id = customers[stream.integers(len(customers))]
        value = {"customer_id": customer_id, "total": total, "running_total": running}
        env.publish_event(key, value, task="place_order")
    ```

**If there is nothing to read yet.** A task with a `lookup` does not start until the other task has a record. Orders that come before the first customer are dropped, and the log says how long that lasted. `previous` gives its `default` the first time.

[Link Orders to Customers](../../how-to/generate-data/look-up-other-records.md) and [Build on the Last Value](../../how-to/generate-data/build-on-the-last-value.md) show both step by step.

---

## Give a Record Its Own Key

A record has the key of its order. For a table of customers you want the customer id instead:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:key"
    sign_up:
      payload:
        customer_id: {gen: sequence, format: "c-{}"}
      # The finished record carries the customer id as its key
      key_field: customer_id
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_values.py:key"
    customer = Template(
        {"customer_id": {"gen": "sequence", "format": "c-{}"}}, name="tasks.sign_up"
    )


    # The finished record carries the customer id as its key. A builder task keeps the
    # rows that a lookup reads only when it asks, with history
    @app.task(key_field="customer_id", history=1000)
    def sign_up(task_id):
        return customer
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:key"
    def sign_up(env, number):
        customer_id = f"c-{number}"
        yield env.timeout(1)
        # The record carries the customer id as its key
        env.publish_event(customer_id, {"customer_id": customer_id}, task="sign_up")
    ```

`key_field` takes the key from a field of the finished record. To give all records of the task another key, also the queued and started ones, write `key` with a text, a number or a generator. Use one or the other.

These also change what a record holds:

| Key | What it does |
|---|---|
| `attributes: [gift]` | adds these properties of the order |
| `id_field: task_id` | adds the number of this run of the task |
| `item_field: parcel` | adds the item that the task took from a store |
| `payload: null` | publishes no finished record at all |

---

## Hand a Value to Later Tasks

`set_args` writes a value that this task and all later tasks of the same flow can read as `arg.<name>`. In this example the shop closes, notes the time, and a report uses it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:carry"
    close_shop:
      payload: {event_type: shop_closed}
      # Written now, and read as arg.closed_at by this task and the tasks after it
      set_args:
        closed_at: {gen: expr, expr: t}
      # Turn on the source of the night sign-ups, as the task finishes
      activate: night
      next: day_report
    day_report:
      payload:
        closed_at: {gen: expr, expr: arg.closed_at}
        mean_total:
          gen: aggregate
          task: place_order
          path: total
          last: 10
          function: mean
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_values.py:carry"
    report = Template(
        {
            "closed_at": {"gen": "expr", "expr": "arg.closed_at"},
            "mean_total": {
                "gen": "aggregate",
                "task": "place_order",
                "path": "total",
                "last": 10,
                "function": "mean",
            },
        },
        name="tasks.day_report",
    )


    @app.task(
        # Written now, and read as arg.closed_at by this task and the tasks after it
        set_args={"closed_at": {"gen": "expr", "expr": "t"}},
        # Turn on the source of the night sign-ups, as the task finishes
        activate="night",
        next="day_report",
    )
    def close_shop(task_id):
        return {"event_type": "shop_closed"}


    @app.task()
    def day_report(task_id):
        return report
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:carry"
    is_open = {"night": False}  # the arrivals look here before they start an order

    def close_shop(env):
        yield env.timeout(10)
        env.publish_event("shop", {"event_type": "shop_closed"}, task="close_shop")
        is_open["night"] = True
        yield env.process(day_report(env, closed_at=env.now))

    def day_report(env, closed_at):
        yield env.timeout(0)
        value = {"closed_at": closed_at, "mean_total": sum(totals) / len(totals)}
        env.publish_event("shop", value, task="day_report")
    ```

`activate` turns on an arrival that was off, here the sign-ups of the night, and `deactivate` turns one off. To do that at a set time instead of when a task finishes, use a [scenario](../live-runs-and-connectors/scenarios.md#script-an-experiment).

---

## What the Records Look Like

These are from the whole file, [`task_values.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/task_values.yaml). The first customer signs up, and an order for `c-0` follows. It is packed with a weight of 2.5, so its fee is 2.5 × 0.4 = 1.0. The report comes when the shop closes:

<!-- records: task-values -->
```text
[EVT] {'sim_ts': 42.95160161372071, 'timestamp': '...', 'key': 'c-0', 'task': 'sign_up', 'instance': 0, 'value': {'customer_id': 'c-0'}}
[EVT] {'sim_ts': 43.408565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'place_order', 'instance': 15, 'value': {'customer_id': 'c-0', 'total': 42.23, 'running_total': 42.23}}
[EVT] {'sim_ts': 43.408565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'pack', 'instance': 0, 'value': {'weight': 2.5}}
[EVT] {'sim_ts': 44.908565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'pack', 'instance': 0, 'value': {'box': 'small', 'weight': 2.5, 'fee': 1.0, 'total': 42.23}}
[EVT] {'sim_ts': 100.0, 'timestamp': '...', 'key': 'closing-1', 'task': 'day_report', 'instance': 0, 'value': {'closed_at': 100.0, 'mean_total': 126.093}}
```

---

## Rules for Rare Cases

**Vars.**

- Each var can read the ones above it. A payload reads one as `{gen: var, name: weight}`. An expression reads it as `weight`.
- With `on_start`, `vars` are drawn when the task starts. Without it, they are drawn after the work, just before the record is made. A `service_time` that reads one draws it earlier.
- A name that expressions already use, such as `sum` or `len`, is refused. A name can be in one of the three groups only.
- The timeout of a wait can read `vars_once`, but not `vars`. A task that can end early, for example with `patience` or a `wait`, cannot read a var in its `on:` values.

**Earlier records.**

- A task keeps its last million finished records when something reads them. Set `history` to keep fewer. Builder tasks keep them only when you set `history`.
- A `lookup` picks at random, unless `strategy` is `first` or `last`. `latest_by` looks only at the newest record of each customer, `histogram` prefers older or newer records, and `distinct` never picks the same one twice within a `repeat`.
- `previous` reads the last record of the same arrival. For an arrival with `count` or `keys`, it is the last one of the same entity.
- `aggregate` does not wait for a record. Its `where` keeps only some of them.
- A blueprint is refused when nothing starts the task that a `lookup` reads, when the field is not in that task's payload, or when lookups go round in a circle.

**Values handed on.**

- Reading an `arg` that nobody wrote stops the run.
- `set_args` is applied after `set`. The payload of the same task still reads the old value.
- A task that another one starts with `spawn` or in a `wait` has its own `args`. With `share_args: true` it uses those of its parent. [Signals and Waiting](../tasks-and-processes/signals-and-waiting.md#what-can-a-task-wait-for) explains such tasks.
- An arrival that is turned off loses what would have come in the meantime. With `off_mode: restart` it starts a new gap when it is turned on again.

Every generator has its own random numbers, so adding a value to a task does not change the others.
