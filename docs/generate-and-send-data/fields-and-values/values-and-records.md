# Values and Records

The values of a record can depend on each other and on earlier records: a fee follows from the weight, a customer is one who signed up before, and a running total grows with every order. This page shows how a task draws values, uses them again, and reads what other tasks published.

---

## Draw a Value Once and Use It Again

A record with a weight, and a fee that depends on the weight, must use one draw for both. Draw the value once under a name, a **var**, and read it by that name:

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

    A process draws its values with its own `Sampler` generators and keeps them in Python variables, so it has no groups to order. Each generator has a name, and draws from its own stream of the run's seed:

    ```python title="docs/snippets/full/values-and-records/task_values_low_level.py:draws"
    def pack(self, key, total):
        # Drawn once for each order, so a second packing keeps the box
        boxes = self.sampler.generator("tasks.pack.vars_once.box")
        box = ["small", "large"][boxes.integers(2)]
        following = "pack"
        while following == "pack":
            task_id = next(self.numbers["pack"])
            self.report(task_id, key, "queued")
            with self.packers.request() as request:
                yield request
                self.report(task_id, key, "started")
                # Drawn for each packing, and published when it starts
                weights = self.sampler.generator("tasks.pack.vars.weight")
                weight = round(weights.uniform(0.5, 5), 1)
                self.publish(task_id, key, {"weight": weight})
                service = self.env.registry.get_config("Shop.service.packing")
                yield self.env.timeout(self.sampler.sample(service))
                fee = round(weight * 0.4, 2)
                value = {"box": box, "weight": weight, "fee": fee, "total": total}
                self.finish("pack", task_id, key, value)
            following = self.route.choose(Upstream(task_id, key, {}, value))
        self.finish("finish", next(self.numbers["finish"]), key, DONE)
    ```

There are three places for a var, and they differ in when the value is drawn:

| Write it under | Drawn | Use it for |
|---|---|---|
| `vars` | each time the task runs | a weight, a price |
| `vars_once` | the first time this order comes to the task | the box, which stays the same when the order is packed again |
| `finish_vars` | after the work is done | a fee that you know only at the end |

`on_start` publishes one more record, at the moment when the task starts.

---

## Use a Value from an Earlier Record

These generators read what tasks have published, for example to give an order a customer who exists:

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

    ```python title="docs/snippets/full/values-and-records/task_values_low_level.py:earlier"
    def place_order(self, key):
        task_id = next(self.numbers["place_order"])
        if not self.customers:
            return  # nobody has signed up yet, so there is no order
        draws = self.sampler.generator("tasks.place_order.vars.total")
        total = round(draws.uniform(5, 200), 2)
        self.totals.append(total)
        self.running += total
        draws = self.sampler.generator("tasks.place_order.payload.customer_id")
        customer_id = self.customers[draws.integers(len(self.customers))]
        value = {"customer_id": customer_id, "total": total}
        value["running_total"] = self.running
        self.finish("place_order", task_id, key, value)
        self.env.process(self.pack(key, total))
    ```

**No record to read yet.** A task with a `lookup` does not start until the other task has a record. Orders that come before the first customer are dropped, and the log says how long that lasted. `previous` gives its `default` the first time.

[Link Orders to Customers](../related-records/link-orders-to-customers.md) and [Build on the Last Value](build-on-the-last-value.md) show both step by step.

---

## Record Keys

A record has the key of its order. A table of customers needs the customer id instead:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:key"
    sign_up:
      payload:
        customer_id: {gen: sequence, format: "c-{}"}
      # Lookups read the last 1,000 customers. Without it, they read the last million
      history: 1000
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

    ```python title="docs/snippets/full/values-and-records/task_values_low_level.py:key"
    def sign_up(self):
        task_id = next(self.numbers["sign_up"])
        customer_id = f"c-{task_id}"
        self.customers.append(customer_id)
        # The record carries the customer id as its key
        self.finish("sign_up", task_id, customer_id, {"customer_id": customer_id})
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

## Pass a Value to Later Tasks

`set_args` writes a value when the task finishes. All later tasks of the same flow can read it as `arg.<name>`. Use it for a value of the flow, such as the time at which a step was done. For a fact about the order itself, such as whether it is a gift, use [`attributes` and `set`](../../build-a-model/tasks-and-routes/task-flow-routing-rework.md#attributes-of-an-entity). In this example the shop closes, notes the time, and a report uses it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_values.yaml:carry"
    close_shop:
      payload: {event_type: shop_closed}
      # Written as the task finishes, and read as arg.closed_at by the tasks after it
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
        # Written as the task finishes, and read as arg.closed_at by the tasks after it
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

    ```python title="docs/snippets/full/values-and-records/task_values_low_level.py:carry"
    def close_shop(self):
        yield self.env.timeout(100.0)
        self.finish("close_shop", 0, "closing-1", {"event_type": "shop_closed"})
        self.is_open["night"] = True
        self.day_report(closed_at=self.env.now)

    def day_report(self, closed_at):
        mean_total = sum(self.totals) / len(self.totals)
        value = {"closed_at": closed_at, "mean_total": mean_total}
        self.finish("day_report", 0, "closing-1", value)
    ```

`activate` turns on an arrival that was off, here the sign-ups of the night, and `deactivate` turns one off. To do that at a set time instead of when a task finishes, use a [scenario](../../build-a-model/when-things-happen/scenarios-and-incidents.md#write-a-scenario).

---

## Records of the Example

These are from the whole file, `task_values.yaml` in [Full Files](#full-files). The first customer signs up, and an order for `c-0` follows. It is packed with a weight of 2.5, so its fee is 2.5 × 0.4 = 1.0. The report comes when the shop closes:

<!-- records: task-values -->
```text
[EVT] {'sim_ts': 42.95160161372071, 'timestamp': '...', 'key': 'c-0', 'task': 'sign_up', 'instance': 0, 'value': {'customer_id': 'c-0'}}
[EVT] {'sim_ts': 43.408565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'place_order', 'instance': 15, 'value': {'customer_id': 'c-0', 'total': 42.23, 'running_total': 42.23}}
[EVT] {'sim_ts': 43.408565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'pack', 'instance': 0, 'value': {'weight': 2.5}}
[EVT] {'sim_ts': 44.908565140468134, 'timestamp': '...', 'key': 'orders-16', 'task': 'pack', 'instance': 0, 'value': {'box': 'small', 'weight': 2.5, 'fee': 1.0, 'total': 42.23}}
[EVT] {'sim_ts': 100.0, 'timestamp': '...', 'key': 'closing-1', 'task': 'day_report', 'instance': 0, 'value': {'closed_at': 100.0, 'mean_total': 126.093}}
```

---

## Give Each Value Once

`unique: true` on a generator gives each value once. It also works on a value built only from vars, such as a `format`. When such a value repeats, the task's `vars` and `finish_vars` are drawn again and the whole payload is made again, so every field of the record belongs together:

=== "YAML"

    ```yaml title="docs/snippets/yaml/unique_reviews.yaml:review"
    tasks:
      review:
        vars:
          opener: {gen: one_of, choices: [The, My]}
          product: {gen: one_of, choices: [kettle, lamp, radio]}
        payload:
          number: {gen: sequence, start: 1}
          product: {gen: var, name: product}
          text: {gen: format, template: "{opener} {product} works.", unique: true}
    ```

=== "Builder"

    ```python title="docs/snippets/full/values-and-records/unique_reviews.py:review"
    written = Template(
        {
            "number": {"gen": "sequence", "start": 1},
            "product": {"gen": "var", "name": "product"},
            "text": {
                "gen": "format",
                "template": "{opener} {product} works.",
                "unique": True,
            },
        },
        name="tasks.review",
    )


    @app.task(
        vars={
            "opener": {"gen": "one_of", "choices": ["The", "My"]},
            "product": {"gen": "one_of", "choices": ["kettle", "lamp", "radio"]},
        }
    )
    def review(task_id):
        return written
    ```

=== "Low-level"

    A process keeps the texts in a set, and draws again itself:

    ```python title="docs/snippets/full/values-and-records/unique_reviews_low_level.py:review"
    def review(env, sampler, number, seen):
        """Writes one review with a text that no review before it has."""
        openers = sampler.generator("tasks.review.vars.opener")
        products = sampler.generator("tasks.review.vars.product")
        for _ in range(1000):
            opener = ["The", "My"][openers.integers(2)]
            product = ["kettle", "lamp", "radio"][products.integers(3)]
            text = f"{opener} {product} works."
            if text not in seen:
                break
        else:
            raise ValueError(f"no new text after {len(seen)} reviews")
        seen.add(text)
        key, task_id = f"reviews-{number}", number - 1
        env.publish_event(key, {"status": "started"}, task="review", instance=task_id)
        env.stats.task_started("review", task_id)
        yield env.timeout(0)
        value = {"number": number, "product": product, "text": text}
        env.publish_event(key, value, task="review", instance=task_id)
        env.stats.task_finished("review", task_id)
    ```

Each text is new, and each record's `product` is the product of its text:

<!-- records: unique-reviews -->
```text
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-1', 'task': 'review', 'instance': 0, 'value': {'number': 1, 'product': 'kettle', 'text': 'My kettle works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-2', 'task': 'review', 'instance': 1, 'value': {'number': 2, 'product': 'lamp', 'text': 'My lamp works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-3', 'task': 'review', 'instance': 2, 'value': {'number': 3, 'product': 'radio', 'text': 'The radio works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-4', 'task': 'review', 'instance': 3, 'value': {'number': 4, 'product': 'lamp', 'text': 'The lamp works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-5', 'task': 'review', 'instance': 4, 'value': {'number': 5, 'product': 'kettle', 'text': 'The kettle works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-6', 'task': 'review', 'instance': 5, 'value': {'number': 6, 'product': 'radio', 'text': 'My radio works.'}}
```

- A failed try gives back its `unique` values and its `sequence` numbers. Every other generator draws again.
- After 1000 tries the task fails with the message a `unique` generator gives when its values run out.
- A `unique` value that draws by itself, such as a `format` whose `names` hold an `integer`, draws again on its own and keeps the vars.
- A task with `on_start`, or with a `service_time` that reads a var, draws its `vars` before it finishes, and those are not drawn again. A `unique` value that reads only them fails at its first repeat.

---

## Rules and Limits

**Vars.**

- Each var can read the ones above it. A payload reads one as `{gen: var, name: weight}`. An expression reads it as `weight`.
- With `on_start`, `vars` are drawn when the task starts. Without it, they are drawn after the work, just before the record is made. A `service_time` that reads one draws it earlier.
- A name that expressions already use, such as `sum` or `len`, is refused. A name can be in one of the three groups only.

**Earlier records.**

- A task keeps its last million finished records when something reads them. Set `history` to keep fewer. Builder tasks keep them only when you set `history`.
- A `lookup` picks at random, unless `strategy` is `first` or `last`. `latest_by` looks only at the newest record of each customer, `histogram` prefers older or newer records, and `distinct` never picks the same one twice within a `repeat`.
- `previous` reads the last record of the same arrival. For an arrival with `count` or `keys`, it is the last one of the same entity.
- A blueprint is refused when nothing starts the task that a `lookup` reads, when the field is not in that task's payload, or when lookups go round in a circle.

**Values handed on.**

- Reading an `arg` that nobody wrote stops the run.
- `set_args` is applied after `set`. The payload of the same task still reads the old value.

Every generator has its own random numbers, so adding a value to a task does not change the others.

---

## Full Files

??? example "Draw a Value Once and Use It Again"

    === "YAML"

        ```yaml title="docs/snippets/yaml/task_values.yaml"
        # The Values and Records page: the key of a task's records, the values a task draws,
        # values read from earlier records, and values carried to the next task. Customers sign
        # up and place orders. Each order is packed, and one in ten is packed again. The shop
        # closes at 100 seconds, and night sign-ups start.
        # Run it with: desflow run task_values.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # A sign-up every 10 s on average, an order every 2 s on average, and the end of the
          # day
          signups: {dist: exponential, rate: 0.1, spawn: sign_up}
          orders: {dist: exponential, rate: 0.5, spawn: place_order}
          closing: {dist: constant, value: 100 s, max_events: 1, spawn: close_shop}
          # Sign-ups after closing, which start when close_shop turns the source on
          night: {dist: exponential, rate: 0.05, active: false, spawn: sign_up}

        tasks:
          sign_up:
            payload:
              customer_id: {gen: sequence, format: "c-{}"}
            # Lookups read the last 1,000 customers. Without it, they read the last million
            history: 1000
            # The finished record carries the customer id as its key
            key_field: customer_id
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
          finish:
            payload: {event_type: order_done}
          close_shop:
            payload: {event_type: shop_closed}
            # Written as the task finishes, and read as arg.closed_at by the tasks after it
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

        run: {until: 150 s}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/task_values.py"
        """The Values and Records page: the key of a task's records, the values a task draws, values
        read from earlier records, and values carried to the next task, in the Builder.

        tests/docs runs this file: the model runs unpaced for 150 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Next, SimulationContext
        from desflow.values import Template

        app = (
            SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=2, max_cap=4)
            .add_service("packing", dist="constant", value=1.5)
            # A sign-up every 10 s on average, an order every 2 s on average, and the end of the day
            .add_arrival("signups", dist="exponential", rate=0.1, spawn="sign_up")
            .add_arrival("orders", dist="exponential", rate=0.5, spawn="place_order")
            .add_arrival("closing", dist="constant", value=100, spawn="close_shop")
            # Sign-ups after closing, which start when close_shop turns the source on
            .add_arrival("night", dist="exponential", rate=0.05, active=False, spawn="sign_up")
        )


        customer = Template(
            {"customer_id": {"gen": "sequence", "format": "c-{}"}}, name="tasks.sign_up"
        )


        # The finished record carries the customer id as its key. A builder task keeps the
        # rows that a lookup reads only when it asks, with history
        @app.task(key_field="customer_id", history=1000)
        def sign_up(task_id):
            return customer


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


        @app.task()
        def finish(task_id):
            return {"event_type": "order_done"}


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
            # Written as the task finishes, and read as arg.closed_at by the tasks after it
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


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO)
            app.run(until=150)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/values-and-records/task_values_low_level.py"
        """Values that belong together, low-level API.

        Customers sign up and place orders. Each order is packed, and one in ten is packed again.
        The shop closes at 100 seconds, and night sign-ups start.
        Run it with: python task_values_low_level.py
        """

        import itertools
        from collections import defaultdict, deque

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            Next,
            Router,
            SimParameter,
            SimulationContext,
            Upstream,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # A sign-up every 10 s on average, and an order every 2 s on average
                "signups": DistributionConfig(dist="exponential", rate=0.1),
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                # Sign-ups after closing
                "night": DistributionConfig(dist="exponential", rate=0.05),
            },
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
        )


        class Shop:
            """The tasks of the shop, and what they remember."""

            def __init__(self, env, sampler):
                self.env = env
                self.sampler = sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.numbers = defaultdict(itertools.count)  # one count for each task
                # One packing in ten is done again
                self.route = Router(Next(weights={"pack": 1, "finish": 9}))
                self.route.rng = sampler.generator("route.pack")
                self.customers = []  # each sign-up adds one
                self.totals = deque(maxlen=10)  # the last ten
                self.running = 0.0
                self.is_open = {"night": False}  # an arrival that is off starts nobody

            def finish(self, task, task_id, key, value):
                """The record of a task that has finished, and its statistics."""
                self.env.publish_event(key, value, task=task, instance=task_id)
                self.env.stats.task_finished(task, task_id)

            def sign_up(self):
                task_id = next(self.numbers["sign_up"])
                customer_id = f"c-{task_id}"
                self.customers.append(customer_id)
                # The record carries the customer id as its key
                self.finish("sign_up", task_id, customer_id, {"customer_id": customer_id})


            def place_order(self, key):
                task_id = next(self.numbers["place_order"])
                if not self.customers:
                    return  # nobody has signed up yet, so there is no order
                draws = self.sampler.generator("tasks.place_order.vars.total")
                total = round(draws.uniform(5, 200), 2)
                self.totals.append(total)
                self.running += total
                draws = self.sampler.generator("tasks.place_order.payload.customer_id")
                customer_id = self.customers[draws.integers(len(self.customers))]
                value = {"customer_id": customer_id, "total": total}
                value["running_total"] = self.running
                self.finish("place_order", task_id, key, value)
                self.env.process(self.pack(key, total))


            def pack(self, key, total):
                # Drawn once for each order, so a second packing keeps the box
                boxes = self.sampler.generator("tasks.pack.vars_once.box")
                box = ["small", "large"][boxes.integers(2)]
                following = "pack"
                while following == "pack":
                    task_id = next(self.numbers["pack"])
                    self.report(task_id, key, "queued")
                    with self.packers.request() as request:
                        yield request
                        self.report(task_id, key, "started")
                        # Drawn for each packing, and published when it starts
                        weights = self.sampler.generator("tasks.pack.vars.weight")
                        weight = round(weights.uniform(0.5, 5), 1)
                        self.publish(task_id, key, {"weight": weight})
                        service = self.env.registry.get_config("Shop.service.packing")
                        yield self.env.timeout(self.sampler.sample(service))
                        fee = round(weight * 0.4, 2)
                        value = {"box": box, "weight": weight, "fee": fee, "total": total}
                        self.finish("pack", task_id, key, value)
                    following = self.route.choose(Upstream(task_id, key, {}, value))
                self.finish("finish", next(self.numbers["finish"]), key, DONE)


            def publish(self, task_id, key, value):
                self.env.publish_event(key, value, task="pack", instance=task_id)

            def report(self, task_id, key, status):
                """The record of a packing that waits or starts, and its statistics."""
                step = {"path_id": "Shop.service.packing", "sim_id": "Shop"}
                self.publish(task_id, key, {**step, "service": "packing", "status": status})
                stats = self.env.stats
                if status == "queued":
                    stats.task_queued("pack", task_id)
                else:
                    stats.task_started("pack", task_id)

            def close_shop(self):
                yield self.env.timeout(100.0)
                self.finish("close_shop", 0, "closing-1", {"event_type": "shop_closed"})
                self.is_open["night"] = True
                self.day_report(closed_at=self.env.now)

            def day_report(self, closed_at):
                mean_total = sum(self.totals) / len(self.totals)
                value = {"closed_at": closed_at, "mean_total": mean_total}
                self.finish("day_report", 0, "closing-1", value)


            def gap(self, arrival):
                config = self.env.registry.get_config(f"Shop.arrival.{arrival}")
                return self.env.timeout(self.sampler.sample(config))

            def signups(self):
                while True:
                    yield self.gap("signups")
                    self.sign_up()

            def orders(self):
                for number in itertools.count(1):
                    yield self.gap("orders")
                    self.place_order(f"orders-{number}")

            def night_signups(self):
                while True:
                    yield self.gap("night")
                    if self.is_open["night"]:
                        self.sign_up()


        DONE = {"event_type": "order_done"}


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            shop = Shop(env, sampler)
            sources = [shop.signups(), shop.orders(), shop.close_shop(), shop.night_signups()]
            return [env.process(source) for source in sources]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=150)
        ```

??? example "Use a Value from an Earlier Record"

    === "YAML"

        ```yaml title="docs/snippets/yaml/task_reads.yaml"
        # A task reads the finished records of other tasks to set how long it takes.
        # Run it with: desflow run task_reads.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 2}

        egress:
          - {type: Console}

        arrivals:
          orders: {initial: 3, dist: exponential, rate: 0.2, spawn: pack}

        tasks:
          pack:
            service_time: {gen: uniform, low: 1, high: 2, decimals: 1}
            payload:
              weight: {gen: uniform, low: 1.2, high: 5, decimals: 1}
              customer_id: {gen: integer, bounds: [1, 3]}
            next: deliver
          deliver:
            # The total weight of the last 5 packings over 2 kg, as seconds
            service_time:
              gen: aggregate
              task: pack
              path: weight
              last: 5
              where: weight > 2
              function: sum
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

        run: {until: 100 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/values-and-records/task_reads.py"
        """Tasks that read earlier records to set how long they take, builder API.

        Run it with: python task_reads.py
        """

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template, generator

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
        app.add_arrival("orders", initial=3, dist="exponential", rate=0.2, spawn="pack")


        packing = Template(
            {
                "weight": {"gen": "uniform", "low": 1.2, "high": 5, "decimals": 1},
                "customer_id": {"gen": "integer", "bounds": [1, 3]},
            },
            name="tasks.pack",
        )
        settling = Template(
            {"took": {"gen": "uniform", "low": 1, "high": 3, "decimals": 1}},
            name="tasks.settle",
        )


        # The packings that the tasks below read
        @app.task(
            service_time=generator({"gen": "uniform", "low": 1, "high": 2, "decimals": 1}),
            history=1000,
            next="deliver",
        )
        def pack(task_id):
            return packing


        # The total weight of the last 5 packings over 2 kg, as seconds
        TOTAL_WEIGHT = generator(
            {
                "gen": "aggregate",
                "task": "pack",
                "path": "weight",
                "last": 5,
                "where": "weight > 2",
                "function": "sum",
            }
        )
        # The newest weight of one customer, chosen from the newest row of each customer
        NEWEST_WEIGHT = generator(
            {
                "gen": "lookup",
                "task": "pack",
                "path": "weight",
                "strategy": "last",
                "latest_by": "customer_id",
            }
        )
        # Two past weights, drawn without replacement, mostly from the older part of the rows
        PAST_WEIGHT = {
            "gen": "lookup",
            "task": "pack",
            "path": "weight",
            "distinct": True,
            "histogram": [{"bin": 2, "frequency": 8}, {"bin": 8, "frequency": 2}],
        }
        TWO_WEIGHTS = generator(
            {
                "gen": "expr",
                "expr": "sum(weights)",
                "names": {"weights": {"gen": "repeat", "times": 2, "value": PAST_WEIGHT}},
            }
        )


        @app.task(service_time=TOTAL_WEIGHT, next="restock")
        def deliver(task_id):
            return {"event_type": "delivered"}


        @app.task(service_time=NEWEST_WEIGHT, next="inspect")
        def restock(task_id):
            return {"event_type": "restocked"}


        @app.task(service_time=TWO_WEIGHTS, next="settle")
        def inspect(task_id):
            return {"event_type": "inspected"}


        # As long as the last settling took, and 2 s for the first
        @app.task(
            service_time=generator({"gen": "previous", "path": "took", "default": 2}),
            next="finish",
        )
        def settle(task_id):
            return settling


        # As long as the settling that came before took
        @app.task(service_time=generator({"gen": "upstream", "path": "took"}))
        def finish(task_id):
            return {"event_type": "finished"}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/values-and-records/task_reads_low_level.py"
        """Tasks that read earlier records to set how long they take, low-level API.

        Run it with: python task_reads_low_level.py
        """

        import itertools
        from collections import defaultdict

        from desflow import ConsoleEgress, DistributionConfig, SimParameter, SimulationContext

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
        )


        class Shop:
            """The tasks of an order, and the records that they read."""

            def __init__(self, env, sampler):
                self.env = env
                self.sampler = sampler
                self.numbers = defaultdict(itertools.count)  # one count for each task
                self.weights = []  # of every packing, the newest last
                self.took = 2  # what the last settling took, and 2 s for the first

            def draw(self, name, low, high):
                """A number with one decimal, from a random sequence of its own."""
                return round(self.sampler.generator(f"tasks.{name}").uniform(low, high), 1)

            def task(self, name, key, seconds):
                """Starts a task and waits for its end. Returns what publishes its record."""
                env, task_id = self.env, next(self.numbers[name])
                env.publish_event(key, {"status": "started"}, task=name, instance=task_id)
                env.stats.task_started(name, task_id)
                yield env.timeout(seconds)

                def finish(value):
                    env.publish_event(key, value, task=name, instance=task_id)
                    env.stats.task_finished(name, task_id)

                return finish

            def two_past_weights(self):
                """Two different packings: 8 times in 10 from the oldest fifth of the rows."""
                draws = self.sampler.generator("tasks.inspect.service_time.names.weights.value")
                size, chosen = len(self.weights), []
                fifth = round(size / 5)
                while len(chosen) < 2:
                    oldest = draws.choice(2, p=[0.8, 0.2]) == 0
                    if oldest and fifth > 0:
                        index = draws.integers(fifth)
                    else:
                        index = fifth + draws.integers(size - fifth)
                    if index not in chosen:
                        chosen.append(index)
                return [self.weights[index] for index in chosen]

            def order(self, key):
                finish = yield from self.task("pack", key, self.draw("pack.service_time", 1, 2))
                weight = self.draw("pack.payload.weight", 1.2, 5)
                customers = self.sampler.generator("tasks.pack.payload.customer_id")
                finish({"weight": weight, "customer_id": int(customers.integers(1, 4))})
                self.weights.append(weight)

                # The total weight of the last 5 packings over 2 kg, as seconds
                heavy = [weight for weight in self.weights if weight > 2][-5:]
                finish = yield from self.task("deliver", key, sum(heavy))
                finish({"event_type": "delivered"})

                # The newest weight, which is also the newest one of its customer
                finish = yield from self.task("restock", key, self.weights[-1])
                finish({"event_type": "restocked"})

                finish = yield from self.task("inspect", key, sum(self.two_past_weights()))
                finish({"event_type": "inspected"})

                # As long as the last settling took
                finish = yield from self.task("settle", key, self.took)
                took = self.took = self.draw("settle.payload.took", 1, 3)
                finish({"took": took})

                # As long as the settling that came before took
                finish = yield from self.task("finish", key, took)
                finish({"event_type": "finished"})


        def orders(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                if number > 3:  # three orders are there at the start
                    yield env.timeout(sampler.sample(gap))
                env.process(shop.order(f"orders-{number}"))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            return [env.process(orders(env, sampler, Shop(env, sampler)))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=100)
        ```

??? example "Give Each Value Once"

    === "YAML"

        ```yaml title="docs/snippets/yaml/unique_reviews.yaml"
        # A unique value built from vars: each review text is new, and when a text repeats,
        # the task's vars are drawn again and the whole record is made again.
        #
        # Run it with: desflow run unique_reviews.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 7}

        egress:
          - {type: Console}

        arrivals:
          reviews: {initial: 6, spawn: review}

        tasks:
          review:
            vars:
              opener: {gen: one_of, choices: [The, My]}
              product: {gen: one_of, choices: [kettle, lamp, radio]}
            payload:
              number: {gen: sequence, start: 1}
              product: {gen: var, name: product}
              text: {gen: format, template: "{opener} {product} works.", unique: true}
        ```

    === "Builder"

        ```python title="docs/snippets/full/values-and-records/unique_reviews.py"
        """A unique value built from vars, builder API: each review text is new, and when a text
        repeats, the task's vars are drawn again and the whole record is made again.

        Run it with: python unique_reviews.py
        """

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_initial_arrival("reviews", 6, spawn="review")

        written = Template(
            {
                "number": {"gen": "sequence", "start": 1},
                "product": {"gen": "var", "name": "product"},
                "text": {
                    "gen": "format",
                    "template": "{opener} {product} works.",
                    "unique": True,
                },
            },
            name="tasks.review",
        )


        @app.task(
            vars={
                "opener": {"gen": "one_of", "choices": ["The", "My"]},
                "product": {"gen": "one_of", "choices": ["kettle", "lamp", "radio"]},
            }
        )
        def review(task_id):
            return written


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run()
        ```

    === "Low-level"

        ```python title="docs/snippets/full/values-and-records/unique_reviews_low_level.py"
        """A unique value built from others, low-level API: each review text is new, and when a
        text repeats, its opener and product are drawn again.

        Run it with: python unique_reviews_low_level.py
        """

        from desflow import ConsoleEgress, SimulationContext


        def review(env, sampler, number, seen):
            """Writes one review with a text that no review before it has."""
            openers = sampler.generator("tasks.review.vars.opener")
            products = sampler.generator("tasks.review.vars.product")
            for _ in range(1000):
                opener = ["The", "My"][openers.integers(2)]
                product = ["kettle", "lamp", "radio"][products.integers(3)]
                text = f"{opener} {product} works."
                if text not in seen:
                    break
            else:
                raise ValueError(f"no new text after {len(seen)} reviews")
            seen.add(text)
            key, task_id = f"reviews-{number}", number - 1
            env.publish_event(key, {"status": "started"}, task="review", instance=task_id)
            env.stats.task_started("review", task_id)
            yield env.timeout(0)
            value = {"number": number, "product": product, "text": text}
            env.publish_event(key, value, task="review", instance=task_id)
            env.stats.task_finished("review", task_id)


        def model(env, sampler):
            """Starts six reviews, and returns their processes."""
            seen = set()
            return [env.process(review(env, sampler, n, seen)) for n in range(1, 7)]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run()
        ```
