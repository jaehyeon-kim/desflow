# Task Flow, Routing and Rework

A task flow connects tasks: each finished task sends its entity to the next one. This page shows how to choose the next task by name, by a condition or at random, and how an entity carries attributes that every task can read.

[A Flow of Tasks](../../learn/shop-logic/flow-of-tasks.md) in the tutorial builds such a flow step by step.

---

## Fixed Next Task

Name it: `next: pack_order`. The order goes on when the task finishes. A task with no `next` is the last one.

---

## Route by a Condition

Give a list of conditions. desflow tries them from the top and takes the first that is true. `default` is for all the others:

=== "YAML"

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:condition"
    check_order:
      payload: {total: 80}
      # Rules are tried in order; the first match wins. Otherwise, use the default.
      next:
        when:
          - {condition: "level.stock == 0", task: backorder}
          - {condition: "payload.total >= 100 or attr.gift == 1", task: wrap_gift}
        default: pack_order
    ```

=== "Builder"

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-condition"
    # Rules are tried in order; the first match wins. Otherwise, use the default.
    @app.task(
        next=Next(
            when=[
                Rule(condition="level.stock == 0", task="backorder"),
                Rule(
                    condition="payload.total >= 100 or attr.gift == 1",
                    task="wrap_gift",
                ),
            ],
            default="pack_order",
        )
    )
    def check_order(task_id: int):
        return {"total": 80}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:condition"
    # The same rules as next, as a Router; choose() returns the next task's name
    route = Router(
        Next(
            when=[
                Rule(condition="level.stock == 0", task="backorder"),
                Rule(
                    condition="payload.total >= 100 or attr.gift == 1", task="wrap_gift"
                ),
            ],
            default="pack_order",
        )
    )

    def check_order(self, order, task_id):
        yield self.env.timeout(0)
        value = {"total": 80}
        self.finish("check_order", task_id, order, value)
        finished = Upstream(task_id, order.key, order.attributes, value)
        return self.route.choose(finished, self.env, levels={"stock": self.stock})
    ```

    A `Router` takes the same rules as `next`. When a task finishes, its process builds the `Upstream`, asks `route.choose(upstream, env, levels=...)` for the next task's name, and starts that task with the same entity. `env` lets a condition read `registry[...]` and `t`. `levels`, a mapping from store and container names to the objects, lets it read `level.<name>`.

Here an order waits for stock when the shelf is empty, an expensive order or a gift is wrapped, and the rest go straight to packing. **With no `default`, an order that matches nothing leaves.** So "30% are checked and the rest are sent" is one drawn field and one condition: give the payload `needs_check: {gen: boolean, p: 0.3}`, and write `next: {when: [{condition: payload.needs_check, task: check_order}]}`.

A condition can read the result of the task that just finished (`payload.`), the properties of the order (`attr.`), the stock (`level.`) and much more. [Expressions](../../reference/expressions.md#names) lists it all.

---

## Route at Random

Weights choose the next task at random, for example when one parcel in ten has to be packed again. Every order goes on to one of the tasks:

=== "YAML"

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:weights" hl_lines="7 8"
    pack_order:
      service: packing
      resource: packers
      get: {container: stock, amount: 1}
      payload: {event_type: order_packed}
      # A task drawn in proportion to its weight: one in ten is packed again
      next:
        weights: {ship_order: 9, pack_order: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-weights" hl_lines="6"
    # A task drawn in proportion to its weight: one in ten is packed again
    @app.task(
        service_id="packing",
        resource_id="packers",
        get=Transfer(container="stock", amount=1),
        next=Next(weights={"ship_order": 9, "pack_order": 1}),
    )
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:weights"
    # Weights draw from a generator: the routing task's own stream, as the builder's do
    self.after_packing = Router(Next(weights={"ship_order": 9, "pack_order": 1}))
    self.after_packing.rng = sampler.generator("route.pack_order")
    ```

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:pack"
    def pack_order(self, order, task_id):
        self.start("pack_order", task_id, order, "packing", "queued")
        with self.packers.request() as request:
            yield request
            yield self.stock.get(1)
            self.start("pack_order", task_id, order, "packing")
            yield self.work("packing")
            value = {"event_type": "order_packed"}
            self.finish("pack_order", task_id, order, value)
        finished = Upstream(task_id, order.key, order.attributes, value)
        return self.after_packing.choose(finished)
    ```

The weights are 9 and 1, so nine in ten are shipped. They need not add up to 10 or 100.

**Work that comes back adds load.** One order in ten is packed twice, one in a hundred three times, and so on. That is 1 ÷ 0.9 = 1.11 packings for each order, so the packers have 11% more work than there are orders. Include it when you choose the number of packers.

A weight can also be an expression, such as `pack_order: "attr.rework"`, which is read each time the task finishes. `desflow explain` cannot work out the load of such a flow before the run.

---

## Attributes of an Entity

Facts that belong to the order and not to one task, such as whether it is a gift, are its **attributes**. The arrival sets them at the start, and a task changes them with `set` when it finishes:

=== "YAML"

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:attributes"
    arrivals:
      # Each order starts with these attributes, read as attr.gift
      # An order every 2 s on average (rate 0.5)
      orders:
        dist: exponential
        rate: 0.5
        spawn: check_order
        attributes: {gift: 0}
      # A gift order every 10 s on average (rate 0.1)
      gifts:
        dist: exponential
        rate: 0.1
        spawn: check_order
        attributes: {gift: 1}
    ```

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:set"
    # Applied to the order's attributes when the task finishes
    set: {backordered: 1}
    ```

    A task's `attributes` list adds the named attributes to a mapping payload, as `ship_order` does in the [full blueprint](#full-files).

=== "Builder"

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-attributes"
    # Each order starts with these attributes, read as attr.gift
    # An order every 2 s on average (rate 0.5)
    app.add_arrival(
        "orders", dist="exponential", rate=0.5, spawn="check_order", attributes={"gift": 0}
    )
    # A gift order every 10 s on average (rate 0.1)
    app.add_arrival(
        "gifts", dist="exponential", rate=0.1, spawn="check_order", attributes={"gift": 1}
    )
    ```

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-set"
    # `set` is applied to the order's attributes when the task finishes
    @app.task(service_id="supplying", set={"backordered": 1}, next="check_order")
    def backorder(task_id: int):
        return {"event_type": "order_backordered"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:attributes"
    # Each order starts with these attributes
    ATTRIBUTES = {"orders": {"gift": 0}, "gifts": {"gift": 1}}


    def arrivals(env, sampler, shop, name, task):
        """Starts an entity at each arrival of `name`, with a copy of its attributes."""
        gap = env.registry.get_config(f"Shop.arrival.{name}")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            order = Entity(f"{name}-{number}", name, dict(ATTRIBUTES.get(name, {})))
            env.process(shop.flow(task, order))
    ```

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:set"
    def backorder(self, order, task_id):
        self.start("backorder", task_id, order, "supplying")
        yield self.work("supplying")
        self.finish("backorder", task_id, order, {"event_type": "order_backordered"})
        order.attributes["backordered"] = 1  # changed when the task finishes
        return "check_order"
    ```

Attributes are not published on their own. Add them to a record when you want to see them there.

---

## Trace One Entity

Every record of an order has the same key, from its first task to its last. The key is the name of the arrival and a number: `gifts-5` is the fifth gift order. These are the records its tasks wrote when they finished:

<!-- records: gift-flow -->
```text
[EVT] {'sim_ts': 33.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'check_order', 'instance': 17, 'value': {'total': 80}}
[EVT] {'sim_ts': 36.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'wrap_gift', 'instance': 3, 'value': {'event_type': 'gift_wrapped'}}
[EVT] {'sim_ts': 38.05388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'pack_order', 'instance': 12, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 39.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'pack_order', 'instance': 13, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 39.55388955498106, 'timestamp': '...', 'key': 'gifts-5', 'task': 'ship_order', 'instance': 11, 'value': {'event_type': 'order_shipped', 'gift': 1, 'backordered': None}}
```

It was wrapped, packed twice and shipped. It never waited for stock, so `backordered` is `None`.

In Kafka, records with the same key stay in order, so a program that reads them sees the steps of one order as they happened. To choose the key yourself:

=== "YAML"

    Give the arrival a `key`, which is text, a number or a generator:

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:key"
    # Keys ret-00001, ret-00002 instead of returns-1
    # A return every 20 s on average (rate 0.05)
    returns:
      dist: exponential
      rate: 0.05
      key: {gen: sequence, start: 1, format: "ret-{:05d}"}
      spawn: inspect_return
    ```

=== "Builder"

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-key"
    # Keys ret-00001, ret-00002 instead of returns-1, from the counter, which starts at 1
    # A return every 20 s on average (rate 0.05)
    app.add_arrival(
        "returns",
        dist="exponential",
        rate=0.05,
        spawn="inspect_return",
        key=lambda n: f"ret-{n:05d}",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:keys"
    def returns(env, sampler, shop):
        gap = env.registry.get_config("Shop.arrival.returns")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            # ret-00001, ret-00002 instead of returns-1
            order = Entity(f"ret-{number:05d}", "returns")
            env.process(shop.flow("inspect_return", order))
    ```

---

## Read the Previous Task

A task can use the result of the one that sent the order to it. This is its **upstream**:

=== "YAML"

    A blueprint task has no function to declare `upstream`. Its `payload` names the attributes it carries, its generators read the finished task's payload as `{gen: upstream, path: <field>}`, and an expression reads it as `upstream.<field>`. Its `next` conditions read the finished task's payload as `payload.<field>` and the entity's attributes as `attr.<name>`:

    ```yaml title="docs/snippets/full/task-flow/task_flow.yaml:upstream"
    inspect_return:
      payload: {ok: false, paid: 80}
      next:
        when:
          - {condition: not payload.ok, task: refund}
    refund:
      payload:
        event_type: refunded
        # A field of the payload of inspect_return
        amount: {gen: upstream, path: paid}
    ```

=== "Builder"

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-upstream"
    # A rule can also be a function of the Upstream, returning a task name or None
    @app.task(next=lambda upstream: None if upstream.payload["ok"] else "refund")
    def inspect_return(task_id: int):
        return {"ok": False, "paid": 80}


    # A function declaring `upstream` receives what the previous task handed on
    @app.task()
    def refund(task_id: int, upstream):
        return {"event_type": "refunded", "amount": upstream.payload["paid"]}
    ```

    ```python title="docs/snippets/full/task-flow/task_flow.py:builder-entity"
    # A function declaring `entity` receives the order itself; a payload includes attributes
    # only when it asks
    @app.task()
    def ship_order(task_id: int, entity):
        return {
            "event_type": "order_shipped",
            "gift": entity.attributes.get("gift"),
            "backordered": entity.attributes.get("backordered"),
        }
    ```

=== "Low-level"

    A low-level process holds the order and its attributes itself. It can build an `Upstream` and call `Router.choose`, as in [Route by a Condition](#route-by-a-condition), or decide the next step in plain Python:

    ```python title="docs/snippets/full/task-flow/task_flow_low_level.py:upstream"
    def inspect_return(self, order, task_id):
        """Inspects a return, and then hands what was paid to the refund."""
        yield self.env.timeout(0)
        found = {"ok": False, "paid": 80}
        self.finish("inspect_return", task_id, order, found)
        if not found["ok"]:
            self.refund(order, next(self.numbers["refund"]), amount=found["paid"])

    def refund(self, order, task_id, amount):
        value = {"event_type": "refunded", "amount": amount}
        self.finish("refund", task_id, order, value)
    ```

The first task of a flow has no upstream. A task that is reached because the one before failed or the customer gave up can read why, as `upstream.status` and `upstream.reason`.

---

## Rules and Limits

- **A rule sees what `set` changed.** `set` is applied first and the rules are read after it. The [`on` actions](../tasks-and-processes/actions-on-events.md) run later, so a rule does not see what they change.
- **No time passes between tasks.** The next one starts at the same moment of the simulation. If it needs a packer, it waits in the queue like any other.
- **A loop needs time.** If tasks send an order in a loop and none of them takes any time, the clock never moves. desflow stops such a run after 10,000 rounds and names the tasks.
- **Invalid weights stop the run:** a weight below 0, a text, or weights that add up to 0.
- **One order has one next task.** To split an order into several, let a task [`spawn`](../tasks-and-processes/signals-and-waiting.md#start-a-process-without-waiting) others. To put several together, use [`batch`](../../how-to/modelling/serve-entities-together.md).

---

## Example: A Flow of Tasks

In the `flow` example, orders are picked, gift orders are wrapped, one parcel in ten is packed again, and every order is shipped. Wrapping and shipping are timed steps. It needs no Docker service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api yaml
        cd flow/yaml

        # 3. Find the bottleneck, with no run
        desflow explain flow.yaml

        # 4. Run it
        desflow run flow.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api yaml
        cd flow/yaml

        # 3. Find the bottleneck, with no run
        desflow explain flow.yaml

        # 4. Run it
        desflow run flow.yaml
        ```

    ```yaml title="examples/yaml/flow.yaml:routes"
    tasks:
      pick:
        service: picking
        resource: pickers
        payload: {event_type: order_picked}
        # The first rule that holds wins; default catches the rest.
        next:
          when:
            - {condition: "attr.gift == 1", task: wrap}
          default: pack
      wrap:
        # A timed step: a service and no resource, so no queued event and no wait.
        service: wrapping
        payload: {event_type: gift_wrapped}
        # Applied to the entity's attributes when the task finishes.
        set: {wrapped: 1}
        next: pack
      pack:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
        # Drawn from this task's own random sequence: one parcel in ten is packed again.
        next:
          weights: {ship: 9, pack: 1}
    ```

    The whole file is in [Full Files](#full-files).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api builder
        cd flow/builder

        # 3. Run it
        uv run --no-project --with desflow flow_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api builder
        cd flow/builder

        # 3. Run it
        python flow_example.py
        ```

    ```python title="examples/builder/flow_example.py:routes"
    @app.task(
        service_id="picking",
        resource_id="pickers",
        # The first rule that holds wins; default catches the rest
        next=Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack"),
    )
    def pick(task_id, context):
        """Picks the order's items."""
        return {"event_type": "order_picked"}


    # A timed step: a service and no resource, so no queued event and no wait.
    # `set` is applied to the entity's attributes when the task finishes.
    @app.task(service_id="wrapping", set={"wrapped": 1}, next="pack")
    def wrap(task_id, context):
        """Wraps a gift."""
        return {"event_type": "gift_wrapped"}


    # Drawn from this task's own random sequence: one parcel in ten is packed again
    @app.task(
        service_id="packing",
        resource_id="packers",
        next=Next(weights={"ship": 9, "pack": 1}),
    )
    def pack(task_id, context):
        """Packs the order."""
        return {"event_type": "order_packed"}
    ```

    The whole file is in [Full Files](#full-files).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get flow --api low-level
        cd flow/low-level

        # 3. Run it
        uv run --no-project --with desflow flow_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get flow --api low-level
        cd flow/low-level

        # 3. Run it
        python flow_example.py
        ```

    ```python title="examples/low-level/flow_example.py:routes"
    ROUTES = {
        "pick": Router(
            Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack")
        ),
        "wrap": Router("pack"),
        # Weights draw from a generator, set in processes()
        "pack": Router(Next(weights={"ship": 9, "pack": 1})),
        "ship": Router(None),
    }
    SETS = {"wrap": {"wrapped": 1}}
    ```

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Route by a Condition"

    === "YAML"

        ```yaml title="docs/snippets/full/task-flow/task_flow.yaml"
        # Orders are checked, perhaps wrapped as a gift, packed, sometimes packed again, and
        # shipped. They wait for a delivery when the stock is empty. Returns are inspected.
        # Run it with: desflow run task_flow.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 2, max_cap: 4}

        containers:
          stock: {current_cap: 100, max_cap: 100, level: 10}

        services:
          packing: {dist: constant, value: 1.5 s}
          wrapping: {dist: constant, value: 3 s}
          supplying: {dist: constant, value: 30 s}

        arrivals:
          # Each order starts with these attributes, read as attr.gift
          # An order every 2 s on average (rate 0.5)
          orders:
            dist: exponential
            rate: 0.5
            spawn: check_order
            attributes: {gift: 0}
          # A gift order every 10 s on average (rate 0.1)
          gifts:
            dist: exponential
            rate: 0.1
            spawn: check_order
            attributes: {gift: 1}
          deliveries: {dist: constant, value: 30 s, spawn: restock}
          # Keys ret-00001, ret-00002 instead of returns-1
          # A return every 20 s on average (rate 0.05)
          returns:
            dist: exponential
            rate: 0.05
            key: {gen: sequence, start: 1, format: "ret-{:05d}"}
            spawn: inspect_return

        tasks:
          check_order:
            payload: {total: 80}
            # Rules are tried in order; the first match wins. Otherwise, use the default.
            next:
              when:
                - {condition: "level.stock == 0", task: backorder}
                - {condition: "payload.total >= 100 or attr.gift == 1", task: wrap_gift}
              default: pack_order
          backorder:
            service: supplying
            # Applied to the order's attributes when the task finishes
            set: {backordered: 1}
            payload: {event_type: order_backordered}
            next: check_order
          wrap_gift:
            service: wrapping
            payload: {event_type: gift_wrapped}
            next: pack_order
          pack_order:
            service: packing
            resource: packers
            get: {container: stock, amount: 1}
            payload: {event_type: order_packed}
            # A task drawn in proportion to its weight: one in ten is packed again
            next:
              weights: {ship_order: 9, pack_order: 1}
          restock:
            put: {container: stock, amount: 20}
            payload: {event_type: stock_delivered}
          ship_order:
            payload: {event_type: order_shipped}
            # A payload includes attributes only when it names them
            attributes: [gift, backordered]
          inspect_return:
            payload: {ok: false, paid: 80}
            next:
              when:
                - {condition: not payload.ok, task: refund}
          refund:
            payload:
              event_type: refunded
              # A field of the payload of inspect_return
              amount: {gen: upstream, path: paid}

        run: {until: 2 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/task-flow/task_flow.py"
        """An order that is checked, wrapped, packed and shipped, builder API.

        Gifts are wrapped, one order in ten is packed again, and orders wait for a delivery when
        the stock is empty. Returns are inspected.
        Run it with: python task_flow.py
        """

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Transfer

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=2, max_cap=4)
        app.add_container("stock", current_cap=100, max_cap=100, level=10)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_service("wrapping", dist="constant", value=3)
        app.add_service("supplying", dist="constant", value=30)
        # Each order starts with these attributes, read as attr.gift
        # An order every 2 s on average (rate 0.5)
        app.add_arrival(
            "orders", dist="exponential", rate=0.5, spawn="check_order", attributes={"gift": 0}
        )
        # A gift order every 10 s on average (rate 0.1)
        app.add_arrival(
            "gifts", dist="exponential", rate=0.1, spawn="check_order", attributes={"gift": 1}
        )
        app.add_arrival("deliveries", dist="constant", value=30, spawn="restock")
        # Keys ret-00001, ret-00002 instead of returns-1, from the counter, which starts at 1
        # A return every 20 s on average (rate 0.05)
        app.add_arrival(
            "returns",
            dist="exponential",
            rate=0.05,
            spawn="inspect_return",
            key=lambda n: f"ret-{n:05d}",
        )


        # Rules are tried in order; the first match wins. Otherwise, use the default.
        @app.task(
            next=Next(
                when=[
                    Rule(condition="level.stock == 0", task="backorder"),
                    Rule(
                        condition="payload.total >= 100 or attr.gift == 1",
                        task="wrap_gift",
                    ),
                ],
                default="pack_order",
            )
        )
        def check_order(task_id: int):
            return {"total": 80}


        # `set` is applied to the order's attributes when the task finishes
        @app.task(service_id="supplying", set={"backordered": 1}, next="check_order")
        def backorder(task_id: int):
            return {"event_type": "order_backordered"}


        @app.task(service_id="wrapping", next="pack_order")
        def wrap_gift(task_id: int):
            return {"event_type": "gift_wrapped"}


        # A task drawn in proportion to its weight: one in ten is packed again
        @app.task(
            service_id="packing",
            resource_id="packers",
            get=Transfer(container="stock", amount=1),
            next=Next(weights={"ship_order": 9, "pack_order": 1}),
        )
        def pack_order(task_id: int):
            return {"event_type": "order_packed"}


        # A function declaring `entity` receives the order itself; a payload includes attributes
        # only when it asks
        @app.task()
        def ship_order(task_id: int, entity):
            return {
                "event_type": "order_shipped",
                "gift": entity.attributes.get("gift"),
                "backordered": entity.attributes.get("backordered"),
            }


        @app.task(put=Transfer(container="stock", amount=20))
        def restock(task_id: int):
            return {"event_type": "stock_delivered"}


        # A rule can also be a function of the Upstream, returning a task name or None
        @app.task(next=lambda upstream: None if upstream.payload["ok"] else "refund")
        def inspect_return(task_id: int):
            return {"ok": False, "paid": 80}


        # A function declaring `upstream` receives what the previous task handed on
        @app.task()
        def refund(task_id: int, upstream):
            return {"event_type": "refunded", "amount": upstream.payload["paid"]}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/task-flow/task_flow_low_level.py"
        """An order that is checked, wrapped, packed and shipped, low-level API.

        Gifts are wrapped, one order in ten is packed again, and orders wait for a delivery when
        the stock is empty. Returns are inspected.
        Run it with: python task_flow_low_level.py
        """

        import itertools
        from collections import defaultdict

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            ContainerConfig,
            DistributionConfig,
            DynamicContainer,
            DynamicResource,
            Entity,
            Next,
            Router,
            Rule,
            SimParameter,
            SimulationContext,
            Upstream,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                "gifts": DistributionConfig(dist="exponential", rate=0.1),
                "deliveries": DistributionConfig(dist="constant", value=30),
                "returns": DistributionConfig(dist="exponential", rate=0.05),
            },
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
                "wrapping": DistributionConfig(dist="constant", value=3),
                "supplying": DistributionConfig(dist="constant", value=30),
            },
            resources={"packers": CapacityConfig(current_cap=2, max_cap=4)},
            containers={"stock": ContainerConfig(current_cap=100, max_cap=100, level=10)},
        )


        class Shop:
            """The tasks. Each takes the order, and returns the name of the next task."""

            def __init__(self, env, sampler):
                self.env = env
                self.sampler = sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.stock = DynamicContainer(env, "Shop", "stock")
                self.numbers = defaultdict(itertools.count)  # one count for each task
                # Weights draw from a generator: the routing task's own stream, as the builder's do
                self.after_packing = Router(Next(weights={"ship_order": 9, "pack_order": 1}))
                self.after_packing.rng = sampler.generator("route.pack_order")

            def flow(self, task, order):
                """Takes an order from task to task, until there is no next one."""
                while task is not None:
                    task = yield from getattr(self, task)(order, next(self.numbers[task]))

            def start(self, task, task_id, order, service, status="started"):
                """The record of a task that waits or starts, and its statistics."""
                step = {"path_id": f"Shop.service.{service}", "sim_id": "Shop"}
                value = {**step, "service": service, "status": status}
                self.env.publish_event(order.key, value, task=task, instance=task_id)
                stats = self.env.stats
                (stats.task_queued if status == "queued" else stats.task_started)(task, task_id)

            def finish(self, task, task_id, order, value):
                """The record of a task that has finished, and its statistics."""
                self.env.publish_event(order.key, value, task=task, instance=task_id)
                self.env.stats.task_finished(task, task_id)

            def work(self, service):
                """The time that a service takes."""
                config = self.env.registry.get_config(f"Shop.service.{service}")
                return self.env.timeout(self.sampler.sample(config))

            # The same rules as next, as a Router; choose() returns the next task's name
            route = Router(
                Next(
                    when=[
                        Rule(condition="level.stock == 0", task="backorder"),
                        Rule(
                            condition="payload.total >= 100 or attr.gift == 1", task="wrap_gift"
                        ),
                    ],
                    default="pack_order",
                )
            )

            def check_order(self, order, task_id):
                yield self.env.timeout(0)
                value = {"total": 80}
                self.finish("check_order", task_id, order, value)
                finished = Upstream(task_id, order.key, order.attributes, value)
                return self.route.choose(finished, self.env, levels={"stock": self.stock})


            def backorder(self, order, task_id):
                self.start("backorder", task_id, order, "supplying")
                yield self.work("supplying")
                self.finish("backorder", task_id, order, {"event_type": "order_backordered"})
                order.attributes["backordered"] = 1  # changed when the task finishes
                return "check_order"


            def wrap_gift(self, order, task_id):
                self.start("wrap_gift", task_id, order, "wrapping")
                yield self.work("wrapping")
                self.finish("wrap_gift", task_id, order, {"event_type": "gift_wrapped"})
                return "pack_order"

            def pack_order(self, order, task_id):
                self.start("pack_order", task_id, order, "packing", "queued")
                with self.packers.request() as request:
                    yield request
                    yield self.stock.get(1)
                    self.start("pack_order", task_id, order, "packing")
                    yield self.work("packing")
                    value = {"event_type": "order_packed"}
                    self.finish("pack_order", task_id, order, value)
                finished = Upstream(task_id, order.key, order.attributes, value)
                return self.after_packing.choose(finished)


            def ship_order(self, order, task_id):
                yield self.env.timeout(0)
                value = {
                    "event_type": "order_shipped",
                    "gift": order.attributes.get("gift"),
                    "backordered": order.attributes.get("backordered"),
                }
                self.finish("ship_order", task_id, order, value)

            def restock(self, delivery, task_id):
                yield self.stock.put(20)
                self.finish("restock", task_id, delivery, {"event_type": "stock_delivered"})

            def inspect_return(self, order, task_id):
                """Inspects a return, and then hands what was paid to the refund."""
                yield self.env.timeout(0)
                found = {"ok": False, "paid": 80}
                self.finish("inspect_return", task_id, order, found)
                if not found["ok"]:
                    self.refund(order, next(self.numbers["refund"]), amount=found["paid"])

            def refund(self, order, task_id, amount):
                value = {"event_type": "refunded", "amount": amount}
                self.finish("refund", task_id, order, value)


        # Each order starts with these attributes
        ATTRIBUTES = {"orders": {"gift": 0}, "gifts": {"gift": 1}}


        def arrivals(env, sampler, shop, name, task):
            """Starts an entity at each arrival of `name`, with a copy of its attributes."""
            gap = env.registry.get_config(f"Shop.arrival.{name}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                order = Entity(f"{name}-{number}", name, dict(ATTRIBUTES.get(name, {})))
                env.process(shop.flow(task, order))


        def returns(env, sampler, shop):
            gap = env.registry.get_config("Shop.arrival.returns")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                # ret-00001, ret-00002 instead of returns-1
                order = Entity(f"ret-{number:05d}", "returns")
                env.process(shop.flow("inspect_return", order))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            shop = Shop(env, sampler)
            return [
                env.process(arrivals(env, sampler, shop, "orders", "check_order")),
                env.process(arrivals(env, sampler, shop, "gifts", "check_order")),
                env.process(arrivals(env, sampler, shop, "deliveries", "restock")),
                env.process(returns(env, sampler, shop)),
            ]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="2 min")
        ```

??? example "Example: A Flow of Tasks"

    === "YAML"

        ```yaml title="examples/yaml/flow.yaml"
        # A flow of tasks in YAML: pick, wrap gifts, pack, then ship.
        #
        # The YAML version of flow_example.py, which --api builder downloads. Each order is an
        # entity with a key, such as orders-1 or gifts-1, that every event of every task it
        # passes through carries. Gift orders carry the attribute gift: 1 and are wrapped after
        # picking; the others go straight to packing. One parcel in ten fails its check and is
        # packed again, and wrapping and shipping are timed steps, which use no resource.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run flow.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          pickers: {current_cap: 2, max_cap: 4}
          packers: {current_cap: 2, max_cap: 4}

        services:
          # Two exponential steps in a row (Erlang): a mean of 2 seconds, less variable.
          picking: {dist: gamma, shape: 2, scale: 1}
          wrapping: {dist: constant, value: 3 s}
          packing: {dist: lognormal, mean: 2.5, std: 1}
          # Shipping times taken from data: 6 in 10 take 5 seconds.
          shipping: {dist: empirical, values: [5 s, 10 s, 30 s], weights: [6, 3, 1]}

        arrivals:
          # Each entity starts with these attributes, read as attr.<name>.
          orders:
            dist: exponential
            rate: 0.4
            spawn: pick
            attributes: {gift: 0}
          gifts:
            dist: exponential
            rate: 0.1
            spawn: pick
            attributes: {gift: 1}

        tasks:
          pick:
            service: picking
            resource: pickers
            payload: {event_type: order_picked}
            # The first rule that holds wins; default catches the rest.
            next:
              when:
                - {condition: "attr.gift == 1", task: wrap}
              default: pack
          wrap:
            # A timed step: a service and no resource, so no queued event and no wait.
            service: wrapping
            payload: {event_type: gift_wrapped}
            # Applied to the entity's attributes when the task finishes.
            set: {wrapped: 1}
            next: pack
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # Drawn from this task's own random sequence: one parcel in ten is packed again.
            next:
              weights: {ship: 9, pack: 1}
          ship:
            service: shipping
            payload: {event_type: order_shipped}
            # A payload includes attributes only when it names them.
            attributes: [gift, wrapped]

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/builder/flow_example.py"
        """A flow of tasks, builder API: pick, wrap gifts, pack, then ship.

        Each order is an entity with a key, such as `orders-1` or `gifts-1`, that every
        event of every task it passes through carries. Gift orders carry the attribute
        `gift: 1` and are wrapped after picking; the others go straight to packing. One
        parcel in ten fails its check and is packed again, and wrapping and shipping are
        timed steps, which use no resource.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("pickers", current_cap=2, max_cap=4)
            .add_resource("packers", current_cap=2, max_cap=4)
            # Two exponential steps in a row (Erlang): a mean of 2 seconds, less variable
            .add_service("picking", dist="gamma", shape=2, scale=1)
            .add_service("wrapping", dist="constant", value=3)
            .add_service("packing", dist="lognormal", mean=2.5, std=1)
            # Shipping times taken from data: 6 in 10 take 5 seconds
            .add_service("shipping", dist="empirical", values=[5, 10, 30], weights=[6, 3, 1])
            # Each entity starts with these attributes, read as attr.<name>
            .add_arrival("orders", dist="exponential", rate=0.4, attributes={"gift": 0})
            .add_arrival("gifts", dist="exponential", rate=0.1, attributes={"gift": 1})
        )


        @app.task(
            service_id="picking",
            resource_id="pickers",
            # The first rule that holds wins; default catches the rest
            next=Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack"),
        )
        def pick(task_id, context):
            """Picks the order's items."""
            return {"event_type": "order_picked"}


        # A timed step: a service and no resource, so no queued event and no wait.
        # `set` is applied to the entity's attributes when the task finishes.
        @app.task(service_id="wrapping", set={"wrapped": 1}, next="pack")
        def wrap(task_id, context):
            """Wraps a gift."""
            return {"event_type": "gift_wrapped"}


        # Drawn from this task's own random sequence: one parcel in ten is packed again
        @app.task(
            service_id="packing",
            resource_id="packers",
            next=Next(weights={"ship": 9, "pack": 1}),
        )
        def pack(task_id, context):
            """Packs the order."""
            return {"event_type": "order_packed"}


        @app.task(service_id="shipping")
        def ship(task_id, context, entity):
            """Ships the order. A payload includes attributes only when it asks for them."""
            return {
                "event_type": "order_shipped",
                "gift": entity.attributes.get("gift"),
                "wrapped": entity.attributes.get("wrapped"),
            }


        def order_loop(arrival):
            """Spawns a pick task for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    # One counter per task, shared by both arrivals and by next
                    context.spawn(pick(context.next_instance("pick"), context, entity=entity))

            return loop


        app.arrival_loop("orders")(order_loop("orders"))
        app.arrival_loop("gifts")(order_loop("gifts"))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/flow_example.py"
        """A flow of tasks, low-level API: pick, wrap gifts, pack, then ship.

        The low-level version of `builder/flow_example.py`. Each order is an `Entity` whose key,
        such as `orders-1`, every event carries, with the task's name and instance id. A
        `Router` per task takes the same rules as the builder's `next` and returns the name
        of the task to start: gift orders are wrapped after picking, and one parcel in ten
        is packed again. Wrapping and shipping are timed steps, which use no resource.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import contextlib
        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Entity,
            Next,
            Router,
            Rule,
            Sampler,
            SimParameter,
            Upstream,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.4),
                "gifts": DistributionConfig(dist="exponential", rate=0.1),
            },
            service={
                "picking": DistributionConfig(dist="gamma", shape=2, scale=1),
                "wrapping": DistributionConfig(dist="constant", value=3),
                "packing": DistributionConfig(dist="lognormal", mean=2.5, std=1),
                "shipping": DistributionConfig(
                    dist="empirical", values=[5, 10, 30], weights=[6, 3, 1]
                ),
            },
            resources={
                "pickers": CapacityConfig(current_cap=2, max_cap=4),
                "packers": CapacityConfig(current_cap=2, max_cap=4),
            },
        )
        ATTRIBUTES = {"orders": {"gift": 0}, "gifts": {"gift": 1}}

        # Each task's service, its resource (None for a timed step), and what follows it
        TASKS = {
            "pick": ("picking", "pickers"),
            "wrap": ("wrapping", None),
            "pack": ("packing", "packers"),
            "ship": ("shipping", None),
        }
        ROUTES = {
            "pick": Router(
                Next(when=[Rule(condition="attr.gift == 1", task="wrap")], default="pack")
            ),
            "wrap": Router("pack"),
            # Weights draw from a generator, set in processes()
            "pack": Router(Next(weights={"ship": 9, "pack": 1})),
            "ship": Router(None),
        }
        SETS = {"wrap": {"wrapped": 1}}


        def payload(name, entity):
            """Each task's finished payload; ship asks for two attributes."""
            if name == "ship":
                return {
                    "event_type": "order_shipped",
                    "gift": entity.attributes.get("gift"),
                    "wrapped": entity.attributes.get("wrapped"),
                }
            events = {"pick": "order_picked", "wrap": "gift_wrapped", "pack": "order_packed"}
            return {"event_type": events[name]}


        def task(env, sampler, shop, name, entity, task_id, counters):
            """Runs one task for an entity, then the task its router chooses, in the same process."""
            service, resource = TASKS[name]
            path_id = f"Shop.service.{service}"

            def publish(value):
                env.publish_event(entity.key, value, task=name, instance=task_id)

            if resource is not None:
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": service,
                        "status": "queued",
                    }
                )
            unit = shop[resource].request() if resource else contextlib.nullcontext()
            with unit as req:
                if req is not None:
                    yield req
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": service,
                        "status": "started",
                    }
                )
                finished = payload(name, entity)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish(finished)

            entity.attributes.update(SETS.get(name, {}))
            upstream = Upstream(task_id, entity.key, entity.attributes, finished)
            following = ROUTES[name].choose(upstream, env)
            if following is not None:
                instance = next(counters[following])
                yield from task(env, sampler, shop, following, entity, instance, counters)


        def order_generator(env, sampler, shop, arrival, counters):
            """Starts an entity for every arrival, keyed orders-1, gifts-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                entity = Entity(f"{arrival}-{number}", arrival, dict(ATTRIBUTES[arrival]))
                instance = next(counters["pick"])
                env.process(task(env, sampler, shop, "pick", entity, instance, counters))


        def build(env):
            """Builds the pickers and packers."""
            return {
                "pickers": DynamicResource(env, "Shop", "pickers"),
                "packers": DynamicResource(env, "Shop", "packers"),
            }


        def processes(env, sampler, shop):
            """The two arrivals, sharing one counter per task with the routing."""
            # One random sequence of its own for pack's routing, as the builder uses
            ROUTES["pack"].rng = sampler.generator("route.pack")
            counters = {name: itertools.count() for name in TASKS}
            return [
                order_generator(env, sampler, shop, "orders", counters),
                order_generator(env, sampler, shop, "gifts", counters),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            shop = build(env)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
