# Start with Open Work

It is ten in the morning, and four orders are in the shop. When will they be done? A normal run starts with an empty shop and cannot tell you. With `start_state`, it starts with the orders that are there now.

---

## List the Open Orders

=== "YAML"

    ```yaml title="docs/snippets/yaml/start_state.yaml:state"
    start_state:
      entities:
        # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
        - {key: order-16, task: pack_order, in_service: 4 min, unit: ben}
        - {key: order-17, task: pack_order, in_service: 2 min, unit: ana}
        # Waiting for a packer; the longest wait is served first
        - key: order-18
          task: pack_order
          waiting: 20 min
          attributes: {amount: 300}
        # Waiting for two child flows, one of which has ended
        - key: order-19
          task: checks
          branches:
            stock: done
            credit: {task: check_credit, in_service: 1 min}
    ```

    The entities can also be in a JSON Lines file, which a program can write each morning:

    ```yaml title="docs/snippets/yaml/start_state_file.yaml:state"
    start_state:
      entities: start_state_orders.jsonl  # one entity on each line, relative to this file
    ```

    A child flow can wait for child flows of its own, so `branches` nest. `args` gives the names that a task reads as `arg.<name>`, which the parent or an earlier task would have passed:

    ```yaml title="docs/snippets/yaml/start_state_nested.yaml:state"
    start_state:
      entities:
        # Its invoice is written, and its two boxes are at different places
        - key: order-7
          arrival: orders
          task: prepare
          branches:
            invoice: done
            parcel:
              task: collect
              branches:
                large:
                  task: fill
                  args: {box: large}
                  in_service: 2 min
                  unit: cy
                small:
                  task: fill
                  args: {box: small}
                  waiting: 6 min
        # A return whose reason was noted before it came to this task
        - key: return-3
          arrival: returns
          task: inspect
          args: {reason: broken}
          waiting: 3 min
    ```

=== "Builder"

    ```python title="docs/snippets/pages/start_state.py:state"
    app.add_start_state(
        [
            # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
            StartEntity(key="order-16", task="pack_order", in_service="4 min", unit="ben"),
            StartEntity(key="order-17", task="pack_order", in_service="2 min", unit="ana"),
            # Waiting for a packer; the longest wait is served first
            StartEntity(
                key="order-18",
                task="pack_order",
                waiting="20 min",
                attributes={"amount": 300},
            ),
            # Waiting for two child flows, one of which has ended
            StartEntity(
                key="order-19",
                task="checks",
                branches={
                    "stock": "done",
                    "credit": StartPlace(task="check_credit", in_service="1 min"),
                },
            ),
        ]
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:open-work"
    def pack_order(env, key, left=300):
        with packers.request() as request:
            yield request
            yield env.timeout(left)
        env.publish_event(key, {"event_type": "order_packed"})

    # In service first, with the time each has left, because SimPy starts processes in
    # the order in which they are made; then the ones that wait, the longest wait first
    env.process(pack_order(env, "order-16", left=60))
    env.process(pack_order(env, "order-17", left=180))
    env.process(pack_order(env, "order-18"))
    env.run(until=1800)
    ```

Ben finishes order-16 after one more minute, and then takes order-18, which has waited longest.

| Say | For an order that |
|---|---|
| `waiting: 20 min` | has waited so long at this task. The longest wait is served first |
| `in_service: 4 min` | has been worked on for so long. `unit` says by whom, if they have [names](../resources/named-units.md) |
| `branches` | waits for several things. Each is `done`, or has a place of its own. Those of an [`each`](../tasks-and-processes/advanced-waiting.md#wait-for-a-computed-number-of-branches) are a list |
| nothing of these | is just coming to this task |

`attributes` are the data of the order. What you leave out is drawn as for a new order. If your model has several arrivals, `arrival` says from which one it came.

**How long will it still take?** The rest is drawn from the service times that are longer than what has already passed. If a job normally takes 5 to 10 minutes and has taken 7, the model draws from 7 to 10.

You have an event log? Then you need not write the list. `desflow discover --open-at` [writes it from the log](../model-parts/event-logs.md#start-from-the-open-cases).

---

## Ask More Than Once

One run gives one possible end. Run the model several times and look at the range, as [Number of Runs and Warm-up](../results/replications.md) shows. Leave out the `warmup`, because it would drop exactly the start that you have described.

---

## What Is Not Possible

The state must be one that the shop can really be in, so these are refused:

- more orders in service than people on duty, a person who is off duty, or a line longer than its `queue_limit`;
- `waiting` at a task that waits for a `timeout`. The order begins that wait again;
- `in_service` at a task with a `batch`, with several resources, or with `wait` or `get`. Say `waiting` for a batch or several resources;
- `in_service` at a resource of a family, when the run chooses which one;
- any of the three at a task with `open`, `listen`, `cancel`, `seize`, `subscribe` or `release`. The order can only begin such a task.

An order holds only the person who serves it, and nothing else. If its task has a [`decide`](../tasks-and-processes/decisions.md) and is in service, give the answer as an attribute, because the program is not asked again. `desflow explain` cannot estimate such a model.

---

## Example: Open Orders

When will the orders that are in the shop now be done? Ana and Ben have each begun an order, and two more wait. Cy comes to help after 25 minutes. It needs no other service and ends on its own.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api yaml
        cd open-orders/yaml

        # 3. Run it
        desflow run open_orders.yaml
        ```

    ```yaml title="examples/yaml/open_orders.yaml:open"
    resources:
      packers:
        units:
          ana: {speed: 1.25}  # does 10 minutes of work in 8
          ben: {speed: 0.8}
          cy: {on_duty: false}

    start_state:
      entities:
        - {key: open-1, task: pack_order, in_service: 2 min, unit: ana}
        - {key: open-2, task: pack_order, in_service: 4 min, unit: ben}
        - {key: open-3, task: pack_order, waiting: 20 min}
        - {key: open-4, task: pack_order, waiting: 5 min}
    ```

    ```yaml title="examples/yaml/open_orders.yaml:pack"
    tasks:
      pack_order:
        resource: packers
        service_time: 10 min
        payload:
          event_type: order_packed
          packer: {gen: expr, expr: unit.name}

    scenario:
      # Cy starts work
      - {at: 25 min, path: Shop.resources.packers.units.cy.on_duty, value: true}
    ```

    The whole file is [`examples/yaml/open_orders.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/open_orders.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api builder
        cd open-orders/builder

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/builder/open_orders_example.py:open"
    app.add_resource(
        "packers",
        units={
            "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),
        },
    )
    app.add_start_state(
        [
            StartEntity(key="open-1", task="pack_order", in_service="2 min", unit="ana"),
            StartEntity(key="open-2", task="pack_order", in_service="4 min", unit="ben"),
            StartEntity(key="open-3", task="pack_order", waiting="20 min"),
            StartEntity(key="open-4", task="pack_order", waiting="5 min"),
        ]
    )
    # Cy starts work
    app.add_step(at="25 min", path="Shop.resources.packers.units.cy.on_duty", value=True)


    packed = Template(
        {"event_type": "order_packed", "packer": {"gen": "expr", "expr": "unit.name"}},
        name="tasks.pack_order",
    )


    @app.task(resource_id="packers", service_time="10 min")
    def pack_order(task_id):
        """Packs one order."""
        return packed
    ```

    The whole file is [`examples/builder/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/open_orders_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        uv run --no-project --with desflow open_orders_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get open-orders --api low-level
        cd open-orders/low-level

        # 3. Run it
        python open_orders_example.py
        ```

    ```python title="examples/low-level/open_orders_example.py:open"
    UNITS = {
        "ana": Unit(speed=1.25),  # does 10 minutes of work in 8
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),
    }
    # The orders in service come first, so Ana and Ben take them. The others wait in the
    # order of their arrival.
    IN_SERVICE = {"open-1": 120, "open-2": 240}
    WAITING = ["open-3", "open-4"]


    def pack_order(env, packers, key, task_id, passed=0, new=True):
        """Packs one order, whose service has gone on for `passed` seconds."""

        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        if new:
            publish({"status": "queued"})
        with packers.request() as request:
            yield request
            publish({"status": "started"})
            yield env.timeout(WORK / request.unit.speed - passed)
            publish({"event_type": "order_packed", "packer": request.unit.name})


    def start_cy(env):
        """Cy starts work after 25 minutes."""
        yield env.timeout(1500)
        env.registry.update("Shop.resources.packers.units.cy.on_duty", True)


    def processes(env, sampler, packers):
        """The open orders, then the arrivals and the change."""
        numbers = itertools.count()
        in_service = [
            pack_order(env, packers, key, next(numbers), passed, new=False)
            for key, passed in IN_SERVICE.items()
        ]
        waiting = [
            pack_order(env, packers, key, next(numbers), new=False) for key in WAITING
        ]
        arrivals = order_generator(env, sampler, packers, numbers)
        return [*in_service, *waiting, arrivals, start_cy(env)]
    ```

    The whole file is [`examples/low-level/open_orders_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/open_orders_example.py).

Ana packs the third order after 14 minutes, and Ben the fourth after 21. New orders arrive all the while, and wait behind the four.
