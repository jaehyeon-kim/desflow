# Start with Open Work

By default a run starts with an empty model. With `start_state` it starts with entities that are already waiting or in service, for example to estimate when the open orders of a shop will be done.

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

    ```python title="docs/snippets/full/open-work/start_state_low_level.py:state"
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
| `in_service: 4 min` | has been worked on for so long. `unit` says by whom, if they have [names](../resources-and-queues/individual-workers.md) |
| `branches` | waits for several things. Each is `done`, or has a place of its own. Those of an [`each`](../waiting-and-signals/advanced-waiting.md#wait-for-a-computed-number-of-branches) are a list |
| nothing of these | is just coming to this task |

`attributes` are the data of the order. What you leave out is drawn as for a new order. If your model has several arrivals, `arrival` says from which one it came.

**How long will it still take?** The rest is drawn from the service times that are longer than what has already passed. If a job normally takes 5 to 10 minutes and has taken 7, the model draws from 7 to 10.

With an event log, `desflow discover --open-at` [writes it from the log](../build-from-your-data/discover-a-model.md#start-from-the-open-cases).

---

## Several Start States

One run gives one sample. Run the model several times and look at the range, as [Number of Runs and Warm-up](../../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) shows. Leave out the `warmup`, because it would drop exactly the start that you have described.

---

## Limits

The state must be one that the shop can really be in, so these are refused:

- more orders in service than people on duty, a person who is off duty, or a line longer than its `queue_limit`;
- `waiting` at a task that waits for a `timeout`. The order begins that wait again;
- `in_service` at a task with a `batch`, with several resources, or with `wait` or `get`. Say `waiting` for a batch or several resources;
- `in_service` at a resource of a family, when the run chooses which one;
- any of the three at a task with `open`, `listen`, `cancel`, `seize`, `subscribe` or `release`. The order can only begin such a task.

An order holds only the person who serves it, and nothing else. If its task has a [`decide`](../custom-logic-in-code/external-decisions.md) and is in service, give the answer as an attribute, because the program is not asked again. `desflow explain` cannot estimate such a model.

---

## Example: Open Orders

This example estimates when the open orders will be done. Ana and Ben have each begun an order, and two more wait. Cy comes to help after 25 minutes. It needs no other service and ends on its own.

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

Ana packs the third order after 14 minutes, and Ben the fourth after 21. New orders arrive all the while, and wait behind the four.

---

## Full Files

??? example "List the Open Orders"

    === "YAML"

        ```yaml title="docs/snippets/yaml/start_state.yaml"
        # The Start with Open Work page: a run that starts with four orders in
        # the shop.
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        resources:
          packers:
            units:
              ana: {}
              ben: {}

        arrivals:
          orders:
            gap: 10 min
            spawn: checks
            attributes: {amount: 100}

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

        tasks:
          checks:
            wait:
              all:
                stock: {task: check_stock}
                credit: {task: check_credit}
            payload: null
            next: pack_order
          check_stock:
            service_time: 1 min
            payload: {event_type: stock_checked}
          check_credit:
            service_time: 3 min
            payload: {event_type: credit_checked}
          pack_order:
            resource: packers
            service_time: 5 min
            attributes: [amount]
            payload: {event_type: order_packed}

        run: {until: 30 min}
        ```

        ```yaml title="docs/snippets/yaml/start_state_file.yaml"
        # The Start with Open Work page: the open orders come from a file.
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        resources:
          packers: {current_cap: 1}

        arrivals:
          orders:
            gap: 10 min
            spawn: pack_order
            attributes: {amount: 100}

        start_state:
          entities: start_state_orders.jsonl  # one entity on each line, relative to this file

        tasks:
          pack_order:
            resource: packers
            service_time: 5 min
            attributes: [amount]
            payload: {event_type: order_packed}

        run: {until: 30 min}
        ```

        ```json title="docs/snippets/yaml/start_state_orders.jsonl"
        {"key": "order-17", "task": "pack_order", "in_service": 120}
        {"key": "order-18", "task": "pack_order", "waiting": "20 min", "attributes": {"amount": 300}}
        ```

        ```yaml title="docs/snippets/yaml/start_state_nested.yaml"
        # The Start with Open Work page: open work that is deeper in the model,
        # with values that its tasks read.
        simulation: {sim_id: Shop, factor: 0, random_seed: 1}

        resources:
          packers:
            units:
              cy: {}
              dee: {}

        arrivals:
          orders: {gap: 20 min, spawn: prepare}
          returns: {gap: 45 min, spawn: accept}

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

        tasks:
          prepare:
            wait:
              all:
                invoice: {task: write_invoice}
                parcel: {task: collect}
            payload: {event_type: prepared}
          write_invoice:
            service_time: 1 min
            payload: {event_type: invoice_written}
          collect:
            wait:
              all:
                large:
                  task: fill
                  args: {box: large}
                small:
                  task: fill
                  args: {box: small}
            payload: {event_type: collected}
          fill:
            resource: packers
            service_time: 5 min
            payload:
              event_type: filled
              box: {gen: expr, expr: arg.box}
          accept:
            service_time: 1 min
            set_args:
              reason:
                gen: weighted
                options: {broken: 1, too_small: 2}
            payload: {event_type: accepted}
            next: inspect
          inspect:
            resource: packers
            service_time: 4 min
            payload:
              event_type: inspected
              reason: {gen: expr, expr: arg.reason}

        run: {until: 30 min}
        ```

    === "Builder"

        ```python title="docs/snippets/pages/start_state.py"
        """The Start with Open Work page, in the builder. tests/docs runs this
        file unpaced."""

        from desflow import NO_RECORD, SimulationContext, StartEntity, StartPlace, Unit, Wait

        app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=1)
        app.add_resource("packers", units={"ana": Unit(), "ben": Unit()})
        app.add_arrival("orders", gap="10 min", spawn="checks", attributes={"amount": 100})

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


        @app.task(
            wait=Wait(
                all={"stock": Wait(task="check_stock"), "credit": Wait(task="check_credit")}
            ),
            next="pack_order",
        )
        def checks(task_id):
            return NO_RECORD


        @app.task(service_time="1 min")
        def check_stock(task_id):
            return {"event_type": "stock_checked"}


        @app.task(service_time="3 min")
        def check_credit(task_id):
            return {"event_type": "credit_checked"}


        @app.task(resource_id="packers", service_time="5 min")
        def pack_order(task_id):
            return {"event_type": "order_packed"}


        app.run(until="30 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/open-work/start_state_low_level.py"
        """A shop that starts with three open orders. The low-level form of start_state.yaml,
        without order-19, which waits for two child flows. Run it with:
        python start_state_low_level.py
        """

        import simpy

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment

        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        packers = simpy.Resource(env, capacity=2)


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
        env.teardown()
        ```

??? example "Example: Open Orders"

    === "YAML"

        ```yaml title="examples/yaml/open_orders.yaml"
        # Open orders: when the orders that are in the shop now will be packed, in YAML.
        #
        # The YAML version of open_orders_example.py, which --api builder downloads. The run
        # starts with four orders. Ana and Ben have begun one each, and two wait for the next
        # free packer. Ana works faster than Ben, and Cy starts work after 25 minutes. New
        # orders arrive meanwhile. Each record says which packer it was.
        #
        # Needs no containers. Runs unpaced and ends after one simulation hour.
        # Run it from its folder with: desflow run open_orders.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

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

        arrivals:
          orders: {dist: exponential, rate: 0.002, spawn: pack_order}

        run: {until: 1 hour}
        ```

    === "Builder"

        ```python title="examples/builder/open_orders_example.py"
        """Open orders: when the orders that are in the shop now will be packed, builder API.

        The run starts with four orders. Ana and Ben have begun one each, and two wait for the
        next free packer. Ana works faster than Ben, and Cy starts work after 25 minutes. New
        orders arrive meanwhile. Each record says which packer it was.

        Needs no containers. Runs unpaced and ends after one simulation hour.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext, StartEntity, Unit
        from desflow.values import Template

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_arrival("orders", dist="exponential", rate=0.002, spawn="pack_order")
        )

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


        def run():
            """Runs one simulation hour."""
            app.run(until="1 hour")


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/open_orders_example.py"
        """Open orders: when the orders in the shop now will be packed, low-level API.

        The low-level version of `builder/open_orders_example.py`. The run starts with four
        orders. Ana and Ben have begun one each, and two wait for the next free packer. Ana works
        faster than Ben, and Cy starts work after 25 minutes. New orders arrive meanwhile. Each
        record says which packer it was.

        Needs no containers. Runs unpaced and ends after one simulation hour.
        """

        import itertools
        import logging

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            Unit,
            UnitResource,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.002)},
        )
        WORK = 600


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


        def order_generator(env, sampler, packers, numbers):
            """Starts an order for each arrival, keyed orders-1, orders-2 and so on."""
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, f"orders-{number}", next(numbers)))


        def build(env):
            """Builds the packers."""
            return UnitResource(env, "Shop", "packers", units=UNITS)


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=3600)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
