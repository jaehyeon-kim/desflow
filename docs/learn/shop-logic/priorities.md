# Priorities

One order in four is now express: the customer paid for speed. This page measures what express customers gain when they go first, and what it costs everybody else.

The shop has one packer. In all, 36 orders a minute arrive, 9 of them express, and each takes 1.5 seconds to pack. That keeps the packer busy 90% of the time, so there is usually a queue.

---

## Set a Priority

Two changes do it. First, the packer's queue serves by priority in place of by arrival:

=== "YAML"

    ```yaml title="docs/snippets/yaml/priorities.yaml:queue"
    resources:
      # The packer serves the lowest priority first, the oldest first among equals
      packers: {current_cap: 1, max_cap: 4, queue: priority}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/priorities.py:queue"
    # The packer serves the lowest priority first, the oldest first among equals
    app.add_resource("packers", current_cap=1, max_cap=4, queue=queue)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/priorities_low_level.py:queue"
    # The packer serves the lowest priority first, the oldest first among equals
    packers = DynamicResource(env, "Shop", "packers", queue=queue)
    ```

Second, each task gets a number. **The lowest number goes first**, so express orders get 0 and the others 1:

=== "YAML"

    ```yaml title="docs/snippets/yaml/priorities.yaml:priority" hl_lines="5 10"
    tasks:
      pack_order:
        service: packing
        resource: packers
        priority: 1
        payload: {event_type: order_packed}
      pack_express:
        service: packing
        resource: packers
        priority: 0  # served before any regular order that is waiting
        payload: {event_type: express_packed}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/priorities.py:priority" hl_lines="1 6"
    @app.task(service_id="packing", resource_id="packers", priority=rank(1))
    def pack_order(task_id: int):
        return {"event_type": "order_packed"}

    # Served before any regular order that is waiting
    @app.task(service_id="packing", resource_id="packers", priority=rank(0))
    def pack_express(task_id: int):
        return {"event_type": "express_packed"}
    ```

    `rank` in this file gives a task its priority only when the queue is `priority`, so that the same file can also run without it.

=== "Low-level"

    ```python title="docs/snippets/tutorials/priorities_low_level.py:priority"
    # Express orders are served before any regular order that is waiting
    TASKS = {"orders": ("pack_order", 1), "express": ("pack_express", 0)}
    ```

    ```python title="docs/snippets/tutorials/priorities_low_level.py:request"
    # Under fifo and lifo the priority is ignored
    with packers.request(priority=priority) as request:
    ```

    In the low-level API each request carries its priority. A resource whose queue is `fifo` or `lifo` ignores it, so the same code runs under every queue order.

The picture compares the three orders in which a queue can be served. `fifo`, first in, first out, is what you get if you say nothing:

![Four requests join in the order orders-1, express-1, orders-2, express-2. fifo serves them in that order; lifo serves express-2, orders-2, express-1, orders-1; priority serves express-1 and express-2 first, then orders-1 and orders-2](../../assets/diagrams/queue-order.png)

An express order does not interrupt the order that is being packed. It only goes to the front of the line. [Interruptions](interruptions.md) shows how to stop work that has started.

---

## Compare the Waits

Save the files from [Full Files](#full-files) in one folder. Run the hour first come, first served, then with express orders first:

=== "YAML"

    The `fifo` run needs its own file, because a priority on a `fifo` resource is refused when the file loads. `priorities_fifo.yaml` is `priorities.yaml` without `queue: priority` and without the two `priority:` lines:

    ```yaml title="docs/snippets/yaml/priorities_fifo.yaml:queue"
    resources:
      # The packer serves the oldest request first
      packers: {current_cap: 1, max_cap: 4}
    ```

    ```yaml title="docs/snippets/yaml/priorities_fifo.yaml:tasks"
    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
      pack_express:
        service: packing
        resource: packers
        payload: {event_type: express_packed}
    ```

    ```bash
    # First come, first served: the mean wait of each kind of order
    desflow run priorities_fifo.yaml --stdout | grep -E 'pack_(order|express)\.wait_mean"' | tail -2
    # Express orders first
    desflow run priorities.yaml --stdout | grep -E 'pack_(order|express)\.wait_mean"' | tail -2
    ```

    <!-- records: priorities-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":5.718486776602804}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_express.wait_mean","value":5.444253373607553}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":7.174611091045217}
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_express.wait_mean","value":0.8578810127630234}
    ```

=== "Builder"

    ```bash
    python priorities.py 2>/dev/null
    ```

    <!-- records: priorities-table -->
    ```text
    fifo     pack_express mean wait  5.44 s
    fifo     pack_order   mean wait  5.72 s
    priority pack_express mean wait  0.86 s
    priority pack_order   mean wait  7.17 s
    ```

=== "Low-level"

    ```bash
    python priorities_low_level.py 2>/dev/null
    ```

    <!-- records: priorities-table -->
    ```text
    fifo     pack_express mean wait  5.44 s
    fifo     pack_order   mean wait  5.72 s
    priority pack_express mean wait  0.86 s
    priority pack_order   mean wait  7.17 s
    ```

| | First come, first served | Express first |
|---|---|---|
| Express orders wait | 5.44 seconds | **0.86 seconds** |
| Regular orders wait | 5.72 seconds | 7.17 seconds |
| All orders together | 5.65 seconds | 5.59 seconds |

![Mean waits under fifo: express 5.44 s, regular 5.72 s; under priority: express 0.86 s, regular 7.17 s](../../assets/charts/priorities-wait.png)

Express customers gain a lot, and regular customers lose a little each, because there are three of them for every express order. The last row hardly changes. **Priority does not make the packer any faster. It only decides who waits.** To shorten the wait for everybody, you need more packers or faster packing.

---

## Effect on Standard Orders

A regular order waits until no express order is in front of it, so in a busy shop it can be overtaken many times. The same run at three levels of demand, still with one express order in four:

| Orders a minute | Packer busy | A regular order waits |
|---|---|---|
| 30 | 75% | 2.70 seconds |
| 33 | 83% | 4.12 seconds |
| 36 | 90% | 7.17 seconds |

Twenty per cent more orders make the regular wait more than twice as long. If express orders alone filled the packer's time, regular orders would never be packed. This is called **starvation**. Try other rates yourself:

=== "YAML"

    The variables `ORDERS_RATE` and `EXPRESS_RATE` set the two rates.

    ```bash
    ORDERS_RATE=0.375 EXPRESS_RATE=0.125 desflow run priorities.yaml --stdout | grep -E 'pack_order\.wait_mean"' | tail -1
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":3600.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.wait_mean","value":2.6988794009208137}
    ```

=== "Builder"

    The two rates are the arguments of the script.

    ```bash
    python priorities.py 0.375 0.125 2>/dev/null | grep -E '^priority +pack_order'
    ```

    ```text
    priority pack_order   mean wait  2.70 s
    ```

=== "Low-level"

    ```bash
    python priorities_low_level.py 0.375 0.125 2>/dev/null | grep -E '^priority +pack_order'
    ```

    ```text
    priority pack_order   mean wait  2.70 s
    ```

`desflow explain priorities.yaml` tells you before a run how busy the packer is. It leaves out the wait (`Wq`), because its formulas hold only for a queue that is served in order of arrival:

<!-- records: priorities-explain -->
```text
Resources
+--------------------------------------------------------+
| resource |   λ |      μ | c |   ρ | Wq | L | status    |
|----------+-----+--------+---+-----+----+---+-----------|
| packers  | 0.6 | 0.6667 | 1 | 0.9 |  - | - | CONGESTED |
+--------------------------------------------------------+
Not estimated:
  wait at packers: a priority queue serves its tasks in a different order from first come, first served; run --verify to measure it
```

---

## Key Takeaways

- `queue: priority` on the resource and a `priority` on each task let some work go first. The lowest number wins.
- Priority moves the waiting from some orders to others. The average over all orders stays almost the same, because the packers do the same work in another order.
- The busier the resource, the more the others pay. Check their wait too, not only the one you improved.

A priority can also come from the order itself, such as a customer's level, and a queue can follow a rule of your own. [Priority and Urgent Orders](../../user-guide/resources/priority-and-preemption.md) shows both. What does move the average is how busy the packers are, as [Queueing Basics](../concepts/queueing-basics.md#waits-near-full-use) explains.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/priorities.yaml"
        # The Priorities tutorial: express orders go before regular ones.
        # Run it with: desflow run priorities.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          # The packer serves the lowest priority first, the oldest first among equals
          packers: {current_cap: 1, max_cap: 4, queue: priority}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          # An order every 1.67 s on average in all (0.6 a second), one in four express;
          # ORDERS_RATE and EXPRESS_RATE set other rates
          orders: {dist: exponential, rate: "${ORDERS_RATE:-0.45}", spawn: pack_order}
          express: {dist: exponential, rate: "${EXPRESS_RATE:-0.15}", spawn: pack_express}

        tasks:
          pack_order:
            service: packing
            resource: packers
            priority: 1
            payload: {event_type: order_packed}
          pack_express:
            service: packing
            resource: packers
            priority: 0  # served before any regular order that is waiting
            payload: {event_type: express_packed}

        # The mean wait of each task at the end
        stats: {level: typical, interval: 1 h}

        egress:
          - {type: Console}

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/priorities.py"
        """The Priorities tutorial: express orders go before regular ones, builder.

        One packer and 1.5 seconds of packing. A regular order arrives every 2.22 seconds on
        average (rate 0.45), and an express order every 6.67 seconds (rate 0.15). Every record
        is printed to the terminal, and the script prints the mean wait of each kind of order
        under each queue order at the end. To see only those lines, run:
        python priorities.py 2>/dev/null
        To use other rates, give the two as arguments: python priorities.py 0.375 0.125
        """

        import logging
        import sys

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(
            queue: str = "priority", orders_rate: float = 0.45, express_rate: float = 0.15
        ) -> SimulationContext:
            """The shop with the packer's queue in `queue` order and the two arrival rates."""

            def rank(value):
                # A priority counts only under the priority order, and the other orders
                # refuse one, so under fifo the tasks have none
                return value if queue == "priority" else None

            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_service("packing", dist="constant", value=1.5)
                # An order every 1.67 s on average in all (0.6 a second), one in four express
                .add_arrival("orders", dist="exponential", rate=orders_rate)
                .add_arrival("express", dist="exponential", rate=express_rate)
                .with_stats("typical", interval=3600)  # the mean wait of each task
                .add_egress(ConsoleEgress())
            )
            # The packer serves the lowest priority first, the oldest first among equals
            app.add_resource("packers", current_cap=1, max_cap=4, queue=queue)

            @app.task(service_id="packing", resource_id="packers", priority=rank(1))
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            # Served before any regular order that is waiting
            @app.task(service_id="packing", resource_id="packers", priority=rank(0))
            def pack_express(task_id: int):
                return {"event_type": "express_packed"}


            def loop(arrival, task):
                def generator(context: SimulationContext):
                    task_id = 0
                    while True:
                        order = yield context.wait_for_arrival(arrival)
                        context.spawn(task(task_id, entity=order))
                        task_id += 1

                return generator

            app.arrival_loop("orders")(loop("orders", pack_order))
            app.arrival_loop("express")(loop("express", pack_express))
            return app


        def mean_waits(
            queue: str, orders_rate: float = 0.45, express_rate: float = 0.15
        ) -> dict:
            """Runs one hour and returns the mean wait of each task."""
            app = shop(queue, orders_rate, express_rate)
            app.run(until="1 h")
            readings = app.env.stats.readings()
            return {
                task: readings[f"Shop.stats.tasks.{task}.wait_mean"]
                for task in ("pack_express", "pack_order")
            }


        if __name__ == "__main__":
            rates = [float(rate) for rate in sys.argv[1:3]]
            for queue in ("fifo", "priority"):
                for task, wait in mean_waits(queue, *rates).items():
                    print(f"{queue:<8} {task:<12} mean wait {wait:5.2f} s")
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/priorities_low_level.py"
        """The Priorities tutorial: express orders go before regular ones, low-level.

        One packer and 1.5 seconds of packing. A regular order arrives every 2.22 seconds on
        average (rate 0.45), and an express order every 6.67 seconds (rate 0.15). Every record
        is printed to the terminal, and the script prints the mean wait of each kind of order
        under each queue order at the end. To see only those lines, run:
        python priorities_low_level.py 2>/dev/null
        To use other rates, give the two as arguments: python priorities_low_level.py 0.375 0.125
        """

        import copy
        import logging
        import sys

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                # An order every 1.67 s on average in all (0.6 a second), one in four express
                "orders": DistributionConfig(dist="exponential", rate=0.45),
                "express": DistributionConfig(dist="exponential", rate=0.15),
            },
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        # Express orders are served before any regular order that is waiting
        TASKS = {"orders": ("pack_order", 1), "express": ("pack_express", 0)}


        def pack(env, sampler, packers, arrival, key, task_id):
            task, priority = TASKS[arrival]
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task=task, instance=task_id)

            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued(task, task_id)
            # Under fifo and lifo the priority is ignored
            with packers.request(priority=priority) as request:
                yield request
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started(task, task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                event = "express_packed" if arrival == "express" else "order_packed"
                publish({"event_type": event})
            env.stats.task_finished(task, task_id)


        def order_generator(env, sampler, packers, arrival):
            config = env.registry.get_config(f"Shop.arrival.{arrival}")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(config))
                key = f"{arrival}-{task_id + 1}"
                env.process(pack(env, sampler, packers, arrival, key, task_id))
                task_id += 1


        def run(queue="priority", until=3600, factor=0.0, orders_rate=0.45, express_rate=0.15):
            params = copy.deepcopy(PARAMS)
            params.arrival["orders"] = DistributionConfig(dist="exponential", rate=orders_rate)
            params.arrival["express"] = DistributionConfig(
                dist="exponential", rate=express_rate
            )
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(params)
            env.setup_egress([ConsoleEgress()])
            env.setup_stats("Shop", "typical", interval=3600)  # the mean wait of each task
            # The packer serves the lowest priority first, the oldest first among equals
            packers = DynamicResource(env, "Shop", "packers", queue=queue)
            sampler = Sampler(seed=42)
            env.process(order_generator(env, sampler, packers, "orders"))
            env.process(order_generator(env, sampler, packers, "express"))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def mean_waits(
            queue: str, orders_rate: float = 0.45, express_rate: float = 0.15
        ) -> dict:
            """Runs one hour and returns the mean wait of each task."""
            readings = run(
                queue, orders_rate=orders_rate, express_rate=express_rate
            ).stats.readings()
            return {
                task: readings[f"Shop.stats.tasks.{task}.wait_mean"]
                for task in ("pack_express", "pack_order")
            }


        if __name__ == "__main__":
            rates = [float(rate) for rate in sys.argv[1:3]]
            for queue in ("fifo", "priority"):
                for task, wait in mean_waits(queue, *rates).items():
                    print(f"{queue:<8} {task:<12} mean wait {wait:5.2f} s")
        ```

??? example "Compare the Waits"

    ```yaml title="docs/snippets/yaml/priorities_fifo.yaml"
    # The Priorities tutorial: the same shop served first come, first served.
    # Run it with: desflow run priorities_fifo.yaml
    # It is priorities.yaml without queue: priority and without the two priority lines.
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      # The packer serves the oldest request first
      packers: {current_cap: 1, max_cap: 4}

    services:
      packing: {dist: constant, value: 1.5 s}

    arrivals:
      # An order every 1.67 s on average in all (0.6 a second), one in four express;
      # ORDERS_RATE and EXPRESS_RATE set other rates
      orders: {dist: exponential, rate: "${ORDERS_RATE:-0.45}", spawn: pack_order}
      express: {dist: exponential, rate: "${EXPRESS_RATE:-0.15}", spawn: pack_express}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}
      pack_express:
        service: packing
        resource: packers
        payload: {event_type: express_packed}

    # The mean wait of each task at the end
    stats: {level: typical, interval: 1 h}

    egress:
      - {type: Console}

    run: {until: 1 h}
    ```
