# Customers Who Leave a Queue

Customers can leave a queue after a time (**reneging**) or not join it at all (**balking**). A model without them gives waits that are too long, and shows no lost customers. This page adds both, sends those who leave to another task, and counts them.

---

## Before You Start

- [Patience](../../learn/shop-logic/patience.md) explains both ideas.
- [Resources](../../user-guide/resources/index.md#pages) explains how an order gets a packer.

---

## Steps

### Leave After a Wait and Refuse to Join

- `patience` sets how long an order waits before it leaves.
- `balk` is a condition that is checked before the order joins.

Here each order brings its own patience. No order joins after 100 seconds, because the courier has left:

=== "YAML"

    ```yaml title="examples/yaml/patience.yaml:pack"
    arrivals:
      orders:
        dist: exponential
        rate: 0.5
        spawn: pack
        attributes: {patience: 20}
      express_orders:
        dist: exponential
        rate: 0.1
        spawn: pack
        attributes: {patience: 10}

    tasks:
      pack:
        service: packing
        resource: packers
        # Each order's own patience: it leaves the queue when it runs out.
        patience: attr.patience
        # No new orders once the courier has made its last collection.
        balk: t >= 100
        payload: {event_type: order_packed}
    ```

=== "Builder"

    ```python title="examples/builder/patience_example.py:pack"
    @app.task(
        service_id="packing",
        resource_id="packers",
        # Each order's own patience: it leaves the queue when it runs out
        patience=lambda task_id, attributes: attributes["patience"],
        # No new orders once the courier has made its last collection
        balk="t >= 100",
    )
    def pack(task_id, context):
        """Packs one order."""
        return {"event_type": "order_packed"}
    ```

=== "Low-level"

    ```python title="examples/low-level/patience_example.py:pack"
    def pack(env, sampler, packers, key, patience, task_id):
        """Balks after 100 s; otherwise waits at most `patience` for a packer."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack", instance=task_id)

        flow = key.rsplit("-", 1)[0]
        env.stats.flow_started(flow)  # the order enters the shop
        # No new orders once the courier has made its last collection
        if env.now >= 100:
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "balked",
                }
            )
            env.stats.task_balked("pack", task_id)
            env.stats.flow_ended(flow)
            return
        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        env.stats.task_queued("pack", task_id)
        with packers.request() as req:
            # Each order's own patience: it leaves the queue when it runs out
            result = yield req | env.timeout(patience)
            if req not in result:
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "reneged",
                    }
                )
                env.stats.task_reneged("pack", task_id)
                env.stats.flow_ended(flow)
                return
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
            )
            env.stats.task_started("pack", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish({"event_type": "order_packed"})
        env.stats.task_finished("pack", task_id)
        env.stats.flow_finished(flow)
    ```

    A low-level process writes both by hand: an `if` before the request, and SimPy's `result = yield request | env.timeout(patience)`, which resumes when either event is processed. `request not in result` tells that the patience came first. Leaving the `with` block takes a waiting request out of the queue at once, so it is never granted later.

`patience` takes seconds, a duration such as `30 s`, or an expression such as `attr.patience`. `balk` takes any condition, such as `queue.packers >= 5` for a queue that is too long.

Patience counts only the time spent waiting. While the order is packed, it does not run. An order that is interrupted and has to queue again goes on with what it has left.

### Go On After Leaving

An order that leaves publishes `reneged` or `balked`, and is gone. To do something with it, such as a refund or an apology, name a task in `on_renege` and `on_balk`. That task reads `upstream.status` to see which of the two it was.

In this shop one packer needs 3 seconds, an order comes every second and waits at most 4 seconds, and nobody joins from 8 seconds on. Each order that leaves goes to `follow_up`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/reneging_follow_up.yaml:tasks"
    pack:
      service: packing
      resource: packers
      patience: 4
      balk: t >= 8
      # Where an order goes after it leaves the line, by reneging or by balking
      on_renege: follow_up
      on_balk: follow_up
      payload: {event_type: order_packed}
    follow_up:
      payload:
        event_type: order_left
        # reneged or balked: the status of the task the order came from
        how: {gen: expr, expr: upstream.status}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/reneging_follow_up.py:tasks"
    @app.task(
        name="pack",
        service_id="packing",
        resource_id="packers",
        patience=4,
        balk="t >= 8",
        # Where an order goes after it leaves the line, by reneging or by balking
        on_renege="follow_up",
        on_balk="follow_up",
    )
    def pack(task_id):
        """Packs one order."""
        return {"event_type": "order_packed"}

    # reneged or balked: the status of the task the order came from
    follow_up_payload = Template(
        {"event_type": "order_left", "how": {"gen": "expr", "expr": "upstream.status"}},
        name="tasks.follow_up",
    )

    @app.task(name="follow_up")
    def follow_up(task_id):
        """Records how the order left the line."""
        return follow_up_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/reneging_follow_up_low_level.py:tasks"
    def follow_up(key, how):
        """Records how the order left the line."""
        value = {"event_type": "order_left", "how": how}
        env.publish_event(key, value, task="follow_up", instance=sent["follow_up"])
        sent["follow_up"] += 1

    def pack(number):
        key = f"orders-{number}"
        if env.now >= 8:  # balk: t >= 8
            follow_up(key, "balked")
            return
        with packers.request() as unit:
            # SimPy's request | timeout: the patience is 4 seconds
            result = yield unit | env.timeout(4)
            if unit not in result:
                follow_up(key, "reneged")
                return
            yield env.timeout(
                sampler.sample(env.registry.get_config("Shop.service.packing"))
            )
            env.publish_event(
                key, {"event_type": "order_packed"}, task="pack", instance=number - 1
            )
    ```

    A low-level process has no `on_renege`. It calls the follow-up itself where it leaves the queue, and `follow_up` publishes the record.

Look at the records of `follow_up`:

=== "YAML"

    Save the file from [Full Files](#full-files) as `reneging_follow_up.yaml`:

    ```bash
    desflow run reneging_follow_up.yaml --sample 100 | grep order_left
    ```

=== "Builder"

    Save the script from [Full Files](#full-files) as `reneging_follow_up.py`. It logs the same fields as a Python dictionary:

    ```bash
    python reneging_follow_up.py 2>&1 | grep order_left
    ```

=== "Low-level"

    Save the script from [Full Files](#full-files) as `reneging_follow_up_low_level.py`. It logs the same fields as a Python dictionary:

    ```bash
    python reneging_follow_up_low_level.py 2>&1 | grep order_left
    ```

<!-- records: reneging-follow-up -->
```text
{"stream_type":"event","sim_ts":7.0,"timestamp":"...","key":"orders-3","task":"follow_up","instance":0,"value":{"event_type":"order_left","how":"reneged"}}
{"stream_type":"event","sim_ts":8.0,"timestamp":"...","key":"orders-8","task":"follow_up","instance":1,"value":{"event_type":"order_left","how":"balked"}}
{"stream_type":"event","sim_ts":9.0,"timestamp":"...","key":"orders-9","task":"follow_up","instance":2,"value":{"event_type":"order_left","how":"balked"}}
{"stream_type":"event","sim_ts":9.0,"timestamp":"...","key":"orders-5","task":"follow_up","instance":3,"value":{"event_type":"order_left","how":"reneged"}}
{"stream_type":"event","sim_ts":10.0,"timestamp":"...","key":"orders-10","task":"follow_up","instance":4,"value":{"event_type":"order_left","how":"balked"}}
{"stream_type":"event","sim_ts":10.0,"timestamp":"...","key":"orders-6","task":"follow_up","instance":5,"value":{"event_type":"order_left","how":"reneged"}}
{"stream_type":"event","sim_ts":11.0,"timestamp":"...","key":"orders-11","task":"follow_up","instance":6,"value":{"event_type":"order_left","how":"balked"}}
{"stream_type":"event","sim_ts":12.0,"timestamp":"...","key":"orders-12","task":"follow_up","instance":7,"value":{"event_type":"order_left","how":"balked"}}
```

Of the 12 orders, 4 are packed. Orders 3, 5 and 6 gave up, and 8 to 12 did not join.

### Settle a Tie Between a Grant and a Patience

The packer comes free at 6 seconds, and the patience of the next order ends at 6 seconds too. **The order leaves.** Its time limit was planned when it started to wait. The packer is granted only when the order before gives it back, in that same second, so the grant is planned later and comes second. SimPy does the same.

This matters only when times are round numbers. If your result depends on it, draw the patience from a distribution, and ties no longer happen.

---

## Check the Result

Every order must end somewhere. Run the example below and compare the last counts of the task:

| Statistic | Value |
|---|---|
| `Shop.stats.tasks.pack.finished` | 50 |
| `Shop.stats.tasks.pack.reneged` | 8 |
| `Shop.stats.tasks.pack.balked` | 6 |
| `Shop.stats.tasks.pack.in_progress` | 0 |

That is 64 orders, and 64 arrived.

**Never report the mean wait alone.** It counts only the orders that were packed. A shop that loses more customers has shorter waits. Report the number of those who left with it.

---

## Example

The `patience` example is the model above: one packer, online orders with a patience of 20 seconds and express orders with 10, and no new orders from 100 seconds. It needs no Docker service and ends on its own after 120 simulation seconds.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get patience --api yaml
        cd patience/yaml

        # 3. Run it
        desflow run patience.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get patience --api yaml
        cd patience/yaml

        # 3. Run it
        desflow run patience.yaml
        ```

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get patience --api builder
        cd patience/builder

        # 3. Run it
        uv run --no-project --with desflow patience_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get patience --api builder
        cd patience/builder

        # 3. Run it
        python patience_example.py
        ```

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get patience --api low-level
        cd patience/low-level

        # 3. Run it
        uv run --no-project --with desflow patience_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get patience --api low-level
        cd patience/low-level

        # 3. Run it
        python patience_example.py
        ```

---

## Full Files

??? example "Example"

    === "YAML"

        ```yaml title="examples/yaml/patience.yaml"
        # Patience: orders that leave the queue, and orders that refuse to join, in YAML.
        #
        # The YAML version of patience_example.py, which --api builder downloads. More orders
        # arrive than one packer can pack. An online order waits at most 20 seconds for the
        # packer, and an express order at most 10, each from its own `patience` attribute. An
        # order that waits longer leaves the queue and publishes reneged. From 100 seconds the
        # courier has made its last collection, so new orders balk: they publish balked and
        # never join the queue.
        #
        # Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        # Run it from its folder with: desflow run patience.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          # An expert's estimate: at least 1 second, usually 2, at most 4.
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}

        arrivals:
          orders:
            dist: exponential
            rate: 0.5
            spawn: pack
            attributes: {patience: 20}
          express_orders:
            dist: exponential
            rate: 0.1
            spawn: pack
            attributes: {patience: 10}

        tasks:
          pack:
            service: packing
            resource: packers
            # Each order's own patience: it leaves the queue when it runs out.
            patience: attr.patience
            # No new orders once the courier has made its last collection.
            balk: t >= 100
            payload: {event_type: order_packed}

        # Every 30 seconds, how many orders finished, reneged and balked so far, such as
        # Shop.stats.tasks.pack.reneged.
        stats: {level: basic, interval: 30}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/builder/patience_example.py"
        """Patience: orders that leave the queue, and orders that refuse to join, builder API.

        More orders arrive than one packer can pack. An online order waits at most 20
        seconds for the packer, and an express order at most 10, each from its own `patience`
        attribute. An order that waits longer leaves the queue and publishes reneged. From
        100 seconds the courier has made its last collection, so new orders balk: they
        publish balked and never join the queue.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=4)
            # An expert's estimate: at least 1 second, usually 2, at most 4
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_arrival("orders", dist="exponential", rate=0.5, attributes={"patience": 20})
            .add_arrival(
                "express_orders", dist="exponential", rate=0.1, attributes={"patience": 10}
            )
            # Every 30 seconds, how many orders finished, reneged and balked so far
            .with_stats("basic", interval=30.0)
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            # Each order's own patience: it leaves the queue when it runs out
            patience=lambda task_id, attributes: attributes["patience"],
            # No new orders once the courier has made its last collection
            balk="t >= 100",
        )
        def pack(task_id, context):
            """Packs one order."""
            return {"event_type": "order_packed"}


        def order_loop(arrival):
            """Spawns a pack task for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    # One counter per task, shared by both arrivals
                    context.spawn(pack(context.next_instance("pack"), context, entity=entity))

            return loop


        app.arrival_loop("orders")(order_loop("orders"))
        app.arrival_loop("express_orders")(order_loop("express_orders"))


        def run():
            """Runs 120 simulation seconds."""
            app.run(until=120)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/patience_example.py"
        """Patience: orders that leave the queue, and orders that refuse to join, low-level API.

        The low-level version of `builder/patience_example.py`. More orders arrive than one
        packer can pack. An online order waits at most 20 seconds for the packer, and a
        express order at most 10. An order that waits longer leaves the queue and publishes
        reneged.
        From 100 seconds the courier has made its last collection, so new orders balk: they
        publish balked and never join the queue.

        Needs no containers. Runs unpaced and ends after 120 simulation seconds.
        """

        import itertools
        import logging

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
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                "express_orders": DistributionConfig(dist="exponential", rate=0.1),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        PATIENCE = {"orders": 20, "express_orders": 10}


        def pack(env, sampler, packers, key, patience, task_id):
            """Balks after 100 s; otherwise waits at most `patience` for a packer."""
            path_id = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            flow = key.rsplit("-", 1)[0]
            env.stats.flow_started(flow)  # the order enters the shop
            # No new orders once the courier has made its last collection
            if env.now >= 100:
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "balked",
                    }
                )
                env.stats.task_balked("pack", task_id)
                env.stats.flow_ended(flow)
                return
            publish(
                {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
            )
            env.stats.task_queued("pack", task_id)
            with packers.request() as req:
                # Each order's own patience: it leaves the queue when it runs out
                result = yield req | env.timeout(patience)
                if req not in result:
                    publish(
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "packing",
                            "status": "reneged",
                        }
                    )
                    env.stats.task_reneged("pack", task_id)
                    env.stats.flow_ended(flow)
                    return
                publish(
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    }
                )
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish({"event_type": "order_packed"})
            env.stats.task_finished("pack", task_id)
            env.stats.flow_finished(flow)


        def order_generator(env, sampler, packers, arrival, pack_ids):
            """Spawns a pack task for every arrival, keyed orders-1, express_orders-1 and so on."""
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                env.process(pack(env, sampler, packers, key, PATIENCE[arrival], next(pack_ids)))


        def build(env):
            """Builds the packers."""
            return DynamicResource(env, "Shop", "packers")


        def processes(env, sampler, packers):
            """The two arrivals, in the builder's order."""
            pack_ids = itertools.count()
            return [
                order_generator(env, sampler, packers, "orders", pack_ids),
                order_generator(env, sampler, packers, "express_orders", pack_ids),
            ]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 30 seconds, how many orders finished, reneged and balked so far
            env.setup_stats("Shop", "basic", interval=30.0)
            sampler = Sampler(seed=42)
            packers = build(env)
            for process in processes(env, sampler, packers):
                env.process(process)
            try:
                env.run(until=120)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Go On After Leaving"

    === "YAML"

        ```yaml title="docs/snippets/yaml/reneging_follow_up.yaml"
        # The Add Reneging and Balking guide: an order that leaves the line goes on to a
        # follow-up task. One packer packs for 3 seconds, an order arrives every second and
        # waits at most 4 seconds, and no order joins from 8 seconds on.
        # Run it with: desflow run reneging_follow_up.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 3}

        arrivals:
          orders: {dist: constant, value: 1, spawn: pack, max_events: 12}

        tasks:
          pack:
            service: packing
            resource: packers
            patience: 4
            balk: t >= 8
            # Where an order goes after it leaves the line, by reneging or by balking
            on_renege: follow_up
            on_balk: follow_up
            payload: {event_type: order_packed}
          follow_up:
            payload:
              event_type: order_left
              # reneged or balked: the status of the task the order came from
              how: {gen: expr, expr: upstream.status}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/reneging_follow_up.py"
        """The Add Reneging and Balking guide: an order that leaves the line goes on to a
        follow-up task, Builder form of docs/snippets/yaml/reneging_follow_up.yaml.

        Run it with: python reneging_follow_up.py
        """

        import logging

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 40


        def build() -> SimulationContext:
            """Builds the shop."""
            app = SimulationContext("Shop", factor=0, random_seed=42)
            app.add_egress(ConsoleEgress())
            app.add_resource("packers", current_cap=1, max_cap=1)
            app.add_service("packing", dist="constant", value=3)
            app.add_arrival("orders", dist="constant", value=1, spawn="pack", max_events=12)

            @app.task(
                name="pack",
                service_id="packing",
                resource_id="packers",
                patience=4,
                balk="t >= 8",
                # Where an order goes after it leaves the line, by reneging or by balking
                on_renege="follow_up",
                on_balk="follow_up",
            )
            def pack(task_id):
                """Packs one order."""
                return {"event_type": "order_packed"}

            # reneged or balked: the status of the task the order came from
            follow_up_payload = Template(
                {"event_type": "order_left", "how": {"gen": "expr", "expr": "upstream.status"}},
                name="tasks.follow_up",
            )

            @app.task(name="follow_up")
            def follow_up(task_id):
                """Records how the order left the line."""
                return follow_up_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/reneging_follow_up_low_level.py"
        """The Add Reneging and Balking guide: an order that leaves the line goes on to a
        follow-up task, low-level form of docs/snippets/yaml/reneging_follow_up.yaml.

        Run it with: python reneging_follow_up_low_level.py
        """

        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
        )

        UNTIL = 40


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the twelve orders on `env`."""
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
                    service={"packing": DistributionConfig(dist="constant", value=3)},
                )
            )
            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(seed=42)
            sent = {"follow_up": 0}

            def follow_up(key, how):
                """Records how the order left the line."""
                value = {"event_type": "order_left", "how": how}
                env.publish_event(key, value, task="follow_up", instance=sent["follow_up"])
                sent["follow_up"] += 1

            def pack(number):
                key = f"orders-{number}"
                if env.now >= 8:  # balk: t >= 8
                    follow_up(key, "balked")
                    return
                with packers.request() as unit:
                    # SimPy's request | timeout: the patience is 4 seconds
                    result = yield unit | env.timeout(4)
                    if unit not in result:
                        follow_up(key, "reneged")
                        return
                    yield env.timeout(
                        sampler.sample(env.registry.get_config("Shop.service.packing"))
                    )
                    env.publish_event(
                        key, {"event_type": "order_packed"}, task="pack", instance=number - 1
                    )


            def orders():
                for number in range(1, 13):
                    yield env.timeout(1)
                    env.process(pack(number))

            env.process(orders())


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
