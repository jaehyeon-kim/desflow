# Waiting for a Signal

A courier comes to the shop every 10 minutes and takes every packed order. An order that waits too long goes by post, which costs more. This page compares two limits for the wait for the courier, 5 minutes and 8.

Until now an order waited for a packer or for a box. Here it waits for something that another part of the model does: the courier leaving.

---

## Fire the Signal

A **signal** is a named event in the model. One task fires it, and every task that is waiting for it goes on at once. Declare it first. The courier comes again and again, so `once: false` lets the signal fire more than once:

=== "YAML"

    ```yaml title="docs/snippets/yaml/process_interaction.yaml:signal"
    signals:
      # Fired by the courier as it leaves with every order that waits for it,
      # and again at each later courier, so it is not one-shot
      courier_left: {once: false}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/process_interaction.py:signal"
    # Fired by the courier as it leaves with every order that waits for it,
    # and again at each later courier, so it is not one-shot
    app.add_signal("courier_left", once=False)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/process_interaction_low_level.py:signal"
    # Fired by the courier as it leaves with every order that waits for it,
    # and again at each later courier, so it is not one-shot
    "courier_left": Signal(env, "courier_left", once=False),
    ```

    `Signal` holds one pending SimPy `Event`. `wait()` returns it. `fire(value)` succeeds it and puts a fresh one in its place. So a process that starts waiting after a firing waits for the next firing. [SimPy Compatibility](../../reference/simpy/simpy-compatibility.md#events-and-timeout) describes events.

The courier is an arrival every 10 minutes, and its task fires the signal:

=== "YAML"

    ```yaml title="docs/snippets/yaml/process_interaction.yaml:courier"
    # A courier every 10 minutes
    couriers: {dist: constant, value: 10 min, spawn: collect}
    ```

    ```yaml title="docs/snippets/yaml/process_interaction.yaml:collect"
    collect:
      payload: {event_type: courier_left}
      # Fires courier_left with this payload, so every waiting order resumes
      signal: courier_left
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/process_interaction.py:courier"
    # A courier every 10 minutes
    .add_arrival("couriers", dist="constant", value=600)
    ```

    ```python title="docs/snippets/tutorials/process_interaction.py:collect"
    # Fires courier_left with this payload, so every waiting order resumes
    @app.task(signal="courier_left")
    def collect(task_id: int):
        return {"event_type": "courier_left"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/process_interaction_low_level.py:courier"
    # A courier every 10 minutes
    "couriers": DistributionConfig(dist="constant", value=600),
    ```

    ```python title="docs/snippets/tutorials/process_interaction_low_level.py:collect"
    def collect(env, shop, key, ids):
        """Fires courier_left with the payload, so every waiting order resumes."""
        task_id = next(ids["collect"])
        payload = {"event_type": "courier_left"}
        publish(env, key, "collect", task_id, payload)
        env.stats.task_finished("collect", task_id)
        shop["courier_left"].fire(payload)
        env.stats.flow_finished("couriers")
        yield env.timeout(0)
    ```

---

## Wait with a Time Limit

A packed order waits for whichever comes first: the courier, or the end of its patience. `any` holds the two, each with a name of your choice. Afterwards `wait.courier.done` tells you whether it was the courier, and `next` sends the order the right way:

=== "YAML"

    ```yaml title="docs/snippets/yaml/process_interaction.yaml:dispatch" hl_lines="3 4 5 6 9 10 11"
    dispatch:
      # The courier's departure, or the limit, whichever comes first
      wait:
        any:
          courier: {signal: courier_left}
          limit: {timeout: "${LIMIT:-5 min}"}
      payload: {event_type: dispatched}
      # wait.courier.done is true when the courier came before the limit
      next:
        when:
          - {condition: wait.courier.done, task: by_courier}
        default: by_post
    ```

    `"${LIMIT:-5 min}"` reads the environment variable `LIMIT`, 5 minutes when it is not set, so `desflow run process_interaction.yaml --var LIMIT="8 min"` runs the longer limit.

=== "Builder"

    ```python title="docs/snippets/tutorials/process_interaction.py:dispatch"
    @app.task(
        # The courier's departure, or the limit, whichever comes first
        wait=Wait(
            any={"courier": Wait(signal="courier_left"), "limit": Wait(timeout=limit)}
        ),
        # wait.courier.done is true when the courier came before the limit
        next=Next(
            when=[Rule(condition="wait.courier.done", task="by_courier")],
            default="by_post",
        ),
    )
    def dispatch(task_id: int):
        return {"event_type": "dispatched"}
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/process_interaction_low_level.py:dispatch"
    def dispatch(env, shop, key, ids):
        task_id = next(ids["dispatch"])
        publish(env, key, "dispatch", task_id, {"status": "queued"})
        env.stats.task_queued("dispatch", task_id)
        # The courier's departure, or the limit, whichever comes first
        courier = shop["courier_left"].wait()
        done = yield env.any_of([courier, env.timeout(shop["limit"])])
        publish(env, key, "dispatch", task_id, {"status": "started"})
        env.stats.task_started("dispatch", task_id)
        publish(env, key, "dispatch", task_id, {"event_type": "dispatched"})
        env.stats.task_finished("dispatch", task_id)
        # The courier came before the limit when its event is in the AnyOf's value
        task = "by_courier" if courier in done else "by_post"
        yield from send(env, key, task, ids)
    ```

    `env.any_of([...])` is the `AnyOf`. Its value holds the events that happened, so `courier in done` is the YAML's `wait.courier.done`.

The statistics count how many orders went each way and how long they waited:

=== "YAML"

    ```yaml title="docs/snippets/yaml/process_interaction.yaml:watch"
    # How many orders went each way, and the mean wait for dispatch, at the end
    stats: {level: typical, interval: 8 h}
    ```

=== "Builder"

    ```python title="docs/snippets/tutorials/process_interaction.py:watch"
    # How many orders went each way, and the mean wait for dispatch, at the end
    .with_stats("typical", interval=8 * 3600)
    ```

=== "Low-level"

    ```python title="docs/snippets/tutorials/process_interaction_low_level.py:watch"
    # How many orders went each way, and the mean wait for dispatch, at the end
    env.setup_stats("Shop", "typical", interval=8 * 3600)
    ```

---

## Compare the Two Limits

Save the files from [Full Files](#full-files) in one folder, and run a day of 8 hours with each limit:

=== "YAML"

    ```bash
    # Orders sent by courier and by post, and the mean wait for dispatch
    desflow run process_interaction.yaml --stdout | grep -E '(by_courier|by_post)\.finished"|dispatch\.wait_mean"' | tail -3
    # A limit of 8 minutes
    LIMIT="8 min" desflow run process_interaction.yaml --stdout | grep -E '(by_courier|by_post)\.finished"|dispatch\.wait_mean"' | tail -3
    ```

    <!-- records: courier-yaml -->
    ```text
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.dispatch.wait_mean","value":225.0344900431784}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.by_post.finished","value":7247}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.by_courier.finished","value":7131}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.dispatch.wait_mean","value":287.5709842609553}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.by_post.finished","value":2903}
    {"stream_type":"telemetry","sim_ts":28800.0,"timestamp":"...","path_id":"Shop.stats.tasks.by_courier.finished","value":11376}
    ```

=== "Builder"

    ```bash
    python process_interaction.py 2>/dev/null
    ```

    ```text
    limit 5 min: 7131 by courier, 7247 by post, mean wait  225.0 s
    limit 8 min: 11376 by courier, 2903 by post, mean wait  287.6 s
    ```

=== "Low-level"

    ```bash
    python process_interaction_low_level.py 2>/dev/null
    ```

    ```text
    limit 5 min: 7131 by courier, 7247 by post, mean wait  225.0 s
    limit 8 min: 11376 by courier, 2903 by post, mean wait  287.6 s
    ```

| Limit | By courier | By post | Mean wait |
|---|---|---|---|
| 5 minutes | 7,131 (50%) | 7,247 | 225 seconds |
| 8 minutes | 11,376 (80%) | 2,903 | 288 seconds |

![With a limit of 5 minutes, 7131 orders by courier and 7247 by post; with 8 minutes, 11376 by courier and 2903 by post](../../assets/charts/courier-shares.png)

**With 8 minutes, four orders in five go by courier.** The price is about one more minute of waiting on average.

You can check this without a computer. The courier comes every 10 minutes and an order is ready at any moment, so the wait for the next courier is anything from 0 to 10 minutes. A limit of 5 minutes covers half of that, and a limit of 8 covers 80%. A result that you can explain this simply is a good sign that the model is right. [Checking a Model](../studies/checking-a-model.md) has more checks of this kind.

---

## Key Takeaways

- A signal lets one task wake every task that waits for it.
- `any` waits for the first of several things, and `wait.<name>.done` tells you which one it was.
- Try the arithmetic beside the model whenever you can.

A task can also wait for all of several things, or for work that it started itself. [Signals and Waiting](../../build-a-model/waiting-and-signals/signals-and-waiting.md#wait-conditions) covers every kind, and [Wait for One or All](../../build-a-model/waiting-and-signals/wait-for-one-or-all.md) shows what happens when two come at the same moment.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/process_interaction.yaml"
        # The Waiting for a Signal tutorial: packed orders wait for the courier, with a limit.
        # Run it with: desflow run process_interaction.yaml
        # With a limit of 8 minutes: LIMIT="8 min" desflow run process_interaction.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: constant, value: 1.5 s}

        signals:
          # Fired by the courier as it leaves with every order that waits for it,
          # and again at each later courier, so it is not one-shot
          courier_left: {once: false}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}
          # A courier every 10 minutes
          couriers: {dist: constant, value: 10 min, spawn: collect}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: dispatch
          dispatch:
            # The courier's departure, or the limit, whichever comes first
            wait:
              any:
                courier: {signal: courier_left}
                limit: {timeout: "${LIMIT:-5 min}"}
            payload: {event_type: dispatched}
            # wait.courier.done is true when the courier came before the limit
            next:
              when:
                - {condition: wait.courier.done, task: by_courier}
              default: by_post
          by_courier:
            payload: {event_type: sent_by_courier}
          by_post:
            payload: {event_type: sent_by_post}
          collect:
            payload: {event_type: courier_left}
            # Fires courier_left with this payload, so every waiting order resumes
            signal: courier_left

        # How many orders went each way, and the mean wait for dispatch, at the end
        stats: {level: typical, interval: 8 h}

        egress:
          - {type: Console}

        run: {until: 8 h}
        ```

    === "Builder"

        ```python title="docs/snippets/tutorials/process_interaction.py"
        """The Waiting for a Signal tutorial: packed orders wait for the courier, with a limit.

        One packer, an order every 2 seconds on average, and a courier every 10 minutes. Every
        record is printed to the terminal, and the script prints how many orders went by courier
        and by post, with limits of 5 and 8 minutes, at the end. To see only those lines, run:
        python process_interaction.py 2>/dev/null
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Wait

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )


        def shop(limit: float = 300) -> SimulationContext:
            """The shop, where a packed order waits at most `limit` seconds for the courier."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=4)
                .add_service("packing", dist="constant", value=1.5)
                .add_arrival("orders", dist="exponential", rate=0.5)
                # A courier every 10 minutes
                .add_arrival("couriers", dist="constant", value=600)
                # How many orders went each way, and the mean wait for dispatch, at the end
                .with_stats("typical", interval=8 * 3600)
                .add_egress(ConsoleEgress())
            )
            # Fired by the courier as it leaves with every order that waits for it,
            # and again at each later courier, so it is not one-shot
            app.add_signal("courier_left", once=False)

            @app.task(service_id="packing", resource_id="packers", next="dispatch")
            def pack_order(task_id: int):
                return {"event_type": "order_packed"}

            @app.task(
                # The courier's departure, or the limit, whichever comes first
                wait=Wait(
                    any={"courier": Wait(signal="courier_left"), "limit": Wait(timeout=limit)}
                ),
                # wait.courier.done is true when the courier came before the limit
                next=Next(
                    when=[Rule(condition="wait.courier.done", task="by_courier")],
                    default="by_post",
                ),
            )
            def dispatch(task_id: int):
                return {"event_type": "dispatched"}


            @app.task()
            def by_courier(task_id: int):
                return {"event_type": "sent_by_courier"}

            @app.task()
            def by_post(task_id: int):
                return {"event_type": "sent_by_post"}

            # Fires courier_left with this payload, so every waiting order resumes
            @app.task(signal="courier_left")
            def collect(task_id: int):
                return {"event_type": "courier_left"}


            for arrival, task, name in (
                ("orders", pack_order, "pack_order"),
                ("couriers", collect, "collect"),
            ):

                def loop(context: SimulationContext, arrival=arrival, task=task, name=name):
                    while True:
                        entity = yield context.wait_for_arrival(arrival)
                        context.spawn(task(context.next_instance(name), entity=entity))

                app.arrival_loop(arrival)(loop)
            return app


        def outcomes(limit: float) -> dict:
            """Runs eight hours and returns how orders went, and the mean wait for dispatch."""
            app = shop(limit)
            app.run(until="8 h")
            readings = app.env.stats.readings()
            name = "Shop.stats.tasks.{}".format
            return {
                "by_courier": readings[name("by_courier.finished")],
                "by_post": readings[name("by_post.finished")],
                "wait_mean": readings[name("dispatch.wait_mean")],
            }


        if __name__ == "__main__":
            for limit in (300, 480):
                result = outcomes(limit)
                print(
                    f"limit {limit / 60:.0f} min: {result['by_courier']} by courier, "
                    f"{result['by_post']} by post, mean wait {result['wait_mean']:6.1f} s"
                )
        ```

    === "Low-level"

        ```python title="docs/snippets/tutorials/process_interaction_low_level.py"
        """The Waiting for a Signal tutorial: packed orders wait for the courier, with a limit.

        One packer, an order every 2 seconds on average, and a courier every 10 minutes. Every
        record is printed to the terminal, and the script prints how many orders went by courier
        and by post, with limits of 5 and 8 minutes, at the end. To see only those lines, run:
        python process_interaction_low_level.py 2>/dev/null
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
            Signal,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.5),
                # A courier every 10 minutes
                "couriers": DistributionConfig(dist="constant", value=600),
            },
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )


        def publish(env, key, task, task_id, value):
            env.publish_event(key, value, task=task, instance=task_id)


        def pack_order(env, sampler, shop, key, ids):
            task_id, path_id = next(ids["pack_order"]), "Shop.service.packing"
            publish(
                env,
                key,
                "pack_order",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
            )
            env.stats.task_queued("pack_order", task_id)
            with shop["packers"].request() as request:
                yield request
                started = {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
                publish(env, key, "pack_order", task_id, started)
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                publish(env, key, "pack_order", task_id, {"event_type": "order_packed"})
                env.stats.task_finished("pack_order", task_id)
            yield from dispatch(env, shop, key, ids)


        def dispatch(env, shop, key, ids):
            task_id = next(ids["dispatch"])
            publish(env, key, "dispatch", task_id, {"status": "queued"})
            env.stats.task_queued("dispatch", task_id)
            # The courier's departure, or the limit, whichever comes first
            courier = shop["courier_left"].wait()
            done = yield env.any_of([courier, env.timeout(shop["limit"])])
            publish(env, key, "dispatch", task_id, {"status": "started"})
            env.stats.task_started("dispatch", task_id)
            publish(env, key, "dispatch", task_id, {"event_type": "dispatched"})
            env.stats.task_finished("dispatch", task_id)
            # The courier came before the limit when its event is in the AnyOf's value
            task = "by_courier" if courier in done else "by_post"
            yield from send(env, key, task, ids)


        def send(env, key, task, ids):
            task_id = next(ids[task])
            publish(env, key, task, task_id, {"event_type": f"sent_{task}"})
            env.stats.task_finished(task, task_id)
            env.stats.flow_finished("orders")
            yield env.timeout(0)


        def collect(env, shop, key, ids):
            """Fires courier_left with the payload, so every waiting order resumes."""
            task_id = next(ids["collect"])
            payload = {"event_type": "courier_left"}
            publish(env, key, "collect", task_id, payload)
            env.stats.task_finished("collect", task_id)
            shop["courier_left"].fire(payload)
            env.stats.flow_finished("couriers")
            yield env.timeout(0)


        def generator(env, sampler, shop, arrival, ids):
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                key = f"{arrival}-{number}"
                if arrival == "orders":
                    env.process(pack_order(env, sampler, shop, key, ids))
                else:
                    env.process(collect(env, shop, key, ids))


        def run(limit=300, until=8 * 3600, factor=0.0):
            env = DynamicRealtimeEnvironment(factor=factor)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # How many orders went each way, and the mean wait for dispatch, at the end
            env.setup_stats("Shop", "typical", interval=8 * 3600)
            shop = {
                "packers": DynamicResource(env, "Shop", "packers"),
                # Fired by the courier as it leaves with every order that waits for it,
                # and again at each later courier, so it is not one-shot
                "courier_left": Signal(env, "courier_left", once=False),
                "limit": limit,
            }
            names = ("pack_order", "dispatch", "by_courier", "by_post", "collect")
            ids = {name: itertools.count() for name in names}
            sampler = Sampler(seed=42)
            env.process(generator(env, sampler, shop, "orders", ids))
            env.process(generator(env, sampler, shop, "couriers", ids))
            try:
                env.run(until=until)
            finally:
                env.teardown()
            return env


        def outcomes(limit: float) -> dict:
            """Runs eight hours and returns how orders went, and the mean wait for dispatch."""
            readings = run(limit).stats.readings()
            name = "Shop.stats.tasks.{}".format
            return {
                "by_courier": readings[name("by_courier.finished")],
                "by_post": readings[name("by_post.finished")],
                "wait_mean": readings[name("dispatch.wait_mean")],
            }


        if __name__ == "__main__":
            for limit in (300, 480):
                result = outcomes(limit)
                print(
                    f"limit {limit / 60:.0f} min: {result['by_courier']} by courier, "
                    f"{result['by_post']} by post, mean wait {result['wait_mean']:6.1f} s"
                )
        ```
