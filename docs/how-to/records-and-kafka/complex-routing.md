# Route Records to Topics

Failed orders should wake somebody up. Packed orders should not. This page sends each record to the Kafka topic where it belongs: failed orders to an alarm topic, measurements to a topic of their own, and everything else to the event topic.

---

## Before You Start

- [Kafka, Redis and PostgreSQL](../../user-guide/live-runs-and-connectors/message-sinks.md#kafka) explains `KafkaEgress` and its two default topics.
- Install the Kafka connectors: `pip install "desflow[kafka]"`.
- Start a broker with `odctl up kafka-lite`. [Services on Your Machine](../../get-started/local-services.md) shows how to get odctl. When you are done, `odctl down kafka-lite --volumes` removes it.

---

## Steps

### Name the Topic in the Payload

Write the topic into the payload as `__topic__`. The sink sends the record there, and removes the key. Events without it go to the event topic, and telemetry always goes to its own.

In this shop every tenth order fails. A failed order goes to `system-alarms`, and a packed one to `shop-events`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complex_routing.yaml:shop"
    resources:
      packers: {current_cap: 1, max_cap: 1}

    services:
      packing: {dist: constant, value: 1.5 s}

    arrivals:
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        vars:
          failed: {gen: expr, expr: "process.instance % 10 == 9"}  # every tenth order
        payload:
          status: {gen: when, condition: failed, then: packing_failed, else: packed}
          __topic__: {gen: when, condition: failed, then: system-alarms, else: shop-events}

    stats: {level: minimal, interval: 10}  # readings for shop-telemetry
    ```

=== "Builder"

    ```python title="docs/snippets/guides/complex_routing.py:shop"
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_egress(egress)
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.add_arrival("orders", "exponential", rate=0.5, spawn="pack_order")
    app.add_service("packing", "constant", value=1.5)
    app.with_stats("minimal", interval=10)  # readings for shop-telemetry
    payload = Template(
        {
            "status": {
                "gen": "when",
                "condition": "failed",
                "then": "packing_failed",
                "else": "packed",
            },
            "__topic__": {
                "gen": "when",
                "condition": "failed",
                "then": "system-alarms",
                "else": "shop-events",
            },
        },
        name="tasks.pack_order",
        vars={"failed": {"gen": "expr", "expr": "process.instance % 10 == 9"}},
    )

    @app.task(name="pack_order", service_id="packing", resource_id="packers")
    def pack_order(task_id):
        """Gives one order record."""
        return payload
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/complex_routing_low_level.py:shop"
    def pack_order(env, packers, sampler, key, task_id):
        path_id = "Shop.service.packing"
        stats = env.stats
        queued = {"path_id": path_id, "sim_id": "Shop", "service": "packing"}
        env.publish_event(key, {**queued, "status": "queued"}, "pack_order", task_id)
        stats.task_queued("pack_order", task_id)
        with packers.request() as unit:
            yield unit
            env.publish_event(key, {**queued, "status": "started"}, "pack_order", task_id)
            stats.task_started("pack_order", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            failed = task_id % 10 == 9  # every tenth order
            payload = {
                "status": "packing_failed" if failed else "packed",
                "__topic__": "system-alarms" if failed else "shop-events",
            }
            env.publish_event(key, payload, "pack_order", task_id)
            stats.task_finished("pack_order", task_id)


    def orders(env, packers, sampler):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))
    ```

The `queued` and `started` records name no topic, so they go to the event topic.

### Create the Topics

The sink creates the event topic and the telemetry topic by itself. It cannot know a topic that only a payload names, so list that one in `topics`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complex_routing.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          event_topic: shop-events
          telemetry_topic: shop-telemetry
          topic_policy: create
          topics:
            system-alarms: {}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/complex_routing.py:egress"
    def payload_egress() -> KafkaEgress:
        """Sends each record to the topic its payload names, and creates the topics."""
        return KafkaEgress(
            bootstrap_servers=BOOTSTRAP,
            event_topic="shop-events",
            telemetry_topic="shop-telemetry",
            topic_policy="create",
            topics={"system-alarms": {}},
        )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/complex_routing_low_level.py:egress"
    def payload_egress() -> KafkaEgress:
        """Sends each record to the topic its payload names, and creates the topics."""
        return KafkaEgress(
            bootstrap_servers=BOOTSTRAP,
            event_topic="shop-events",
            telemetry_topic="shop-telemetry",
            topic_policy="create",
            topics={"system-alarms": {}},
        )
    ```

`topic_policy` says what happens to topics at the start of a run. `create`, the default, makes those that are missing. `drop_and_create` **deletes them with their messages** and makes them again. `manual` does nothing.

### Pick the Topic with a Function

Sometimes the topic depends on more than one payload can say. Then write a function, a `topic_router`. It gets one record and returns the name of a topic.

Two things to know:

- It gets telemetry too, so it must return a topic for everything.
- It replaces `__topic__`. The sink then creates only the topics in `topics`.

To leave records out, do not use the router. Give the sink a [`when`](../../user-guide/live-runs-and-connectors/egress.md#choose-what-each-sink-gets).

![custom_kafka_router sends telemetry to shop-telemetry, events with status packing_failed or level ERROR to system-alarms, and any other event to shop-events](../../assets/diagrams/record-router.png)

This router does the same as the payload above. All forms use it, from `complex_routing_logic.py`:

```python title="docs/snippets/yaml/complex_routing_logic.py:router"
def custom_kafka_router(data: Dict[str, Any]) -> str:
    """Picks a topic for each record by its kind and its value."""
    if data.get("stream_type") == "telemetry":
        return "shop-telemetry"

    value = data.get("value")
    if isinstance(value, dict) and (
        value.get("status") == "packing_failed" or value.get("level") == "ERROR"
    ):
        return "system-alarms"

    # Every other event, including a payload that is not a dict.
    return "shop-events"
```

Give it to the sink:

=== "YAML"

    ```yaml title="docs/snippets/yaml/complex_routing_router.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          topic_router: !python complex_routing_logic.custom_kafka_router
          topics:  # with a router, name the topics it uses
            shop-events: {}
            shop-telemetry: {}
            system-alarms: {}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/complex_routing.py:router"
    def router_egress() -> KafkaEgress:
        """Sends each record to the topic a function picks."""
        return KafkaEgress(
            bootstrap_servers=BOOTSTRAP,
            topic_router=custom_kafka_router,
            topics={"shop-events": {}, "shop-telemetry": {}, "system-alarms": {}},
        )
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/complex_routing_low_level.py:router"
    def router_egress() -> KafkaEgress:
        """Sends each record to the topic a function picks."""
        return KafkaEgress(
            bootstrap_servers=BOOTSTRAP,
            topic_router=custom_kafka_router,
            topics={"shop-events": {}, "shop-telemetry": {}, "system-alarms": {}},
        )
    ```

Run `desflow run complex_routing.yaml` for the topic in the payload, and `desflow run complex_routing_router.yaml` for the function. The scripts `complex_routing.py` and `complex_routing_low_level.py` do the first, and with `ROUTING=router` in front, the second.

---

## Check the Result

Open the Kafka UI at http://127.0.0.1:8086. It lists `shop-events`, `shop-telemetry` and `system-alarms`. In one simulated minute, `system-alarms` gets two messages, for `orders-10` and `orders-20`, with the value `{"status": "packing_failed"}`. No message contains `__topic__`. Both ways and all three forms send the same messages.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/complex_routing.yaml"
        # The Route Records to Topics guide: a shop whose failed orders go to their own Kafka
        # topic. Needs a broker on 127.0.0.1:9092 (odctl up kafka-lite). Run it with
        # desflow run complex_routing.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: shop-events
              telemetry_topic: shop-telemetry
              topic_policy: create
              topics:
                system-alarms: {}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            vars:
              failed: {gen: expr, expr: "process.instance % 10 == 9"}  # every tenth order
            payload:
              status: {gen: when, condition: failed, then: packing_failed, else: packed}
              __topic__: {gen: when, condition: failed, then: system-alarms, else: shop-events}

        stats: {level: minimal, interval: 10}  # readings for shop-telemetry

        run: {until: 1 min}
        ```

        ```yaml title="docs/snippets/yaml/complex_routing_router.yaml"
        # The Route Records to Topics guide: the same shop, with a function that picks the
        # topic. Needs a broker on 127.0.0.1:9092 (odctl up kafka-lite). Run it with
        # desflow run complex_routing_router.yaml, beside complex_routing_logic.py
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              topic_router: !python complex_routing_logic.custom_kafka_router
              topics:  # with a router, name the topics it uses
                shop-events: {}
                shop-telemetry: {}
                system-alarms: {}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 1.5 s}

        arrivals:
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            vars:
              failed: {gen: expr, expr: "process.instance % 10 == 9"}  # every tenth order
            payload:
              status: {gen: when, condition: failed, then: packing_failed, else: packed}

        stats: {level: minimal, interval: 10}  # readings for shop-telemetry

        run: {until: 1 min}
        ```

        ```python title="docs/snippets/yaml/complex_routing_logic.py"
        """The Route Records to Topics guide: the function that picks a topic for each record."""

        from typing import Any, Dict


        def custom_kafka_router(data: Dict[str, Any]) -> str:
            """Picks a topic for each record by its kind and its value."""
            if data.get("stream_type") == "telemetry":
                return "shop-telemetry"

            value = data.get("value")
            if isinstance(value, dict) and (
                value.get("status") == "packing_failed" or value.get("level") == "ERROR"
            ):
                return "system-alarms"

            # Every other event, including a payload that is not a dict.
            return "shop-events"


        ```

    === "Builder"

        ```python title="docs/snippets/guides/complex_routing.py"
        """The Route Records to Topics guide: a shop whose failed orders go to their own topic.

        It needs a Kafka broker on 127.0.0.1:9092: start one with `odctl up kafka-lite`. Run it
        with `python complex_routing.py`, beside complex_routing_logic.py; it runs for one
        minute. With ROUTING=router in the environment, `python complex_routing.py` sends the
        records through a function instead, which wins over the topic in the payload.
        """

        import logging
        import os

        from complex_routing_logic import custom_kafka_router
        from desflow import KafkaEgress, SimulationContext
        from desflow.values import Template

        BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


        def payload_egress() -> KafkaEgress:
            """Sends each record to the topic its payload names, and creates the topics."""
            return KafkaEgress(
                bootstrap_servers=BOOTSTRAP,
                event_topic="shop-events",
                telemetry_topic="shop-telemetry",
                topic_policy="create",
                topics={"system-alarms": {}},
            )


        def router_egress() -> KafkaEgress:
            """Sends each record to the topic a function picks."""
            return KafkaEgress(
                bootstrap_servers=BOOTSTRAP,
                topic_router=custom_kafka_router,
                topics={"shop-events": {}, "shop-telemetry": {}, "system-alarms": {}},
            )


        def build(egress: KafkaEgress) -> SimulationContext:
            """Builds the shop, whose payload names a topic, with `egress` as its one sink."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            app.add_egress(egress)
            app.add_resource("packers", current_cap=1, max_cap=1)
            app.add_arrival("orders", "exponential", rate=0.5, spawn="pack_order")
            app.add_service("packing", "constant", value=1.5)
            app.with_stats("minimal", interval=10)  # readings for shop-telemetry
            payload = Template(
                {
                    "status": {
                        "gen": "when",
                        "condition": "failed",
                        "then": "packing_failed",
                        "else": "packed",
                    },
                    "__topic__": {
                        "gen": "when",
                        "condition": "failed",
                        "then": "system-alarms",
                        "else": "shop-events",
                    },
                },
                name="tasks.pack_order",
                vars={"failed": {"gen": "expr", "expr": "process.instance % 10 == 9"}},
            )

            @app.task(name="pack_order", service_id="packing", resource_id="packers")
            def pack_order(task_id):
                """Gives one order record."""
                return payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            chosen = (
                router_egress() if os.environ.get("ROUTING") == "router" else payload_egress()
            )
            build(chosen).run(until="1 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/complex_routing_low_level.py"
        """The Route Records to Topics guide, low-level API: a shop whose failed orders go to
        their own topic.

        It needs a Kafka broker on 127.0.0.1:9092: start one with `odctl up kafka-lite`. Run it
        with `python complex_routing_low_level.py`, beside complex_routing_logic.py; it runs
        for one minute. With ROUTING=router in the environment, it sends the records through a
        function instead, which wins over the topic in the payload.
        """

        import itertools
        import logging
        import os

        from complex_routing_logic import custom_kafka_router
        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaEgress,
            Sampler,
            SimParameter,
        )

        BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={"packing": DistributionConfig(dist="constant", value=1.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
        )


        def payload_egress() -> KafkaEgress:
            """Sends each record to the topic its payload names, and creates the topics."""
            return KafkaEgress(
                bootstrap_servers=BOOTSTRAP,
                event_topic="shop-events",
                telemetry_topic="shop-telemetry",
                topic_policy="create",
                topics={"system-alarms": {}},
            )


        def router_egress() -> KafkaEgress:
            """Sends each record to the topic a function picks."""
            return KafkaEgress(
                bootstrap_servers=BOOTSTRAP,
                topic_router=custom_kafka_router,
                topics={"shop-events": {}, "shop-telemetry": {}, "system-alarms": {}},
            )


        def pack_order(env, packers, sampler, key, task_id):
            path_id = "Shop.service.packing"
            stats = env.stats
            queued = {"path_id": path_id, "sim_id": "Shop", "service": "packing"}
            env.publish_event(key, {**queued, "status": "queued"}, "pack_order", task_id)
            stats.task_queued("pack_order", task_id)
            with packers.request() as unit:
                yield unit
                env.publish_event(key, {**queued, "status": "started"}, "pack_order", task_id)
                stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                failed = task_id % 10 == 9  # every tenth order
                payload = {
                    "status": "packing_failed" if failed else "packed",
                    "__topic__": "system-alarms" if failed else "shop-events",
                }
                env.publish_event(key, payload, "pack_order", task_id)
                stats.task_finished("pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for number in itertools.count(1):
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, sampler, f"orders-{number}", number - 1))


        def run(until=60.0, egress=None):
            """Runs the shop unpaced into `egress`, which is `payload_egress()` unless given."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([egress or payload_egress()])
            env.setup_stats("Shop", "minimal", interval=10)  # readings for shop-telemetry
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, packers, Sampler(seed=42)))
            try:
                env.run(until=until)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run(router_egress() if os.environ.get("ROUTING") == "router" else payload_egress())
        ```
