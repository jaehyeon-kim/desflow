# Write to Kafka

The Kafka [sink](../write-records-out/choose-a-sink.md) sends the records of a run to topics of a Kafka cluster that is already running. Install the extra with `pip install "desflow[kafka]"`.

---

## Configure the Sink

=== "YAML"

    ```yaml title="docs/snippets/full/message-sinks/kafka_sink.yaml:kafka-egress"
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-events
        telemetry_topic: sim-telemetry
    ```

=== "Builder"

    ```python title="docs/snippets/full/message-sinks/kafka_sink.py:kafka-egress"
    app.add_egress(
        KafkaEgress(
            bootstrap_servers="127.0.0.1:9092",
            event_topic="sim-events",
            telemetry_topic="sim-telemetry",
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/message-sinks/kafka_sink_low_level.py:kafka-egress"
    env.setup_egress(
        [
            KafkaEgress(
                bootstrap_servers="127.0.0.1:9092",
                event_topic="sim-events",
                telemetry_topic="sim-telemetry",
            )
        ]
    )
    ```

Events go to one topic and telemetry to another. All records with the same key go to the same partition, so the events of one order stay in the right order. A run that makes records fast sends them from a second process, unless you set `own_process: false`. On Windows the sink always stays in the process of the run.

**The second process compresses lz4 at level 3.** That is faster than level 9, the default of the client library aiokafka, and the compressed records are 3 to 4 percent larger. aiokafka has no setting for the level yet: its [issue 1028](https://github.com/aio-libs/aiokafka/issues/1028) and [pull request 1121](https://github.com/aio-libs/aiokafka/pull/1121) are about it. So the process changes the level itself. When it starts, it compresses a sample and reads it back, and it keeps level 9 when that fails.

**A record can arrive twice.** After an error of the broker, the sink connects again and sends the records that were not confirmed. One of them may have arrived already. So let your consumer ignore a record it has seen: one with the same `task`, `instance` and `value.status`. The key alone is not enough. An order writes a `queued`, a `started` and a finished record with one key and one `instance`, and only the first two have a `status`. For the finished records, use an id of the payload, such as `order_id`. A new run counts `instance` from 0 again.

---

## Create and Empty Topics

`topic_policy` says what happens to the topics at the start:

| Mode | What it does |
|---|---|
| `create` | creates a missing topic, with one partition. This is the default |
| `drop_and_create` | deletes the topic first, **with everything in it** |
| `manual` | nothing. You create the topics |

It can also set the partitions and other settings, for all topics or for one:

=== "YAML"

    ```yaml title="docs/snippets/full/message-sinks/kafka_topics.yaml:kafka-topics"
    # The policy covers the event and telemetry topics: three partitions each, with a
    # retention setting. sim-audit is created too, with one partition of its own
    - type: Kafka
      config:
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        event_topic: sim-events
        telemetry_topic: sim-telemetry
        topic_policy:
          mode: create
          partitions: 3
          topic_configs: {retention.ms: 3600000}
        topics:
          sim-audit: {partitions: 1}
    ```

=== "Builder"

    ```python title="docs/snippets/full/message-sinks/kafka_topics.py:kafka-topics"
    # The policy covers the event and telemetry topics: three partitions each, with a
    # retention setting. sim-audit is created too, with one partition of its own
    app.add_egress(
        KafkaEgress(
            bootstrap_servers="127.0.0.1:9092",
            event_topic="sim-events",
            telemetry_topic="sim-telemetry",
            topic_policy={
                "mode": "create",
                "partitions": 3,
                "topic_configs": {"retention.ms": 3600000},
            },
            topics={"sim-audit": {"partitions": 1}},
        )
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/message-sinks/kafka_topics_low_level.py:kafka-topics"
    # The policy covers the event and telemetry topics: three partitions each, with a
    # retention setting. sim-audit is created too, with one partition of its own
    kafka = KafkaEgress(
        bootstrap_servers="127.0.0.1:9092",
        event_topic="sim-events",
        telemetry_topic="sim-telemetry",
        topic_policy={
            "mode": "create",
            "partitions": 3,
            "topic_configs": {"retention.ms": 3600000},
        },
        topics={"sim-audit": {"partitions": 1}},
    )
    env.setup_egress([kafka])
    ```

---

## Choose the Topic of a Record

- Put `__topic__` with the name into the payload. It is taken out before the record is sent.
- Or give the sink a `topic_router`, a function that gets the record. It wins over `__topic__`. With a router, only the topics named under `topics` are created.

[Route Records to Topics](route-records-to-topics.md) shows both.

---

## Avro, Protobuf and Passwords

`serializer` has a `type` such as `confluent_avro`, `confluent_json_schema`, `confluent_protobuf`, `glue_avro`, `glue_json_schema` or `glue_protobuf`, for all topics or for one. [Avro and Schema Registry](avro-and-schema-registry.md) and [JSON Schema, Protobuf, Glue](json-schema-protobuf-glue.md) show them. `ssl` and `sasl_oauth_token_provider` are for a cluster with a login, as in [Connect to Secure Kafka](connect-to-secure-kafka.md).

Files named in a blueprint, such as a schema or a certificate, are looked for beside the blueprint. In the builder, they are looked for where you start the script.

---

## Full Files

??? example "Configure the Sink"

    === "YAML"

        ```yaml title="docs/snippets/full/message-sinks/kafka_sink.yaml"
        # A shop that writes events and telemetry to two Kafka topics.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite.
        #
        # Run it with: desflow run kafka_sink.yaml
        # See its records first: desflow run kafka_sink.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: sim-events
              telemetry_topic: sim-telemetry

        stats: {level: basic, interval: 10}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/message-sinks/kafka_sink.py"
        """A shop that writes events and telemetry to two Kafka topics, builder API.

        Needs the kafka extra and a broker: odctl up kafka-lite.

        Run it with: python kafka_sink.py
        See its records first: desflow run kafka_sink.py --sample 5
        """

        from desflow import KafkaEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("basic", interval=10)

        app.add_egress(
            KafkaEgress(
                bootstrap_servers="127.0.0.1:9092",
                event_topic="sim-events",
                telemetry_topic="sim-telemetry",
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/message-sinks/kafka_sink_low_level.py"
        """A shop that writes events and telemetry to two Kafka topics, low-level API.

        Needs the kafka extra and a broker: odctl up kafka-lite.

        Run it with: python kafka_sink_low_level.py
        See its records first: desflow run kafka_sink_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress(
                [
                    KafkaEgress(
                        bootstrap_servers="127.0.0.1:9092",
                        event_topic="sim-events",
                        telemetry_topic="sim-telemetry",
                    )
                ]
            )
            env.setup_stats("Shop", "basic", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```

??? example "Create and Empty Topics"

    === "YAML"

        ```yaml title="docs/snippets/full/message-sinks/kafka_topics.yaml"
        # A shop that creates its Kafka topics with settings of their own.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite.
        #
        # Run it with: desflow run kafka_topics.yaml
        # See its records first: desflow run kafka_topics.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # The policy covers the event and telemetry topics: three partitions each, with a
          # retention setting. sim-audit is created too, with one partition of its own
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: sim-events
              telemetry_topic: sim-telemetry
              topic_policy:
                mode: create
                partitions: 3
                topic_configs: {retention.ms: 3600000}
              topics:
                sim-audit: {partitions: 1}

        stats: {level: basic, interval: 10}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/message-sinks/kafka_topics.py"
        """A shop that creates its Kafka topics with settings of their own, builder API.

        Needs the kafka extra and a broker: odctl up kafka-lite.

        Run it with: python kafka_topics.py
        See its records first: desflow run kafka_topics.py --sample 5
        """

        from desflow import KafkaEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("basic", interval=10)

        # The policy covers the event and telemetry topics: three partitions each, with a
        # retention setting. sim-audit is created too, with one partition of its own
        app.add_egress(
            KafkaEgress(
                bootstrap_servers="127.0.0.1:9092",
                event_topic="sim-events",
                telemetry_topic="sim-telemetry",
                topic_policy={
                    "mode": "create",
                    "partitions": 3,
                    "topic_configs": {"retention.ms": 3600000},
                },
                topics={"sim-audit": {"partitions": 1}},
            )
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/message-sinks/kafka_topics_low_level.py"
        """A shop that creates its Kafka topics with settings of their own, low-level API.

        Needs the kafka extra and a broker: odctl up kafka-lite.

        Run it with: python kafka_topics_low_level.py
        See its records first: desflow run kafka_topics_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            # The policy covers the event and telemetry topics: three partitions each, with a
            # retention setting. sim-audit is created too, with one partition of its own
            kafka = KafkaEgress(
                bootstrap_servers="127.0.0.1:9092",
                event_topic="sim-events",
                telemetry_topic="sim-telemetry",
                topic_policy={
                    "mode": "create",
                    "partitions": 3,
                    "topic_configs": {"retention.ms": 3600000},
                },
                topics={"sim-audit": {"partitions": 1}},
            )
            env.setup_egress([kafka])
            env.setup_stats("Shop", "basic", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```
