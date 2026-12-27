# Kafka, Redis and PostgreSQL

These [sinks](egress.md) send records to a service that is already running: a Kafka topic, a Redis Stream or a PostgreSQL table.

---

## Kafka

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

Events go to one topic and telemetry to another. All records with the same key go to the same partition, so the events of one order stay in the right order.

**A record can arrive twice.** After an error of the broker, the sink connects again and sends the records that were not confirmed. One of them may have arrived already. So let your consumer ignore a record it has seen: one with the same `task`, `instance` and `value.status`. The key alone is not enough. An order writes a `queued`, a `started` and a finished record with one key and one `instance`, and only the first two have a `status`. For the finished records, use an id of the payload, such as `order_id`. A new run counts `instance` from 0 again.

### Create and Empty Topics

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

### Choose the Topic of a Record

- Put `__topic__` with the name into the payload. It is taken out before the record is sent.
- Or give the sink a `topic_router`, a function that gets the record. It wins over `__topic__`. With a router, only the topics named under `topics` are created.

[Route Records to Topics](../../how-to/records-and-kafka/complex-routing.md) shows both.

### Avro, Protobuf and Passwords

`serializer` has a `type` such as `confluent_avro`, `confluent_json_schema`, `confluent_protobuf`, `glue_avro`, `glue_json_schema` or `glue_protobuf`, for all topics or for one. [Avro and Schema Registry](../../how-to/records-and-kafka/avro-and-pydantic.md) and [JSON Schema, Protobuf, Glue](../../how-to/records-and-kafka/json-schema-and-protobuf.md) show them. `ssl` and `sasl_oauth_token_provider` are for a cluster with a login, as in [Connect to Secure Kafka](../../how-to/records-and-kafka/kafka-security.md).

Files named in a blueprint, such as a schema or a certificate, are looked for beside the blueprint. In the builder, they are looked for where you start the script.

---

## Redis

Each record is added to a Redis Stream, as JSON in the field `payload`:

=== "YAML"

    ```yaml title="docs/snippets/full/message-sinks/redis_sink.yaml:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    - type: Redis
      config: {url: redis://user:password@127.0.0.1:6379/0, stream_name: events}
    ```

=== "Builder"

    ```python title="docs/snippets/full/message-sinks/redis_sink.py:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    app.add_egress(
        RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/message-sinks/redis_sink_low_level.py:redis-egress"
    # XADD to the events stream, unless a record's value names another in __stream__
    env.setup_egress(
        [RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")]
    )
    ```

To choose the stream for a record, put `__stream__` into the payload. It is taken out before writing.

---

## PostgreSQL

=== "YAML"

    ```yaml title="docs/snippets/full/message-sinks/postgres_sink.yaml:postgres-egress"
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: orders
    ```

=== "Builder"

    ```python title="docs/snippets/full/message-sinks/postgres_sink.py:postgres-egress"
    dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
    app.add_egress(PostgresEgress(dsn, table_name="orders"))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/message-sinks/postgres_sink_low_level.py:postgres-egress"
    dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
    env.setup_egress([PostgresEgress(dsn, table_name="orders")])
    ```

A field of the payload goes into the column of the same name, and fields without a column are left out. `sim_ts`, `timestamp`, `event_id` (the key of the record), `path_id`, `task` and `instance` are filled if the table has them. Only events whose value is a mapping are written, and labels on a labels sink.

- **Tables:** describe them under `tables`, with `columns` and `primary_key`, and they are created. `table_policy` is as for [Iceberg](../../how-to/storage-and-tables/iceberg-tables.md#create-and-empty-tables).
- **Several tables:** put `__table__` into the payload. Only the sink with this `table_name` writes it.
- **Names with capitals** are read in lower case, as PostgreSQL does.

If a row with the same key exists, the record is skipped. When an order changes from packed to shipped, you want to update the row instead:

=== "YAML"

    ```yaml title="docs/snippets/full/message-sinks/postgres_upsert.yaml:postgres-upsert"
    - type: Postgres
      config:
        connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
        table_name: orders
        upsert_keys: [order_id]
    ```

=== "Builder"

    ```python title="docs/snippets/full/message-sinks/postgres_upsert.py:postgres-upsert"
    app.add_egress(PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"]))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/message-sinks/postgres_upsert_low_level.py:postgres-upsert"
    env.setup_egress(
        [PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"])]
    )
    ```

The key needs a unique index. Only the columns that the record has are changed. A record without the key is skipped, with a warning.

---

## Full Files

??? example "Kafka"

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

??? example "Redis"

    === "YAML"

        ```yaml title="docs/snippets/full/message-sinks/redis_sink.yaml"
        # A shop that adds its records to a Redis Stream.
        #
        # Needs the redis extra and a server: odctl up valkey.
        #
        # Run it with: desflow run redis_sink.yaml
        # See its records first: desflow run redis_sink.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # XADD to the events stream, unless a record's value names another in __stream__
          - type: Redis
            config: {url: redis://user:password@127.0.0.1:6379/0, stream_name: events}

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

        ```python title="docs/snippets/full/message-sinks/redis_sink.py"
        """A shop that adds its records to a Redis Stream, builder API.

        Needs the redis extra and a server: odctl up valkey.

        Run it with: python redis_sink.py
        See its records first: desflow run redis_sink.py --sample 5
        """

        from desflow import RedisEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("basic", interval=10)

        # XADD to the events stream, unless a record's value names another in __stream__
        app.add_egress(
            RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/message-sinks/redis_sink_low_level.py"
        """A shop that adds its records to a Redis Stream, low-level API.

        Needs the redis extra and a server: odctl up valkey.

        Run it with: python redis_sink_low_level.py
        See its records first: desflow run redis_sink_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            RedisEgress,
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
            # XADD to the events stream, unless a record's value names another in __stream__
            env.setup_egress(
                [RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")]
            )
            env.setup_stats("Shop", "basic", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```

??? example "PostgreSQL"

    === "YAML"

        ```yaml title="docs/snippets/full/message-sinks/postgres_sink.yaml"
        # A shop that writes each packed order as a row of a table.
        #
        # Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        # orders (order_id INT PRIMARY KEY, event_type TEXT);
        #
        # Run it with: desflow run postgres_sink.yaml
        # See its records first: desflow run postgres_sink.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              table_name: orders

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

        ```python title="docs/snippets/full/message-sinks/postgres_sink.py"
        """A shop that writes each packed order as a row of a table, builder API.

        Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        orders (order_id INT PRIMARY KEY, event_type TEXT);

        Run it with: python postgres_sink.py
        See its records first: desflow run postgres_sink.py --sample 5
        """

        from desflow import PostgresEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

        dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
        app.add_egress(PostgresEgress(dsn, table_name="orders"))


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/message-sinks/postgres_sink_low_level.py"
        """A shop that writes each packed order as a row of a table, low-level API.

        Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        orders (order_id INT PRIMARY KEY, event_type TEXT);

        Run it with: python postgres_sink_low_level.py
        See its records first: desflow run postgres_sink_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            PostgresEgress,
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
            dsn = "postgresql://user:password@127.0.0.1:5432/odctl"
            env.setup_egress([PostgresEgress(dsn, table_name="orders")])
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```

??? example "PostgreSQL: Update the Row"

    === "YAML"

        ```yaml title="docs/snippets/full/message-sinks/postgres_upsert.yaml"
        # A shop that updates the row of an order when it is shipped.
        #
        # Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        # orders (order_id INT PRIMARY KEY, event_type TEXT);
        #
        # Run it with: desflow run postgres_upsert.yaml
        # See its records first: desflow run postgres_upsert.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              table_name: orders
              upsert_keys: [order_id]

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}
          shipping: {dist: constant, value: 5}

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
            next: ship_order
          ship_order:
            service: shipping
            payload:
              event_type: order_shipped
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/message-sinks/postgres_upsert.py"
        """A shop that updates the row of an order when it is shipped, builder API.

        Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        orders (order_id INT PRIMARY KEY, event_type TEXT);

        Run it with: python postgres_upsert.py
        See its records first: desflow run postgres_upsert.py --sample 5
        """

        from desflow import PostgresEgress, SimulationContext

        dsn = "postgresql://user:password@127.0.0.1:5432/odctl"

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        app.add_service("shipping", dist="constant", value=5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

        app.add_egress(PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"]))


        @app.task(service_id="packing", resource_id="packers", next="ship_order")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        @app.task(service_id="shipping")
        def ship_order(task_id):
            return {"event_type": "order_shipped", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/message-sinks/postgres_upsert_low_level.py"
        """A shop that updates the row of an order when it is shipped, low-level API.

        Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
        orders (order_id INT PRIMARY KEY, event_type TEXT);

        Run it with: python postgres_upsert_low_level.py
        See its records first: desflow run postgres_upsert_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            PostgresEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        dsn = "postgresql://user:password@127.0.0.1:5432/odctl"

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
                "shipping": DistributionConfig(dist="constant", value=5),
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
            env.process(ship_order(env, sampler, key, task_id))


        def ship_order(env, sampler, key, task_id):
            path = "Shop.service.shipping"

            def publish(value):
                env.publish_event(key, value, task="ship_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "shipping"}
            publish({**step, "status": "started"})
            env.stats.task_started("ship_order", task_id)
            yield env.timeout(sampler.sample(env.registry.get_config(path)))
            publish({"event_type": "order_shipped", "order_id": task_id + 1})
            env.stats.task_finished("ship_order", task_id)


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
                [PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"])]
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```
