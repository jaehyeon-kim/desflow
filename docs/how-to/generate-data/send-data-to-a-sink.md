# Send Data to a Sink

This page makes orders and writes them to the console, to a Kafka topic, to a PostgreSQL table or to a file. The orders are the same each time. Only the last section of the file changes.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Egress](../../user-guide/live-runs-and-connectors/egress.md) lists all sinks.
- The console needs nothing. For the others, install the extra and start the service:

    | Sink | Install | Start |
    |---|---|---|
    | Kafka | `pip install "desflow[kafka]"` | `odctl up kafka-lite` |
    | PostgreSQL | `pip install "desflow[postgres]"` | `odctl up postgres` |
    | File | `pip install "desflow[parquet]"` | nothing |

---

## Steps

### Describe the Arrival

An order comes about once a second, at random. `spawn` names the task that writes its record.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/send_data_to_a_sink.yaml:arrivals" hl_lines="2"
    arrivals:
      orders: {dist: exponential, rate: 1, spawn: order}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_builder.py:arrival"
    app.add_arrival("orders", "exponential", rate=1, spawn="order")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_low_level.py:arrival"
    sampler = Sampler(seed=42)
    customer = sampler.generator("tasks.order.payload.customer_id")
    total = sampler.generator("tasks.order.payload.total")
    orders_gap = DistributionConfig(dist="exponential", rate=1)
    # The random sequence the blueprint's draw uses
    orders_gap.stream = "arrival.orders"
    ```

    The names in `sampler.generator` and `stream` are there only to draw the same numbers as the YAML file. In a script of your own, any names will do.

### Generate the Payload

`payload` lists the fields of a record, and `gen` says how to make each one. [`sequence`](../../generators/text-and-ids/sequence.md) counts from 1, [`integer`](../../generators/random-numbers/integer.md) draws one of 100 customers, and [`uniform`](../../generators/random-numbers/uniform.md) a total from 5 to 200.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/send_data_to_a_sink.yaml:tasks" hl_lines="4 5 6"
    tasks:
      order:
        payload:
          order_id: {gen: sequence, start: 1}
          customer_id: {gen: integer, bounds: [1, 100]}
          total: {gen: uniform, low: 5, high: 200, decimals: 2}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_builder.py:payload"
    order_payload = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "customer_id": {"gen": "integer", "bounds": [1, 100]},
            "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
        },
        name="tasks.order",
    )

    @app.task(name="order")
    def order(task_id):
        """Gives one order record."""
        return order_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_low_level.py:payload"
    def orders_source():
        number = 0
        while True:
            yield env.timeout(sampler.sample(orders_gap))
            number += 1
            payload = {
                "order_id": number,
                "customer_id": int(customer.integers(1, 100 + 1)),
                "total": round(float(total.uniform(5, 200)), 2),
            }
            env.publish_event(
                f"orders-{number}", payload, task="order", instance=number - 1
            )

    env.process(orders_source())
    ```

    A Low-level script draws each value itself and publishes the finished record.

### Choose the Sink

`egress` says where the records go. There is one YAML file for each sink, and they differ only here. A Python file holds all four.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/send_data_to_a_sink.yaml:egress"
    egress:
      - {type: Console}
    ```

    ```yaml title="docs/snippets/generate-data/send_data_to_kafka.yaml:egress"
    egress:
      - type: Kafka
        config:
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
          event_topic: orders
    ```

    ```yaml title="docs/snippets/generate-data/send_data_to_postgres.yaml:egress"
    egress:
      - type: Postgres
        config:
          connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
          tables:
            orders:
              columns: {order_id: INT, customer_id: INT, total: REAL}
              primary_key: order_id
    ```

    ```yaml title="docs/snippets/generate-data/send_data_to_a_file.yaml:egress"
    egress:
      - type: Jsonl
        config:
          default_path: ${DEST_PATH:-data}/orders.jsonl
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_builder.py:sinks"
    def console_sink() -> ConsoleEgress:
        """Prints each record."""
        return ConsoleEgress()


    def kafka_sink():
        """Writes the records to the topic `orders`."""
        from desflow import KafkaEgress

        return KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            event_topic="orders",
        )


    def postgres_sink():
        """Writes each record as a row of the table `orders`."""
        from desflow import PostgresEgress

        return PostgresEgress(
            DSN,
            tables={
                "orders": {
                    "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                    "primary_key": "order_id",
                }
            },
        )


    def file_sink():
        """Writes the records to a JSON Lines file."""
        from desflow import JsonlStorageEgress

        return JsonlStorageEgress(
            default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
        )
    ```

    `build(kafka_sink)` makes the model that writes to Kafka.

=== "Low-level"

    ```python title="docs/snippets/generate-data/send_data_to_a_sink_low_level.py:sinks"
    def console_sink() -> ConsoleEgress:
        """Prints each record."""
        return ConsoleEgress()


    def kafka_sink():
        """Writes the records to the topic `orders`."""
        from desflow import KafkaEgress

        return KafkaEgress(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            event_topic="orders",
        )


    def postgres_sink():
        """Writes each record as a row of the table `orders`."""
        from desflow import PostgresEgress

        return PostgresEgress(
            DSN,
            tables={
                "orders": {
                    "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                    "primary_key": "order_id",
                }
            },
        )


    def file_sink():
        """Writes the records to a JSON Lines file."""
        from desflow import JsonlStorageEgress

        return JsonlStorageEgress(
            default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
        )
    ```

    `run(kafka_sink)` writes to Kafka.

---

## Check the Result

Print the first 5 orders, then run the sink you want:

=== "YAML"

    ```bash
    desflow run send_data_to_a_sink.yaml --sample 5
    desflow run send_data_to_kafka.yaml
    desflow run send_data_to_postgres.yaml
    desflow run send_data_to_a_file.yaml
    ```

    Only the first command prints records.

=== "Builder"

    ```bash
    python send_data_to_a_sink_builder.py
    SINK=kafka python send_data_to_a_sink_builder.py
    SINK=postgres python send_data_to_a_sink_builder.py
    SINK=file python send_data_to_a_sink_builder.py
    ```

    `SINK` chooses the sink. Without it, the records are printed.

=== "Low-level"

    ```bash
    python send_data_to_a_sink_low_level.py
    SINK=kafka python send_data_to_a_sink_low_level.py
    SINK=postgres python send_data_to_a_sink_low_level.py
    SINK=file python send_data_to_a_sink_low_level.py
    ```

    `SINK` chooses the sink. Without it, the records are printed.

<!-- records: gd-send-data-to-a-sink -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1,"customer_id":95,"total":161.55}}
{"stream_type":"event","sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"order","instance":1,"value":{"order_id":2,"customer_id":67,"total":177.63}}
{"stream_type":"event","sim_ts":2.5122243094067938,"timestamp":"...","key":"orders-3","task":"order","instance":2,"value":{"order_id":3,"customer_id":26,"total":59.25}}
{"stream_type":"event","sim_ts":3.124962891934927,"timestamp":"...","key":"orders-4","task":"order","instance":3,"value":{"order_id":4,"customer_id":67,"total":141.25}}
{"stream_type":"event","sim_ts":4.773803932004462,"timestamp":"...","key":"orders-5","task":"order","instance":4,"value":{"order_id":5,"customer_id":84,"total":15.19}}
```

The other sinks get the same records. Look at them, with the service still running:

```bash
# Kafka: the first three records of the topic orders
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 3

# PostgreSQL: the number of rows of the table orders
docker exec postgres psql -U user -d odctl -c "SELECT count(*) FROM orders;"

# File: the number of records in the files of the folder data
cat data/orders_*.jsonl | wc -l
```

There are 7 orders in 10 simulated seconds, so the table has 7 rows and the files 7 lines. If you run it again, the topic and the folder get 7 more. The table does not, because an order number that is already there is skipped.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/send_data_to_a_sink.yaml"
        # Send data to a sink: one arrival, one generated payload, written to the console.
        #
        # An order arrives about once a second. Its record holds an order number, a customer
        # and a total. The Console egress prints each record. The files send_data_to_kafka.yaml,
        # send_data_to_postgres.yaml and send_data_to_a_file.yaml are this file with another
        # egress.
        #
        # Needs: nothing.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_a_sink.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_kafka.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a Kafka topic.
        #
        # Only the egress differs from that file.
        #
        # Needs: a broker, with odctl up kafka-lite, and the kafka extra.
        # KAFKA_BOOTSTRAP_SERVERS sets the broker address.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_kafka.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: orders

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_postgres.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a PostgreSQL
        # table.
        #
        # Only the egress differs from that file.
        #
        # Needs: a database, with odctl up postgres, and the postgres extra.
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_postgres.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Postgres
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                orders:
                  columns: {order_id: INT, customer_id: INT, total: REAL}
                  primary_key: order_id

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

        ```yaml title="docs/snippets/generate-data/send_data_to_a_file.yaml"
        # Send data to a sink: the orders of send_data_to_a_sink.yaml, written to a JSON
        # Lines file.
        #
        # Only the egress differs from that file.
        #
        # Needs: the parquet extra, which holds the file writers. DEST_PATH sets the folder
        # (data by default).
        # Run it with: desflow run docs/snippets/generate-data/send_data_to_a_file.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Jsonl
            config:
              default_path: ${DEST_PATH:-data}/orders.jsonl

        arrivals:
          orders: {dist: exponential, rate: 1, spawn: order}

        tasks:
          order:
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: integer, bounds: [1, 100]}
              total: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 10}
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/send_data_to_a_sink_builder.py"
        """Send data to a sink: one arrival, one generated payload, builder API.

        The builder version of `send_data_to_a_sink.yaml`: an order about every second,
        written to the console, and to Kafka, PostgreSQL or a JSON Lines file when `sink` is
        another function of the file.

        Needs: nothing for the console. The Kafka sink needs the kafka extra and a broker (odctl
        up kafka-lite), the PostgreSQL sink the postgres extra and a database (odctl up postgres),
        and the file sink the parquet extra.
        Run it with: python docs/snippets/generate-data/send_data_to_a_sink_builder.py
        SINK sets the sink: console (the default), kafka, postgres or file.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            SimulationContext,
        )
        from desflow.values import Template

        UNTIL = 10
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"


        def console_sink() -> ConsoleEgress:
            """Prints each record."""
            return ConsoleEgress()


        def kafka_sink():
            """Writes the records to the topic `orders`."""
            from desflow import KafkaEgress

            return KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="orders",
            )


        def postgres_sink():
            """Writes each record as a row of the table `orders`."""
            from desflow import PostgresEgress

            return PostgresEgress(
                DSN,
                tables={
                    "orders": {
                        "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                        "primary_key": "order_id",
                    }
                },
            )


        def file_sink():
            """Writes the records to a JSON Lines file."""
            from desflow import JsonlStorageEgress

            return JsonlStorageEgress(
                default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
            )


        SINKS = {
            "console": console_sink,
            "kafka": kafka_sink,
            "postgres": postgres_sink,
            "file": file_sink,
        }


        def build(sink=console_sink) -> SimulationContext:
            """Builds the model, with the egress that `sink` makes."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(sink())
            app.add_arrival("orders", "exponential", rate=1, spawn="order")
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "customer_id": {"gen": "integer", "bounds": [1, 100]},
                    "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
                },
                name="tasks.order",
            )

            @app.task(name="order")
            def order(task_id):
                """Gives one order record."""
                return order_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build(SINKS[os.environ.get("SINK", "console")]).run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/send_data_to_a_sink_low_level.py"
        """Send data to a sink: one arrival, one generated payload, low-level API.

        The low-level version of `send_data_to_a_sink.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. The four sinks are functions, and `run`
        takes one of them.

        Needs: nothing for the console. The Kafka sink needs the kafka extra and a broker (odctl
        up kafka-lite), the PostgreSQL sink the postgres extra and a database (odctl up postgres),
        and the file sink the parquet extra.
        Run it with: python docs/snippets/generate-data/send_data_to_a_sink_low_level.py
        SINK sets the sink: console (the default), kafka, postgres or file.
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 10
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"


        def console_sink() -> ConsoleEgress:
            """Prints each record."""
            return ConsoleEgress()


        def kafka_sink():
            """Writes the records to the topic `orders`."""
            from desflow import KafkaEgress

            return KafkaEgress(
                bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                event_topic="orders",
            )


        def postgres_sink():
            """Writes each record as a row of the table `orders`."""
            from desflow import PostgresEgress

            return PostgresEgress(
                DSN,
                tables={
                    "orders": {
                        "columns": {"order_id": "INT", "customer_id": "INT", "total": "REAL"},
                        "primary_key": "order_id",
                    }
                },
            )


        def file_sink():
            """Writes the records to a JSON Lines file."""
            from desflow import JsonlStorageEgress

            return JsonlStorageEgress(
                default_path=f"{os.environ.get('DEST_PATH', 'data')}/orders.jsonl"
            )


        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            customer = sampler.generator("tasks.order.payload.customer_id")
            total = sampler.generator("tasks.order.payload.total")
            orders_gap = DistributionConfig(dist="exponential", rate=1)
            # The random sequence the blueprint's draw uses
            orders_gap.stream = "arrival.orders"

            def orders_source():
                number = 0
                while True:
                    yield env.timeout(sampler.sample(orders_gap))
                    number += 1
                    payload = {
                        "order_id": number,
                        "customer_id": int(customer.integers(1, 100 + 1)),
                        "total": round(float(total.uniform(5, 200)), 2),
                    }
                    env.publish_event(
                        f"orders-{number}", payload, task="order", instance=number - 1
                    )

            env.process(orders_source())


        SINKS = {
            "console": console_sink,
            "kafka": kafka_sink,
            "postgres": postgres_sink,
            "file": file_sink,
        }


        def run(sink=console_sink) -> None:
            """Runs the model unpaced into the egress that `sink` makes."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([sink()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run(SINKS[os.environ.get("SINK", "console")])
        ```
