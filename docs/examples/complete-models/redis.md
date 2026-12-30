# Redis

A shop receives orders, and the run writes each one to a Redis Stream, a log that other programs read in order. While it runs, you change the arrival rate by publishing a message. The tabs hold the same model in three forms, and [YAML or Python](../../get-started/yaml-or-python.md) compares them.

Look for one entry in the `order_events` stream for each order. After you publish a new arrival rate to `simulation_params`, the stream grows faster.

---

## What It Needs

The example needs Docker and the odctl profile `valkey`, which the Quick Start starts. Valkey is a database that speaks the Redis protocol. [External Services and Simulation Server](../../get-started/local-services.md) shows how to install odctl.

In `redis/yaml`, which `desflow examples get redis --api yaml` creates, `desflow run redis.yaml --sample 3 --stdout` needs no Valkey. It prints the first three records as JSON lines:

<!-- records: redis-sample -->
```text
{"stream_type":"event","sim_ts":0.1570778328234859,"timestamp":"...","key":"orders-1","task":"record_order","instance":0,"value":{"channel":"web","status":"placed","order_id":0}}
{"stream_type":"event","sim_ts":1.2335847253047847,"timestamp":"...","key":"orders-2","task":"record_order","instance":1,"value":{"channel":"web","status":"placed","order_id":1}}
{"stream_type":"event","sim_ts":1.2561121547033969,"timestamp":"...","key":"orders-3","task":"record_order","instance":2,"value":{"channel":"web","status":"placed","order_id":2}}
```

The records do not show the `__stream__` key, because only a Redis sink uses it. The command logs a warning that says so.

---

## Run It

=== "YAML"

    The blueprint holds everything, with no Python. The key `__stream__` in the payload names the stream, `order_events`. `RedisIngress` listens to the channel `simulation_params`.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[redis]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api yaml
        cd redis/yaml

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        desflow run redis.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[redis]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api yaml
        cd redis/yaml

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        desflow run redis.yaml
        ```

    **What It Does**

    The run writes each order to `order_events` until you stop it. Records without a `__stream__` key, such as the telemetry, go to the stream `events`.

=== "Builder"

    The same model in Python, with the builder API.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[redis]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api builder
        cd redis/builder

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[redis]" redis_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[redis]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api builder
        cd redis/builder

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        python redis_example.py
        ```

    **Writing to a Stream**

    `RedisEgress` writes each record to the stream named in its constructor, here `events`. A `__stream__` key in a record names another stream.

    ```python title="examples/builder/redis_example.py:app"
    app = (
        SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
        .add_ingress(RedisIngress(REDIS_URL, channel_name="simulation_params"))
        .add_egress(RedisEgress(REDIS_URL, stream_name="events"))
        .add_arrival("orders", dist="exponential", rate=2.0)
    )
    ```

    `record_order` has no service and no resource, so each order is published as soon as it arrives:

    ```python title="examples/builder/redis_example.py:records"
    @app.task()
    def record_order(task_id: int, context):
        """A task with no service or resource: its payload is published at once."""
        return {
            "__stream__": "order_events",
            "order_id": task_id,
            "channel": "web",
            "status": "placed",
        }


    @app.arrival_loop("orders")
    def order_generator(context):
        task_id = 0
        while True:
            entity = yield context.wait_for_arrival("orders")
            context.spawn(record_order(task_id, context, entity=entity))
            task_id += 1
    ```

    Each entry of the stream has one field, `payload`, with the record as JSON. The `__stream__` key is removed before the write.

    **Taking Updates**

    `RedisIngress` listens to the channel `simulation_params`, and each message sets one parameter. [Change a Parameter Live](#change-a-parameter-live) shows the command.

=== "Low-level"

    The same model on `DynamicRealtimeEnvironment`, the low-level API, with plain SimPy processes.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[redis]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api low-level
        cd redis/low-level

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[redis]" redis_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[redis]" "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get redis --api low-level
        cd redis/low-level

        # 3. Start its service
        odctl up valkey

        # 4. Run it (Ctrl + C to stop)
        python redis_example.py
        ```

---

## Change a Parameter Live

While the run goes, publish a new arrival rate to `simulation_params` from a second terminal. The command is the same for every form:

```bash
# Connect to the Valkey container and publish the parameter update
docker exec -it valkey valkey-cli --user user --pass password PUBLISH simulation_params '{"path": "Shop.arrival.orders.rate", "value": 10.0}'
```

Orders now arrive at 10 a second, five times the starting rate of 2. `RedisIngress` logs nothing when it applies a message, so watch the stream grow with the `XLEN` command below.

---

## What It Writes

The three forms write the same records. Stop the run with Ctrl + C, leave the service up, and read the stream back:

```bash
docker exec valkey valkey-cli --no-auth-warning --user user --pass password XLEN order_events
docker exec valkey valkey-cli --no-auth-warning --user user --pass password XRANGE order_events - + COUNT 2
```

`XLEN` prints the number of orders, about two for each second of the run at the starting rate. `XRANGE` prints the first two entries. Each has an id such as `1793407450263-0`, the field name `payload` and one line of JSON, which holds the first two records of [What It Needs](#what-it-needs). A second run appends to the same stream.

When you have checked the result, stop the service:

```bash
odctl down valkey --volumes
```

---

## Full Files

??? example "Full files"

    === "YAML"

        `record_order` has no service or resource, so it publishes its fixed `payload` as soon as an arrival spawns it, with the task id added as `order_id`. A mapping payload is a constant, so every order record here has the same `channel` field, `web`.

        Files live in the [`examples/yaml/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples/yaml) of the repository, and the label on each block below is its path there.

        ```yaml title="examples/yaml/redis.yaml"
        # Redis Streams output with live parameter updates, in YAML.
        #
        # The YAML version of redis_example.py, which --api builder downloads: a simulation that
        # records each order as it is placed. Each order spawns record_order, a task with no
        # service or resource, which publishes its payload at once. RedisEgress writes it to the
        # order_events stream that the __stream__ key names, while RedisIngress subscribes to
        # the simulation_params channel.
        #
        # Needs Valkey: odctl up valkey. Runs until interrupted with Ctrl + C.
        # Run it from its folder with: desflow run redis.yaml

        simulation: {sim_id: Shop, factor: 1.0, random_seed: 42}

        ingress:
          - type: Redis
            config:
              # The odctl valkey profile disables the unauthenticated default user, so the
              # URL carries credentials.
              url: redis://user:password@127.0.0.1:6379/0
              channel_name: simulation_params

        egress:
          - type: Redis
            config: {url: redis://user:password@127.0.0.1:6379/0, stream_name: events}

        arrivals:
          orders: {dist: exponential, rate: 2.0, spawn: record_order}

        tasks:
          record_order:
            # id_field adds the task id as order_id.
            payload: {__stream__: order_events, channel: web, status: placed}
            id_field: order_id
        ```

    === "Builder"

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/builder/redis_example.py"
        """Redis Streams output with live parameter updates, builder API.

        The simulation records each order as it is placed. `RedisEgress` writes the
        records to the `order_events` Redis Stream, named by each record's `__stream__` key,
        while `RedisIngress` subscribes to the `simulation_params` channel, so publishing a
        message to that channel changes the arrival rate of a running simulation.

        Needs Valkey: `odctl up valkey`. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os

        from desflow import RedisEgress, RedisIngress, SimulationContext

        logger = logging.getLogger(__name__)

        # The odctl `valkey` profile disables the unauthenticated default user, so the
        # URL carries credentials. A plain Redis without auth takes redis://127.0.0.1:6379/0.
        REDIS_URL = "redis://user:password@127.0.0.1:6379/0"

        app = (
            SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
            .add_ingress(RedisIngress(REDIS_URL, channel_name="simulation_params"))
            .add_egress(RedisEgress(REDIS_URL, stream_name="events"))
            .add_arrival("orders", dist="exponential", rate=2.0)
        )


        @app.task()
        def record_order(task_id: int, context):
            """A task with no service or resource: its payload is published at once."""
            return {
                "__stream__": "order_events",
                "order_id": task_id,
                "channel": "web",
                "status": "placed",
            }


        @app.arrival_loop("orders")
        def order_generator(context):
            task_id = 0
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(record_order(task_id, context, entity=entity))
                task_id += 1


        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None


        def run():
            logger.info("Starting Builder Redis Demo. Press Ctrl+C to stop...")
            logger.info(
                "Test Ingress by running: docker exec -it valkey valkey-cli --user user "
                "--pass password PUBLISH simulation_params "
                '\'{"path": "Shop.arrival.orders.rate", "value": 10.0}\''
            )
            try:
                app.run(until=EXAMPLE_UNTIL)
            except KeyboardInterrupt:
                logger.info("Simulation interrupted by user.")


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO)
            run()
        ```

    === "Low-level"

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/low-level/redis_example.py"
        """Redis Streams output with live parameter updates, low-level API.

        The low-level version of `builder/redis_example.py`. The simulation records each
        order as it is placed. `RedisEgress` writes the records to the `order_events` stream,
        named by each record's `__stream__` key, and `RedisIngress` subscribes to the
        `simulation_params` channel.

        Needs Valkey: `odctl up valkey`. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os

        import numpy as np

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            RedisEgress,
            RedisIngress,
            Sampler,
            SimParameter,
        )

        logger = logging.getLogger("redis_example")

        # The odctl `valkey` profile disables the unauthenticated default user, so the
        # URL carries credentials. A plain Redis without auth takes redis://127.0.0.1:6379/0.
        REDIS_URL = "redis://user:password@127.0.0.1:6379/0"

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=2.0)},
        )


        def order_generator(env, sampler):
            """Publishes one record per order, as the builder's task with no service does."""
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                order_event = {
                    "__stream__": "order_events",
                    "order_id": task_id,
                    "channel": "web",
                    "status": "placed",
                }
                # The order key, and the task name and instance id the builder adds
                env.publish_event(
                    f"orders-{task_id + 1}", order_event, task="record_order", instance=task_id
                )
                task_id += 1


        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None


        def run():
            env = DynamicRealtimeEnvironment(factor=1.0, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([RedisEgress(REDIS_URL, stream_name="events")])
            env.setup_ingress([RedisIngress(REDIS_URL, channel_name="simulation_params")])

            sampler = Sampler(rng=np.random.default_rng(42))
            env.process(order_generator(env, sampler))

            logger.info("Starting Low-level Redis Demo. Press Ctrl+C to stop...")
            logger.info(
                "Test Ingress by running: docker exec -it valkey valkey-cli --user user "
                "--pass password PUBLISH simulation_params "
                '\'{"path": "Shop.arrival.orders.rate", "value": 10.0}\''
            )

            try:
                env.run(until=EXAMPLE_UNTIL)
            except KeyboardInterrupt:
                logger.info("Simulation interrupted by user.")
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO)
            run()
        ```
