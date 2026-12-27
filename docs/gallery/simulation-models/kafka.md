# Kafka Digital Twin

A **digital twin** is a model that runs beside a real system and follows its changes. Here a simulated shop packs orders in real time, sends every record to Kafka and takes changes from Kafka while it runs. The tabs hold the same model in three forms, and [YAML or Python](../../user-guide/writing-a-model/index.md) compares them.

Look for order events on the topic `sim-events` and the packers' readings on `sim-telemetry`, every 2 simulation seconds. Then send a new number of packers to `sim-config` and watch the readings follow.

---

## Before You Start

The example needs Docker and the odctl profile `kafka-lite`, which the Quick Start starts. [Services on Your Machine](../../get-started/local-services.md) shows how to install odctl.

---

## Steps

### Run It

=== "YAML"

    The blueprint holds everything: the two connectors, the arrivals, the task and the telemetry. There is no Python.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get kafka --api yaml
        cd kafka/yaml

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        desflow run kafka.yaml

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        uv run --no-project --with "desflow[kafka]" --with nicegui ../kafka_dashboard.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka]" "odctl>=1.0,<2" nicegui

        # 2. Download the example
        desflow examples get kafka --api yaml
        cd kafka/yaml

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        desflow run kafka.yaml

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        python ../kafka_dashboard.py
        ```

    **What It Does**

    The run creates the topics it needs and keeps going until you stop it. It writes order events to `sim-events` and five readings to `sim-telemetry`: the packers' `capacity`, `in_use`, `queue_length` and `utilization`, and the task's `in_progress`. It applies every update sent to `sim-config`.

    To use another broker, set the environment variable `KAFKA_BOOTSTRAP_SERVERS`.

=== "Builder"

    The same model in Python, with the builder API.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get kafka --api builder
        cd kafka/builder

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[kafka]" kafka_example.py

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        uv run --no-project --with "desflow[kafka]" --with nicegui ../kafka_dashboard.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka]" "odctl>=1.0,<2" nicegui

        # 2. Download the example
        desflow examples get kafka --api builder
        cd kafka/builder

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        python kafka_example.py

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        python ../kafka_dashboard.py
        ```

    The run logs one line for each order when a packer starts on it, and publishes the same records as the YAML form. It keeps going until you stop it.

=== "Low-level"

    The same model on `DynamicRealtimeEnvironment`, the low-level API, with plain SimPy processes.

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install "desflow[kafka]" --with-executables-from "odctl>=1.0,<2"

        # 2. Download the example
        desflow examples get kafka --api low-level
        cd kafka/low-level

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        uv run --no-project --with "desflow[kafka]" kafka_example.py

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        uv run --no-project --with "desflow[kafka]" --with nicegui ../kafka_dashboard.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install "desflow[kafka]" "odctl>=1.0,<2" nicegui

        # 2. Download the example
        desflow examples get kafka --api low-level
        cd kafka/low-level

        # 3. Start its service
        odctl up kafka-lite

        # 4. Run it (Ctrl + C to stop)
        python kafka_example.py

        # 5. In a second terminal, in the same folder, watch and steer it at http://localhost:8080
        python ../kafka_dashboard.py
        ```

    The run logs one line for each order when a packer starts on it, and publishes the same records as the YAML form. It keeps going until you stop it.

### Change a Parameter Live

Step 5 of the Quick Start opens a dashboard at http://localhost:8080, which reads `sim-telemetry`. Its capacity control sends a new number of packers to `sim-config`. The run applies it at once, and the `capacity` reading shows the change.

Any producer can steer the run the same way. It sends a JSON message to `sim-config` with the path of a parameter and its new value, such as `{"path": "Shop.resources.packers.current_cap", "value": 3}`.

---

## Check the Result

The three forms publish the same records.

Stop the run and the dashboard with Ctrl + C, and leave the service up. This command reads the first three events back from the broker:

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sim-events --from-beginning --max-messages 3
```

It prints three JSON lines, then `Processed a total of 3 messages`. The first two are `orders-1` queued and started, both at `sim_ts` 0.3141556656469718, and the third is `orders-2` queued. Each `timestamp` is the wall-clock time of your run:

```text
{"sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"pack_order","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
```

Use `--topic sim-telemetry` to read the packers' readings, or open the Kafka UI at http://127.0.0.1:8086. A second run appends to the same topics, so start again with an empty broker when you want only one run in them. When you have checked the result, stop the service:

```bash
odctl down kafka-lite --volumes
```

In `kafka/yaml`, which `desflow examples get kafka --api yaml` creates, `desflow run kafka.yaml --sample 5 --stdout` needs no broker. It prints the first five events, and the telemetry published between them, as JSON lines, unpaced:

<!-- records: kafka-sample -->
```text
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":0.3141556656469718,"timestamp":"...","key":"orders-1","task":"pack_order","instance":0,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"started"}}
{"stream_type":"telemetry","sim_ts":2.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.capacity","value":1}
{"stream_type":"telemetry","sim_ts":2.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.in_use","value":1}
{"stream_type":"telemetry","sim_ts":2.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.queue_length","value":0}
{"stream_type":"telemetry","sim_ts":2.0,"timestamp":"...","path_id":"Shop.stats.resources.packers.utilization","value":100.0}
{"stream_type":"telemetry","sim_ts":2.0,"timestamp":"...","path_id":"Shop.stats.tasks.pack_order.in_progress","value":1}
{"stream_type":"event","sim_ts":2.4671694506095694,"timestamp":"...","key":"orders-2","task":"pack_order","instance":1,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":2.5122243094067938,"timestamp":"...","key":"orders-3","task":"pack_order","instance":2,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
{"stream_type":"event","sim_ts":3.124962891934927,"timestamp":"...","key":"orders-4","task":"pack_order","instance":3,"value":{"path_id":"Shop.service.packing","sim_id":"Shop","service":"packing","status":"queued"}}
```

With one packer, `orders-1` starts at once. At 2 simulation seconds the readings show 1 packer in use, an empty queue and 1 task in progress, and `orders-2` arrives after them.

---

## Full Files

??? example "Full files"

    === "YAML"

        The blueprint wires both Kafka connectors and declares the packers, the packing service, the order arrival and the task. The finished event of each task is the fixed `payload`. `stats: minimal` publishes the packers' four built-in readings and the task's `in_progress` every 2 simulation seconds. `with_stats("minimal", interval=2.0)` does the same in the builder version, and `env.setup_stats` in the low-level version.

        Files live in the [`examples/yaml/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples/yaml) of the repository, and the label on each block below is its path there.

        ```yaml title="examples/yaml/kafka.yaml"
        # Kafka digital twin in YAML.
        #
        # The YAML version of kafka_example.py, which --api builder downloads: a shop packing
        # orders. KafkaIngress reads parameter updates from sim-config, and KafkaEgress
        # publishes lifecycle events to sim-events and packer metrics to sim-telemetry.
        # KafkaEgress creates its two topics when the run starts.
        #
        # Needs a broker: odctl up kafka-lite. Runs until interrupted with Ctrl + C.
        # KAFKA_BOOTSTRAP_SERVERS overrides the broker address.
        # Run it from its folder with: desflow run kafka.yaml

        simulation: {sim_id: Shop, factor: 1.0, random_seed: 42}

        ingress:
          - type: Kafka
            config:
              topic: sim-config
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        egress:
          - type: Kafka
            config:
              event_topic: sim-events
              telemetry_topic: sim-telemetry
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        resources:
          packers: {current_cap: 1, max_cap: 10}

        services:
          packing: {dist: normal, mean: 3.0, std: 0.5}

        arrivals:
          orders: {dist: exponential, rate: 1.0, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              path_id: Shop.service.packing
              sim_id: Shop
              service: packing
              status: finished

        # The packers' readings every 2 seconds, which kafka_dashboard.py shows.
        stats: {level: minimal, interval: 2}
        ```

    === "Builder"

        This script connects the simulation to Kafka topics and uses Pydantic models to fix the fields and types of the events.

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/builder/kafka_example.py"
        """Kafka Digital Twin, builder API.

        Models a shop packing orders with `SimulationContext` and connects the simulation
        to Kafka for input and output. `KafkaIngress` reads parameter updates from `sim-config`,
        so the running simulation can be steered without restarting it. `KafkaEgress`
        publishes lifecycle events to `sim-events` and metrics to `sim-telemetry`, with
        Pydantic models that fix the fields and types of the events.

        Needs a broker: `odctl up kafka-lite`. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os
        import time

        from pydantic import BaseModel

        from desflow import (
            KafkaAdminConnector,
            KafkaEgress,
            KafkaIngress,
            SimulationContext,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(name)s: %(message)s"
        )
        logger = logging.getLogger("kafka_example")


        # ==========================================
        # 1. Event Payload Model
        # ==========================================
        class TaskEvent(BaseModel):
            """The fields and types of the finished event.

            Pydantic checks them when the model is built, before the event is sent to Kafka.
            """

            path_id: str
            sim_id: str
            service: str
            status: str


        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None

        # ==========================================
        # 2. Infrastructure Builder
        # ==========================================
        app = (
            SimulationContext(sim_id="Shop", factor=1.0, random_seed=42)
            .add_ingress(KafkaIngress(topic="sim-config", bootstrap_servers=BOOTSTRAP_SERVERS))
            .add_egress(
                KafkaEgress(
                    event_topic="sim-events",
                    telemetry_topic="sim-telemetry",
                    bootstrap_servers=BOOTSTRAP_SERVERS,
                )
            )
            .add_resource("packers", current_cap=1, max_cap=10)
            .add_service("packing", dist="normal", mean=3.0, std=0.5)
            .add_arrival("orders", dist="exponential", rate=1.0)
            # The packers' readings every 2 seconds, which kafka_dashboard.py shows
            .with_stats("minimal", interval=2.0)
        )


        # ==========================================
        # 3. Simulation Logic
        # ==========================================
        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int, context):
            """
            The @task decorator requests the resource and publishes the 'queued'
            and 'started' events. The function adds its own logic and returns the
            finished payload.
            """
            logger.info(f"Task {task_id} started at sim time: {context.env.now:.2f}s")

            # The payload of the finished event, from the Pydantic model
            return TaskEvent(
                path_id="Shop.service.packing",
                sim_id="Shop",
                service="packing",
                status="finished",
            ).model_dump(mode="json")


        @app.arrival_loop("orders")
        def arrival_generator(context):
            task_id = 0
            while True:
                entity = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, context, entity=entity))
                task_id += 1


        # ==========================================
        # 4. Execution
        # ==========================================
        def run():
            TOPICS_CONFIG = [
                {"name": "sim-config", "partitions": 1},
                {"name": "sim-telemetry", "partitions": 1},
                {"name": "sim-events", "partitions": 1},
            ]

            logger.info(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
            try:
                admin = KafkaAdminConnector(bootstrap_servers=BOOTSTRAP_SERVERS, max_tasks=100)
                admin.create_topics(topics_config=TOPICS_CONFIG)
                time.sleep(2)
            except Exception as e:
                logger.warning(f"Could not explicitly create topics: {e}")

            print("Simulation started.")
            print("  - Listen to 'sim-telemetry' for system vitals.")
            print("  - Listen to 'sim-events' for task lifecycles.")
            print("  - Send to 'sim-config' to update parameters.")

            app.run(until=EXAMPLE_UNTIL)  # Starts the clock and orchestrates all connectors


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        This script connects the simulation to Kafka topics and uses Pydantic models to fix the fields and types of the events.

        Scripts live in the [`examples/` folder](https://github.com/jaehyeon-kim/desflow/tree/main/examples) of the repository, and the label on the block below is this one's path there.

        ```python title="examples/low-level/kafka_example.py"
        """Kafka Digital Twin, low-level API.

        The low-level version of `builder/kafka_example.py`, a shop packing orders, with
        the environment, registry and connectors wired by hand. Like the builder version, it
        creates its topics first with `KafkaAdminConnector`.

        Needs a broker: `odctl up kafka-lite`. Runs until interrupted with Ctrl + C.
        Set EXAMPLE_UNTIL to a number of simulation seconds to end the run at that time instead.
        """

        import logging
        import os
        import time

        import numpy as np
        from pydantic import BaseModel

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            KafkaAdminConnector,
            KafkaEgress,
            KafkaIngress,
            Sampler,
            SimParameter,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(name)s: %(message)s"
        )
        logger = logging.getLogger("kafka_example")

        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        # The simulation time, in seconds, at which the run ends.
        # When EXAMPLE_UNTIL is not set, the run goes on until Ctrl + C.
        EXAMPLE_UNTIL = float(os.getenv("EXAMPLE_UNTIL") or 0) or None


        # ==========================================
        # 1. Event Payload Model
        # ==========================================
        class TaskEvent(BaseModel):
            """The fields and types of each lifecycle event.

            env.publish_event() takes this Pydantic model in place of a dict, and turns it
            into a dict. KafkaEgress serializes that dict, to JSON or to Avro.
            """

            path_id: str
            sim_id: str
            service: str
            status: str


        # ==========================================
        # 2. Initial System State
        # ==========================================
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1.0)},  # 1 a second
            service={"packing": DistributionConfig(dist="normal", mean=3.0, std=0.5)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=10)},
        )


        # ==========================================
        # 3. Simulation Logic
        # ==========================================
        def pack_order(env, sampler, packers, key, task_id):
            """Publishes a Pydantic model instead of a dict for each lifecycle event."""
            path_id = "Shop.service.packing"
            env.publish_event(
                key,
                TaskEvent(path_id=path_id, sim_id="Shop", service="packing", status="queued"),
                task="pack_order",
                instance=task_id,
            )
            env.stats.task_queued("pack_order", task_id)  # counted as in progress

            with packers.request() as req:
                yield req

                logger.info(f"Task {task_id} started at sim time: {env.now:.2f}s")
                env.publish_event(
                    key,
                    TaskEvent(
                        path_id=path_id, sim_id="Shop", service="packing", status="started"
                    ),
                    task="pack_order",
                    instance=task_id,
                )
                env.stats.task_started("pack_order", task_id)

                # Use the latest service config from the registry
                yield env.timeout(sampler.sample(env.registry.get_config(path_id)))

                env.publish_event(
                    key,
                    TaskEvent(
                        path_id=path_id, sim_id="Shop", service="packing", status="finished"
                    ),
                    task="pack_order",
                    instance=task_id,
                )
                env.stats.task_finished("pack_order", task_id)


        def arrival_generator(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            task_id = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, f"orders-{task_id + 1}", task_id))
                task_id += 1


        # ==========================================
        # 4. Execution
        # ==========================================
        def run():
            TOPICS_CONFIG = [
                {"name": "sim-config", "partitions": 1},
                {"name": "sim-telemetry", "partitions": 1},
                {"name": "sim-events", "partitions": 1},
            ]

            logger.info(f"Connecting to Kafka at {BOOTSTRAP_SERVERS}...")
            admin_connector = KafkaAdminConnector(
                bootstrap_servers=BOOTSTRAP_SERVERS, max_tasks=100
            )
            admin_connector.create_topics(topics_config=TOPICS_CONFIG)
            time.sleep(2)

            # A secured cluster needs more keyword arguments, such as security_protocol="SASL_SSL"
            ingress = KafkaIngress(topic="sim-config", bootstrap_servers=BOOTSTRAP_SERVERS)

            # KafkaEgress uses JsonSerializer by default. To write Avro instead:
            # from desflow.connectors.egress.kafka import ConfluentAvroSerializer
            # avro_serializer = ConfluentAvroSerializer(
            #     registry_url="http://127.0.0.1:8081", schema_str=AVRO_SCHEMA
            # )
            # Then pass: topic_serializers={"sim-events": avro_serializer}
            # Generate AVRO_SCHEMA from AvroBaseModel rather than a plain Pydantic model;
            # see Avro and Schema Registry. TaskEvent above has no .avro_schema().
            egress = KafkaEgress(
                telemetry_topic="sim-telemetry",
                event_topic="sim-events",
                bootstrap_servers=BOOTSTRAP_SERVERS,
            )

            env = DynamicRealtimeEnvironment(factor=1.0, strict=False)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_ingress([ingress])
            env.setup_egress([egress])
            # The packers' readings every 2 seconds, which kafka_dashboard.py shows
            env.setup_stats("Shop", "minimal", interval=2.0)

            packers = DynamicResource(env, "Shop", "packers")
            sampler = Sampler(rng=np.random.default_rng(42))

            env.process(arrival_generator(env, sampler, packers))

            print("Simulation started.")
            print("  - Listen to 'sim-telemetry' for system vitals.")
            print("  - Listen to 'sim-events' for task lifecycles.")
            print("  - Send to 'sim-config' to update parameters.")

            try:
                env.run(until=EXAMPLE_UNTIL)
            except KeyboardInterrupt:
                logger.info("Simulation interrupted by user.")
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "kafka_dashboard.py"

    ```python title="examples/kafka_dashboard.py"
    """Live control dashboard for a running Kafka simulation.

    Serves a NiceGUI page at http://localhost:8080 that reads `sim-telemetry` and publishes
    parameter updates to `sim-config`, so a simulation can be watched and steered without
    restarting it. Run it beside either kafka example.

    Needs a broker (`odctl up kafka-lite`) and nicegui, which is not a dependency of the
    library because nothing in the package imports it. Run it as
    `uv run --with nicegui examples/kafka_dashboard.py`, which needs no install.
    """

    import asyncio
    import logging
    from collections import deque
    from datetime import datetime

    try:
        from nicegui import app, ui
    except ModuleNotFoundError as exc:
        raise SystemExit(
            "This dashboard needs nicegui, which is not a dependency of desflow "
            "because the library itself never imports it. Install it with "
            "Either rerun as 'uv run --with nicegui examples/kafka_dashboard.py', which "
            "needs no install, or install it with 'pip install nicegui' first."
        ) from exc

    from desflow import KafkaAdminConnector

    # Logging is configured here rather than in a wrapper, because this script is run
    # directly. Without it the run prints no INFO log lines, such as its progress
    # messages.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


    # Initialize Admin Connector Globally (Safe to share across clients)
    admin = KafkaAdminConnector(bootstrap_servers="127.0.0.1:9092", max_tasks=200)

    app.on_startup(
        lambda: asyncio.create_task(
            admin.collect_data(["sim-telemetry", "sim-events"], "earliest")
        )
    )


    def run():
        # UI Layout
        @ui.page("/")
        async def index():
            # --- ISOLATED SESSION STATE ---
            # By moving state inside the page, every browser tab gets its own clean copy
            # preventing chart duplication and frozen UI updates.
            ui_state = {
                "selected_resource": None,
                "capacity": 0,
                "max_capacity": 10,
                "in_use": 0,
                "queue": 0,
                "util": 0.0,
                "avg": "0.00s",
                "min": "0.00s",
                "max": "0.00s",
                "throughput": "0.0 /min",
                "last_sync": "Waiting for simulation...",
            }
            chart_history = {"times": [], "queue": [], "avg": []}
            seen_tasks = deque(maxlen=500)

            # Main Layout
            ui.query("body").style("background-color: #f1f5f9")

            # Header
            with ui.header().classes("bg-slate-900 justify-center"):
                with ui.row().classes("w-full max-w-7xl items-center justify-between px-4"):
                    ui.label("desflow | Real-time Capacity Simulator").classes(
                        "text-white text-xl font-bold"
                    )
                    ui.label().bind_text_from(
                        ui_state, "last_sync", backward=lambda v: f"Sync: {v}"
                    ).classes("text-sm text-gray-400")

            # Main Grid - Centered 1280px
            with ui.column().classes("w-full max-w-7xl mx-auto p-6 gap-6"):
                # --- TOP ROW: INPUTS & VITALS ---
                with ui.row().classes("w-full justify-between items-stretch"):
                    # Control Card
                    with ui.card().classes(
                        "w-58 h-40 p-4 shadow-sm border-t-4 border-blue-500 items-center justify-center text-center"
                    ):
                        ui.label("CAPACITY CONTROL").classes(
                            "text-xs font-bold text-gray-400"
                        )
                        cap_input = ui.number(
                            value=1, format="%d", min=1, max=ui_state["max_capacity"]
                        ).classes("w-full text-center")

                        async def apply():
                            if ui_state["selected_resource"]:
                                # Shop.stats.resources.packers -> Shop.resources.packers
                                sim_id, _, _, resource = ui_state[
                                    "selected_resource"
                                ].split(".")
                                path = f"{sim_id}.resources.{resource}.current_cap"
                                await admin.send_config(
                                    "sim-config", path, int(cap_input.value)
                                )
                                ui.notify(f"Updated: {cap_input.value}")

                        ui.button("APPLY", on_click=apply).props("small").classes(
                            "w-full bg-blue-600 text-white text-xs"
                        )

                    # Vitals Cards
                    def v_card(title, key):
                        with ui.card().classes(
                            "w-58 h-40 p-4 items-center justify-center shadow-sm text-center"
                        ):
                            ui.label(title).classes(
                                "text-xs font-bold text-gray-400 uppercase mb-1"
                            )
                            ui.label().classes(
                                "text-5xl font-mono text-slate-800"
                            ).bind_text_from(ui_state, key)

                    v_card("Current Cap", "capacity")
                    v_card("In Use", "in_use")
                    v_card("Queue", "queue")

                    # Utilization
                    with ui.card().classes(
                        "w-58 h-40 p-4 items-center justify-center shadow-sm text-center"
                    ):
                        ui.label("UTIL (%)").classes(
                            "text-xs font-bold text-gray-400 uppercase mb-1"
                        )
                        (
                            ui.circular_progress(
                                value=0, max=100, show_value=True, size="70px"
                            )
                            .props("thickness=0.2")
                            .bind_value_from(ui_state, "util")
                        )

                # --- MIDDLE ROW: KPIs, CHART, FEED ---
                with ui.row().classes("w-full gap-4 items-stretch"):
                    # Stacked KPIs
                    with ui.column().classes("w-56 gap-4"):

                        def k_card(t, k, bg):
                            with ui.card().classes(
                                f"w-full h-[104px] p-4 {bg} shadow-sm justify-center"
                            ):
                                ui.label(t).classes(
                                    "text-xs font-bold text-gray-500 uppercase"
                                )
                                ui.label().classes("text-2xl font-black").bind_text_from(
                                    ui_state, k
                                )

                        k_card("Throughput", "throughput", "bg-blue-50")
                        k_card("Avg Cycle", "avg", "bg-teal-50")
                        k_card("Max Cycle", "max", "bg-white")

                    # Chart
                    with ui.card().classes("flex-grow p-4 shadow-sm h-[344px]"):
                        ui.label("REAL-TIME TRENDS").classes(
                            "text-xs font-bold text-gray-400"
                        )
                        trend_chart = ui.echart(
                            {
                                "tooltip": {"trigger": "axis"},
                                "legend": {"data": ["Queue", "Avg (s)"], "bottom": 0},
                                "grid": {"top": 30, "bottom": 60, "left": 40, "right": 40},
                                "xAxis": {"type": "category", "data": []},
                                "yAxis": [
                                    {"type": "value", "name": "Items"},
                                    {"type": "value", "name": "Sec", "position": "right"},
                                ],
                                "series": [
                                    {
                                        "name": "Queue",
                                        "type": "bar",
                                        "data": [],
                                        "itemStyle": {"color": "#f87171"},
                                    },
                                    {
                                        "name": "Avg (s)",
                                        "type": "line",
                                        "yAxisIndex": 1,
                                        "smooth": True,
                                        "data": [],
                                        "itemStyle": {"color": "#0d9488"},
                                    },
                                ],
                                "animation": False,
                            }
                        ).classes("w-full h-full")

                    # Ticker
                    with ui.card().classes("w-72 p-0 shadow-sm overflow-hidden h-[344px]"):
                        ui.label("LIVE FEED").classes(
                            "text-xs font-bold text-gray-500 p-2 bg-gray-100 w-full"
                        )
                        feed = ui.log(max_lines=30).classes(
                            "w-full h-full p-2 bg-slate-900 text-emerald-400 font-mono text-[10px]"
                        )

            def process_data():
                v = admin.get_vitals()
                # The minimal statistics: <sim_id>.stats.resources.<resource>.<reading>
                keys = [
                    k
                    for k in v.keys()
                    if ".stats.resources." in k and k.endswith(".capacity")
                ]
                if not keys:
                    return

                if ui_state["selected_resource"] is None:
                    ui_state["selected_resource"] = keys[0].removesuffix(".capacity")

                base_path = ui_state["selected_resource"]

                ui_state["capacity"] = int(v.get(f"{base_path}.capacity", 0))
                ui_state["in_use"] = int(v.get(f"{base_path}.in_use", 0))
                ui_state["queue"] = int(v.get(f"{base_path}.queue_length", 0))
                ui_state["util"] = round(float(v.get(f"{base_path}.utilization", 0.0)), 1)
                ui_state["last_sync"] = datetime.now().strftime("%H:%M:%S")

                state = admin.get_state()
                durations, finish_times = [], []
                sim_id = base_path.split(".")[0]

                if sim_id in state:
                    # Add .copy() here to prevent event loop dict mutation errors
                    for service_name, tasks in list(state[sim_id].items()):
                        for task_id, timestamps in list(tasks.items()):
                            if "queued" in timestamps and "finished" in timestamps:
                                q, f = (
                                    datetime.fromisoformat(timestamps["queued"]),
                                    datetime.fromisoformat(timestamps["finished"]),
                                )
                                duration = (f - q).total_seconds()
                                durations.append(duration)
                                finish_times.append(f)
                                if task_id not in seen_tasks:
                                    seen_tasks.append(task_id)
                                    feed.push(
                                        f"[{f.strftime('%H:%M:%S')}] {task_id}: {duration:.2f}s"
                                    )

                if durations:
                    ui_state["avg"] = f"{sum(durations) / len(durations):.2f}s"
                    ui_state["min"] = f"{min(durations):.2f}s"
                    ui_state["max"] = f"{max(durations):.2f}s"
                    if len(finish_times) > 1:
                        span = (max(finish_times) - min(finish_times)).total_seconds()
                        ui_state["throughput"] = (
                            f"{(len(finish_times) / span) * 60:.1f} /min"
                            if span > 0
                            else "0.0 /min"
                        )

                chart_history["times"].append(ui_state["last_sync"])
                chart_history["queue"].append(ui_state["queue"])
                chart_history["avg"].append(float(ui_state["avg"].replace("s", "")))

                for k in chart_history:
                    if len(chart_history[k]) > 30:
                        chart_history[k].pop(0)

                trend_chart.options["xAxis"]["data"] = chart_history["times"][:]
                trend_chart.options["series"][0]["data"] = chart_history["queue"][:]
                trend_chart.options["series"][1]["data"] = chart_history["avg"][:]
                trend_chart.update()

            # Timer is bound to the lifespan of this specific client's page
            ui.timer(2.0, process_data)

        ui.run(title="Real-time Capacity Simulator", port=8080, show=False, reload=False)


    if __name__ == "__main__":
        run()
    ```
