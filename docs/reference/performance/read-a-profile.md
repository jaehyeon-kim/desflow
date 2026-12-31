# Read a Profile

`desflow profile` runs a model and shows which steps take the time, the slowest first. This page explains the output for a run with a Kafka sink, and what is different with several sinks and with a [split](../../generate-and-send-data/size-and-speed/runs-that-share-data.md). [desflow profile](../../cli/profile.md) lists the options.

---

## Profile a Run

The example is the shop of [Speed Figures](speed-figures.md), which packs each order and ships most of them. It writes its records to Kafka and to a JSON Lines file, so it needs `pip install "desflow[kafka,parquet]"`. Close other programs, because they change the figures. Then start Kafka:

```bash
uvx odctl up kafka-lite
```

=== "YAML"

    ```bash
    desflow profile performance_shop_sinks.yaml --until 192000 --sinks
    ```

=== "Builder"

    ```bash
    desflow profile performance_shop_sinks.py --until 192000 --sinks
    ```

=== "Low-level"

    ```bash
    desflow profile performance_shop_sinks_low_level.py --until 192000 --sinks
    ```

`--sinks` writes the records. Without it they are made and then dropped, so topics, tables and files stay as they are. The output of the YAML form:

```text
Measuring 1 of 3: the run
Measuring 2 of 3: the run with Python's profiler, which is slower
Measuring 3 of 3: the run with its sinks, and each sink on its own
Shop makes 1,123,861 records in 5.0 s, 222,728 a second.

 share  µs a record
 19.8%        0.889  start                     starting Python, loading the model and closing the run
 17.6%        0.790  sink jsonl                making its messages and sending them
  5.1%        0.228    _prepare_batch          Encodes a batch of records as the contents of its files
  3.4%        0.152    _write_file             Writes one file
  2.2%        0.099    _flat_groups            Does the work of `flat_groups`, and raises for a record that ...
 16.6%        0.745  event loop                SimPy and the clock, which run one event after the other
  4.9%        0.220    _resume                 Resumes the execution of the process with the value of ...
  4.4%        0.199    step                    Process the next event
  3.8%        0.170    schedule                Schedule an *event* with a given *priority* and a *delay*
 14.0%        0.629  records                   making the records
  6.3%        0.283    publish_known           `publish_event` for a value that is the same in many ...
  5.5%        0.245    publish_event           Buffers a high-volume discrete event (e.g., a task starting ...
  2.1%        0.094    _get_iso_timestamp      Converts simulation time to the ISO text of the logical time
 13.2%        0.593  tasks and arrivals        starting entities and taking them through their tasks
  7.7%        0.346    go                      Takes an entity through its tasks and makes their records
  2.7%        0.122    entities                Makes the entities of an arrival, one after each gap
  1.2%        0.056    run_flow                Starts the flow of an entity
  9.8%        0.440  resources                 requests, queues and releases of resources, stores and containers
  2.4%        0.110    DynamicRelease          The release of a unit of a `ResourceBase`, as SimPy's ...
  1.8%        0.080    _take_or_wait           Does in one call what `_enqueue` does with most requests of ...
  1.4%        0.062    DynamicResourceRequest  A request for one unit of a `DynamicResource`, and the event ...
  5.0%        0.224  sink kafka                making its messages and sending them
  4.0%        0.181    give                    Gives the sink batches to write
  2.3%        0.103  values                    random numbers, payloads, expressions and parameters
  1.4%        0.062    sample                  Draws a random sample using the current parameters in the ...
  1.7%        0.076  waiting                   the model or a sink waits, such as for the last records

The sink kafka also works in a process of its own, beside the run: 1.500 µs a record.
 33.5%        0.503    _plain_messages         What `_plain_message` returns for each record of a batch
 18.4%        0.277    add                     Takes records, and sends each batch they fill
 16.2%        0.243    Python itself

Slowest: sink jsonl, 18% of the run. Fewer or smaller records, or larger batches, make it faster.
The records went to the sinks of the model.
The functions come from Python's profiler. It makes code with many short calls look slower than it is.
```

- **Runs:** the command runs the model three times. The first run gives the time of the model and the last one the time with its sinks. The run with Python's profiler only says how the time of the model is divided.
- **Parts** are at the left edge, and their shares add up to 100 percent.
- **Functions** are below their part: up to three, each with at least 1 percent of the run.
- **`µs a record`** is the time for one record in microseconds, millionths of a second. A model without a sink does not have this column.
- **A process of its own:** a Kafka sink also works in [a second process](../../generate-and-send-data/kafka/write-to-kafka.md#configure-the-sink). It runs beside the model, so its time is not in the shares. It slows the run down only when it needs longer for a record than all parts of the run together.
- **`Slowest`** names the part to look at first, and what makes it faster. It leaves out `start` and `waiting`.

## Parts of a Run

| Part | What it is | What makes it faster |
|---|---|---|
| `start` | Starting Python, loading the model and closing the run | Nothing. Its share is smaller in a longer run |
| `sink` with its name | Making the messages of a sink and sending them | Fewer or smaller records, larger batches, or another [sink](../../generate-and-send-data/write-records-out/choose-a-sink.md) |
| `event loop` | SimPy and the clock | Fewer steps for each entity, such as waits and tasks |
| `records` | Making the records | Fewer records |
| `tasks and arrivals` | Starting entities and taking them through their tasks | Fewer tasks for each entity |
| `resources` | Requests, queues and releases of resources, stores and containers | Fewer resources for each entity |
| `values` | Random numbers, payloads, expressions and parameters | Fewer generated fields |
| `waiting` | The model or a sink waits, such as for the last records | A faster sink |

Other runs can have these parts too:

| Part | What it is | What makes it faster |
|---|---|---|
| `statistics` | Counting for the statistics | A lower [level](../../run-a-study/measure-one-run/built-in-statistics.md#choose-a-level) |
| `code of the model` | The functions in the Python files of the model. A low-level model does more of its work here | Changing the functions below it |
| `changes` | Gathering and applying the changes of a split | A longer window |
| `at the same time` | Work that the model and the sinks did at once. It is counted in two parts, so this line is below 0 | |
| `rest` | Everything else in desflow | |

## Several Sinks

Each sink has a line with its own functions, as `sink jsonl` and `sink kafka` have above. Two sinks of one kind have a number, such as `postgres 1` and `postgres 2`.

- **A sink that cannot keep up** makes the model wait when its queue is full. `Slowest` then names the sink and says how long the model waited.
- **A sink that loses records**, for example because its service is down, is named in an error, and the command shows no figures.

## Profile a Split

`--split 4` shows why four runs are not four times as fast as one. These lines then come first, here for 30 days of the [model with four warehouses](../../generate-and-send-data/size-and-speed/runs-that-share-data.md#give-each-run-its-own-packers):

```text
Shop takes 11.6 s as one run and 4.46 s as 4 runs with a window of 10 minutes: 2.6 times as fast.

  2.21 s  a perfect 4th of the work
+ 0.26 s  a run of the split alone needs more than that
+ 1.52 s  starting Python, loading the model and closing the runs
+ 0.16 s  4 programs at once, each slower
+ 0.23 s  passing the changes between the runs and applying them
+ 0.08 s  waiting for the slowest run after every window
= 4.46 s  the split
```

The seconds add up to the time of the split:

| Line | What it is | What makes it smaller |
|---|---|---|
| a perfect 4th of the work | The work of the model as one run, divided by 4 | A faster model |
| a run of the split alone needs more than that | Work that every run repeats, such as an arrival in `own`. The line says `less` when a run needs less than a 4th | Dividing more of the work |
| starting Python, loading the model and closing the runs | The time before the last run is ready and after the last one has ended | Nothing. It counts less over a longer period |
| 4 programs at once, each slower | The programs share the memory and the power of the processor | Fewer runs |
| passing the changes between the runs and applying them | The exchange at the end of each window | A longer window, or fewer shared changes |
| waiting for the slowest run after every window | The time from the end of a run's window to that of the slowest run | A longer window, or work that divides evenly |

The parts of the first run follow, as in the output above. `--window` tries another window, and `--store` sends the changes through Redis, as runs on [several computers](../../generate-and-send-data/size-and-speed/runs-that-share-data.md#use-several-computers) do.

## Accuracy

- **Two profiles of one model differ**, because the computer never does exactly the same. Compare parts that differ clearly, and profile a run of some seconds.
- **Code with many short calls looks slower than it is**, because Python's profiler adds time to every call.
- **On Python 3.11**, the functions that a sink runs in a thread of its own are missing below it, because the profiler of that version sees one thread only. The time of the sink is right.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/performance_shop_sinks.yaml"
        # Read a Profile: the shop of performance_shop.yaml, with a Kafka sink and a JSON Lines
        # file. OUT is the folder of the file, and KAFKA_BOOTSTRAP_SERVERS the address of Kafka.
        #
        # Needs: a broker, with odctl up kafka-lite, and the kafka extra.
        # Run it with: desflow profile performance_shop_sinks.yaml --until 96000 --sinks
        simulation:
          sim_id: Shop
          factor: 0  # no wall clock to wait for
          random_seed: 42

        resources:
          packers: {current_cap: 4, max_cap: 9}
          shippers: {current_cap: 3, max_cap: 9}

        services:
          packing: {dist: exponential, rate: 0.33}
          shipping: {dist: exponential, rate: 0.5}

        arrivals:
          orders:
            dist: exponential
            rate: 1
            attributes:
              amount: {gen: uniform, low: 5, high: 200}
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload:
              event_type: packed
              weight: {gen: uniform, low: 1, high: 5}
            next:
              when:
                - {condition: attr.amount > 20, task: ship}
              default: leave
          ship:
            service: shipping
            resource: shippers
            payload:
              event_type: shipped
              amount: {gen: attr, name: amount}
          leave:
            payload: {event_type: collected}

        egress:
          - type: Kafka
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: shop-orders
          - type: Jsonl
            config: {default_path: "${OUT:-records}/shop.jsonl"}

        stats: none

        run: {until: 1 h}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/performance_shop_sinks.py"
        """Read a Profile, builder API: the shop of `performance_shop_builder.py`, with a Kafka sink and a
        JSON Lines file. OUT is the folder of the file, and KAFKA_BOOTSTRAP_SERVERS the address of
        Kafka.

        Needs: a broker, with `odctl up kafka-lite`, and the kafka extra.
        Run it with `desflow profile performance_shop_sinks.py --until 96000 --sinks`.
        """

        import os

        from performance_shop_builder import app

        from desflow import JsonlStorageEgress, KafkaEgress

        KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        OUT = os.getenv("OUT", "records")

        app.add_egress(KafkaEgress(KAFKA, event_topic="shop-orders"))
        app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/shop.jsonl"))

        if __name__ == "__main__":
            app.run(until=3600)
        ```

        ```python title="docs/snippets/guides/performance_shop_builder.py"
        """Speed Figures, builder API: a shop that packs each order and ships those above 20.
        Each order makes up to six records.
        """

        from desflow import SimulationContext
        from desflow.values import Template, generator

        app = SimulationContext("Shop", factor=0, random_seed=42).with_stats("none")
        app.add_resource("packers", current_cap=4, max_cap=9)
        app.add_resource("shippers", current_cap=3, max_cap=9)
        app.add_service("packing", dist="exponential", rate=0.33)
        app.add_service("shipping", dist="exponential", rate=0.5)
        app.add_arrival(
            "orders",
            dist="exponential",
            rate=1,
            attributes={"amount": generator({"gen": "uniform", "low": 5, "high": 200})},
            spawn="pack",
        )

        PACKED = Template(
            {"event_type": "packed", "weight": {"gen": "uniform", "low": 1, "high": 5}},
            name="tasks.pack",
        )


        def after_packing(entity):
            return "ship" if entity.attributes["amount"] > 20 else "leave"


        @app.task(resource_id="packers", service_id="packing", next=after_packing)
        def pack(task_id):
            return PACKED


        @app.task(resource_id="shippers", service_id="shipping")
        def ship(task_id, entity):
            return {"event_type": "shipped", "amount": entity.attributes["amount"]}


        @app.task()
        def leave(task_id):
            return {"event_type": "collected"}


        if __name__ == "__main__":
            app.run(until=3600)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/performance_shop_sinks_low_level.py"
        """Read a Profile, low-level API: the shop of `performance_shop_low_level.py`, with a Kafka sink and a
        JSON Lines file. OUT is the folder of the file, and KAFKA_BOOTSTRAP_SERVERS the address of
        Kafka.

        Needs: a broker, with `odctl up kafka-lite`, and the kafka extra.
        Run it with `desflow profile performance_shop_sinks_low_level.py --until 96000 --sinks`.
        """

        import os

        from performance_shop_low_level import app

        from desflow import JsonlStorageEgress, KafkaEgress

        KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        OUT = os.getenv("OUT", "records")

        app.add_egress(KafkaEgress(KAFKA, event_topic="shop-orders"))
        app.add_egress(JsonlStorageEgress(default_path=f"{OUT}/shop.jsonl"))

        if __name__ == "__main__":
            app.run(until=3600)
        ```

        ```python title="docs/snippets/guides/performance_shop_low_level.py"
        """Speed Figures, low-level API: a shop that packs each order and ships those above 20.
        Each order makes up to six records.
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"orders": DistributionConfig(dist="exponential", rate=1)},
            service={
                "packing": DistributionConfig(dist="exponential", rate=0.33),
                "shipping": DistributionConfig(dist="exponential", rate=0.5),
            },
            resources={
                "packers": CapacityConfig(current_cap=4, max_cap=9),
                "shippers": CapacityConfig(current_cap=3, max_cap=9),
            },
        )
        PACK = {"path_id": "Shop.service.packing", "sim_id": "Shop", "service": "packing"}
        SHIP = {"path_id": "Shop.service.shipping", "sim_id": "Shop", "service": "shipping"}


        def shop(env, sampler):
            env.registry.register_sim_parameter(PARAMS)
            config, publish = env.registry.get_config, env.publish_event
            packers = DynamicResource(env, "Shop", "packers")
            shippers = DynamicResource(env, "Shop", "shippers")
            # The random sequences the blueprint draws from
            amounts = sampler.generator("arrivals.orders.attributes.amount")
            weights = sampler.generator("tasks.pack.payload.weight")
            ships, leaves = itertools.count(), itertools.count()

            # `made=True`: each payload is made for its record alone, so it is not copied
            def order(number, amount):
                key = f"orders-{number + 1}"
                publish(key, {**PACK, "status": "queued"}, "pack", number, made=True)
                with packers.request() as unit:
                    yield unit
                    publish(key, {**PACK, "status": "started"}, "pack", number, made=True)
                    yield env.timeout(sampler.sample(config("Shop.service.packing")))
                    weight = 1 + 4 * weights.random()
                    publish(
                        key,
                        {"event_type": "packed", "weight": weight},
                        "pack",
                        number,
                        made=True,
                    )
                if amount <= 20:
                    publish(key, {"event_type": "collected"}, "leave", next(leaves), made=True)
                    return
                ship = next(ships)
                publish(key, {**SHIP, "status": "queued"}, "ship", ship, made=True)
                with shippers.request() as unit:
                    yield unit
                    publish(key, {**SHIP, "status": "started"}, "ship", ship, made=True)
                    yield env.timeout(sampler.sample(config("Shop.service.shipping")))
                    publish(
                        key,
                        {"event_type": "shipped", "amount": amount},
                        "ship",
                        ship,
                        made=True,
                    )

            def orders():
                for number in itertools.count():
                    yield env.timeout(sampler.sample(config("Shop.arrival.orders")))
                    env.process(order(number, 5 + 195 * amounts.random()))

            return [env.process(orders())]


        app = SimulationContext("Shop", factor=0, random_seed=42).add_low_level(shop)
        app.with_stats("none")

        if __name__ == "__main__":
            app.run(until=3600)
        ```
