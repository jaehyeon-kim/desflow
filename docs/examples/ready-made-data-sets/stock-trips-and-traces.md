# Stock, Trips and Traces

Streams from operations: stock levels and the queries that read them, taxi rides, and the traces of a web service.

---

## Before You Start

[Install desflow](../../get-started/installation.md). Each entry shows the lines of its model that matter most, and the command that runs it. Copy the whole file from [Full Files](#full-files) and save it under the name in its title. `--stdout` prints the records, so the YAML form needs no service.

Each block of records shows only the ones that make the point, with their `timestamp` shortened to `...`.

---

## Entries

### Stock Levels and Queries

Five products change their stock level by a few units every 5 seconds, each from its own last level. Queries ask for the level of one product and get the level its latest update gave.

Every record about product `sku-5` in the first 10 seconds:

<!-- records: gallery-stock_queries_read_the_latest_level -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"sku-5","task":"update_stock","instance":4,"value":{"sku":"sku-5","level":93}}
{"stream_type":"event","sim_ts":3.662299042546089,"timestamp":"...","key":"queries-1","task":"read_stock","instance":0,"value":{"sku":"sku-5","level":93}}
{"stream_type":"event","sim_ts":5.0,"timestamp":"...","key":"sku-5","task":"update_stock","instance":9,"value":{"sku":"sku-5","level":97}}
{"stream_type":"event","sim_ts":9.525815599025055,"timestamp":"...","key":"queries-5","task":"read_stock","instance":4,"value":{"sku":"sku-5","level":97}}
```

The first query gets 93, the level at that time. After the update to 97, the next query gets 97.

=== "YAML"

    ```yaml title="examples/gallery/stock_queries_read_the_latest_level.yaml:key"
    read_stock:
      vars:
        row: {gen: lookup, task: update_stock, latest_by: sku}
      payload:
        sku: {gen: var, name: row, path: sku}
        level: {gen: var, name: row, path: level}
    ```

    ```bash
    desflow run stock_queries_read_the_latest_level.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/stock_queries_read_the_latest_level_builder.py:key"
    read_payload = Template(
        {
            "sku": {"gen": "var", "name": "row", "path": "sku"},
            "level": {"gen": "var", "name": "row", "path": "level"},
        },
        name="tasks.read_stock",
        vars={"row": {"gen": "lookup", "task": "update_stock", "latest_by": "sku"}},
    )
    ```

    ```bash
    python stock_queries_read_the_latest_level_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/stock_queries_read_the_latest_level_low_level.py:key"
    def queries():
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            # The products first appear in the order 1 to 5, and each has a latest level
            sku = f"sku-{int(pick.integers(len(levels))) + 1}"
            env.publish_event(
                f"queries-{number}",
                {"sku": sku, "level": levels[sku]},
                task="read_stock",
                instance=number - 1,
            )
    ```

    ```bash
    python stock_queries_read_the_latest_level_low_level.py
    ```

### Taxi Rides

A ride starts about every 10 seconds. It covers 0.5 to 20 km in 3 to 40 minutes, and its fare is 3 plus 2.2 for each km and 0.4 for each minute. The pickup is in a box about 10 km across.

The first three rides:

<!-- records: gallery-taxi_rides -->
```text
{"stream_type":"event","sim_ts":11.604677390791194,"timestamp":"...","key":"rides-1","task":"ride","instance":0,"value":{"ride_id":1,"pickup_time":"2026-01-01T00:00:11.604+00:00","dropoff_time":"2026-01-01T00:03:47.604+00:00","passengers":1,"pickup_latitude":40.75306,"pickup_longitude":-74.01146,"distance_km":8.02,"fare":22.08,"payment":"card"}}
{"stream_type":"event","sim_ts":22.693542131865627,"timestamp":"...","key":"rides-2","task":"ride","instance":1,"value":{"ride_id":2,"pickup_time":"2026-01-01T00:00:22.693+00:00","dropoff_time":"2026-01-01T00:37:10.693+00:00","passengers":1,"pickup_latitude":40.74255,"pickup_longitude":-73.97564,"distance_km":8.66,"fare":36.77,"payment":"card"}}
{"stream_type":"event","sim_ts":23.65052438981398,"timestamp":"...","key":"rides-3","task":"ride","instance":2,"value":{"ride_id":3,"pickup_time":"2026-01-01T00:00:23.650+00:00","dropoff_time":"2026-01-01T00:26:29.650+00:00","passengers":2,"pickup_latitude":40.77585,"pickup_longitude":-73.94231,"distance_km":4.55,"fare":23.45,"payment":"card"}}
```

Each ride is one record, written at the pickup. The drop-off time follows from the ride's duration.

=== "YAML"

    ```yaml title="examples/gallery/taxi_rides.yaml:key"
    ride:
      vars:
        distance: {gen: uniform, low: 0.5, high: 20, decimals: 2}
        minutes: {gen: uniform, low: 3, high: 40, decimals: 1}
      payload:
        ride_id: {gen: sequence, start: 1}
        pickup_time: {gen: now}
        dropoff_time:
          gen: add
          args:
            - {gen: now}
            - {gen: expr, expr: "minutes * 60"}
        passengers:
          gen: weighted
          options: {1: 70, 2: 15, 3: 5, 4: 5, 5: 5}
        pickup_latitude: {gen: uniform, low: 40.7, high: 40.8, decimals: 5}
        pickup_longitude: {gen: uniform, low: -74.02, high: -73.93, decimals: 5}
        distance_km: {gen: var, name: distance}
        fare: {gen: expr, expr: "3 + 2.2 * distance + 0.4 * minutes", decimals: 2}
        payment:
          gen: weighted
          options: {card: 65, cash: 33, dispute: 2}
    ```

    ```bash
    desflow run taxi_rides.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/taxi_rides_builder.py:key"
    ride_payload = Template(
        {
            "ride_id": {"gen": "sequence", "start": 1},
            "pickup_time": {"gen": "now"},
            "dropoff_time": {
                "gen": "add",
                "args": [{"gen": "now"}, {"gen": "expr", "expr": "minutes * 60"}],
            },
            "passengers": {
                "gen": "weighted",
                "options": {1: 70, 2: 15, 3: 5, 4: 5, 5: 5},
            },
            "pickup_latitude": {
                "gen": "uniform",
                "low": 40.7,
                "high": 40.8,
                "decimals": 5,
            },
            "pickup_longitude": {
                "gen": "uniform",
                "low": -74.02,
                "high": -73.93,
                "decimals": 5,
            },
            "distance_km": {"gen": "var", "name": "distance"},
            "fare": {
                "gen": "expr",
                "expr": "3 + 2.2 * distance + 0.4 * minutes",
                "decimals": 2,
            },
            "payment": {
                "gen": "weighted",
                "options": {"card": 65, "cash": 33, "dispute": 2},
            },
        },
        name="tasks.ride",
        vars={
            "distance": {"gen": "uniform", "low": 0.5, "high": 20, "decimals": 2},
            "minutes": {"gen": "uniform", "low": 3, "high": 40, "decimals": 1},
        },
    )
    ```

    ```bash
    python taxi_rides_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/taxi_rides_low_level.py:key"
    def source():
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            km = uniform(distance, 0.5, 20, 2)
            length = uniform(minutes, 3, 40, 1)
            pickup = START + timedelta(seconds=env.now)
            dropoff = datetime.fromisoformat(
                pickup.isoformat(timespec="milliseconds")
            ) + timedelta(seconds=length * 60)
            ride = {
                "ride_id": number,
                "pickup_time": pickup.isoformat(timespec="milliseconds"),
                "dropoff_time": dropoff.isoformat(timespec="milliseconds"),
                "passengers": weighted(passengers, PASSENGERS),
                "pickup_latitude": uniform(latitude, 40.7, 40.8, 5),
                "pickup_longitude": uniform(longitude, -74.02, -73.93, 5),
                "distance_km": km,
                "fare": round(3 + 2.2 * km + 0.4 * length, 2),
                "payment": weighted(payment, PAYMENT),
            }
            env.publish_event(f"rides-{number}", ride, task="ride", instance=number - 1)
    ```

    ```bash
    python taxi_rides_low_level.py
    ```

### Traces of Nested Spans

Each request to a service becomes one trace. The gateway's span covers an authentication check and a database call, so both start and end within it. Each span has the id of its trace, its own id, its parent's id, its start in seconds and its duration in milliseconds.

The three spans of the first request:

<!-- records: gallery-requests_become_traces_of_nested_spans -->
```text
{"stream_type":"event","sim_ts":0.9263554340231125,"timestamp":"...","key":"requests-1","task":"auth","instance":0,"value":{"trace_id":"fbf20686-5abf-4ade-9510-ae446054562c","span_id":"5f760756-dd54-4de5-aabd-4788a813c817","parent_span_id":"218acc9a-37ea-463c-b078-b0bdd04140aa","name":"check token","start":0.9203554340231125,"duration_ms":6}}
{"stream_type":"event","sim_ts":1.0103554340231125,"timestamp":"...","key":"requests-1","task":"orders_db","instance":0,"value":{"trace_id":"fbf20686-5abf-4ade-9510-ae446054562c","span_id":"3eb6d72c-3be1-4f2f-b392-061e4d0579ab","parent_span_id":"218acc9a-37ea-463c-b078-b0bdd04140aa","name":"SELECT orders","start":0.9263554340231125,"duration_ms":84}}
{"stream_type":"event","sim_ts":1.0603554340231125,"timestamp":"...","key":"requests-1","task":"gateway","instance":0,"value":{"trace_id":"fbf20686-5abf-4ade-9510-ae446054562c","span_id":"218acc9a-37ea-463c-b078-b0bdd04140aa","parent_span_id":null,"name":"GET /orders","start":0.9203554340231125,"duration_ms":140.0}}
```

All three share one `trace_id`. The two inner spans name the gateway's `span_id` as their parent, and the gateway's own parent is `null`.

=== "YAML"

    ```yaml title="examples/gallery/requests_become_traces_of_nested_spans.yaml:key"
    auth:
      vars:
        duration: {gen: integer, bounds: [5, 15]}
      service_time: duration / 1000
      payload:
        trace_id: {gen: attr, name: trace_id}
        span_id: {gen: uuid}
        parent_span_id: {gen: attr, name: gateway_span}
        name: check token
        start: {gen: expr, expr: "t - duration / 1000"}
        duration_ms: {gen: var, name: duration}
      next: orders_db
    ```

    ```bash
    desflow run requests_become_traces_of_nested_spans.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/requests_become_traces_of_nested_spans_builder.py:key"
    def child_span(task, name):
        """The payload of a span inside the gateway span, whose id is its parent's id."""
        return Template(
            {
                "trace_id": {"gen": "attr", "name": "trace_id"},
                "span_id": {"gen": "uuid"},
                "parent_span_id": {"gen": "attr", "name": "gateway_span"},
                "name": name,
                "start": {"gen": "expr", "expr": "t - duration / 1000"},
                "duration_ms": {"gen": "var", "name": "duration"},
            },
            name=f"tasks.{task}",
        )
    ```

    ```bash
    python requests_become_traces_of_nested_spans_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/requests_become_traces_of_nested_spans_low_level.py:key"
    def request(key):
        # The trace and the gateway span are the request's own, and the children name them
        trace, gateway, began = uuid_of(trace_id), uuid_of(gateway_span), env.now
        for task, name, low, high in SPANS:
            instance = next(instances[task])
            milliseconds = int(duration[task].integers(low, high + 1))
            env.publish_event(key, {"status": "started"}, task=task, instance=instance)
            yield env.timeout(milliseconds / 1000)
            span = {
                "trace_id": trace,
                "span_id": gateway if task == "gateway" else uuid_of(span_id[task]),
                "parent_span_id": None if task == "gateway" else gateway,
                "name": name,
                "start": began if task == "gateway" else env.now - milliseconds / 1000,
                "duration_ms": (
                    round((env.now - began) * 1000, 3)
                    if task == "gateway"
                    else milliseconds
                ),
            }
            env.publish_event(key, span, task=task, instance=instance)
    ```

    ```bash
    python requests_become_traces_of_nested_spans_low_level.py
    ```

---

## Full Files

??? example "Stock Levels and Queries"

    === "YAML"

        ```yaml title="examples/gallery/stock_queries_read_the_latest_level.yaml"
        # Stock queries read the latest level of each product.
        #
        # Five products change their stock level by a few units every 5 seconds, each from its
        # own last level, and the first change is at the start. Queries ask for the level of
        # one product and get the level its latest update gave.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/stock_queries_read_the_latest_level.yaml

        simulation:
          sim_id: Warehouse
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          updates:
            count: 5
            key: {gen: sequence, start: 1, format: "sku-{}"}
            dist: constant
            value: 5
            first_at: 0
            spawn: update_stock
          queries: {dist: exponential, rate: 0.5, spawn: read_stock}

        tasks:
          update_stock:
            payload:
              sku: {gen: entity}
              level:
                gen: max
                args:
                  - 0
                  - gen: add
                    args:
                      - {gen: previous, path: level, default: 100}
                      - {gen: integer, bounds: [-12, 10]}
          read_stock:
            vars:
              row: {gen: lookup, task: update_stock, latest_by: sku}
            payload:
              sku: {gen: var, name: row, path: sku}
              level: {gen: var, name: row, path: level}

        run: {until: 200}
        ```

    === "Builder"

        ```python title="examples/gallery/stock_queries_read_the_latest_level_builder.py"
        """Stock queries read the latest level of each product.

        The Builder form of stock_queries_read_the_latest_level.yaml, with the same records.
        A blueprint's `count: 5` is five arrivals here, one for each product, each with the key
        of its product. Queries look up the latest update of one product.

        Needs: nothing
        Run it with: python examples/gallery/stock_queries_read_the_latest_level_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 200


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Warehouse",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1),
            ).add_egress(ConsoleEgress())

            for number in range(1, 6):
                app.add_arrival(
                    f"updates{number}",
                    "constant",
                    value=5,
                    first_at=0,
                    spawn="update_stock",
                    key=lambda n, number=number: f"sku-{number}",
                )
            app.add_arrival("queries", "exponential", rate=0.5, spawn="read_stock")

            update_payload = Template(
                {
                    "sku": {"gen": "entity"},
                    "level": {
                        "gen": "max",
                        "args": [
                            0,
                            {
                                "gen": "add",
                                "args": [
                                    {"gen": "previous", "path": "level", "default": 100},
                                    {"gen": "integer", "bounds": [-12, 10]},
                                ],
                            },
                        ],
                    },
                },
                name="tasks.update_stock",
            )
            read_payload = Template(
                {
                    "sku": {"gen": "var", "name": "row", "path": "sku"},
                    "level": {"gen": "var", "name": "row", "path": "level"},
                },
                name="tasks.read_stock",
                vars={"row": {"gen": "lookup", "task": "update_stock", "latest_by": "sku"}},
            )

            # history is the number of rows a blueprint keeps (1_000_000 here, as in the YAML);
            # read_stock looks up the update rows
            @app.task(name="update_stock", history=1_000_000)
            def update_stock(task_id):
                return update_payload

            @app.task(name="read_stock")
            def read_stock(task_id):
                return read_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/stock_queries_read_the_latest_level_low_level.py"
        """Stock queries read the latest level of each product.

        The Low-level form of stock_queries_read_the_latest_level.yaml, with the same records,
        built on `DynamicRealtimeEnvironment`. Each draw is made with `Sampler`, from the
        random sequence the blueprint's generator at that place uses, so the draws are the
        blueprint's. A product's new level is its last level plus the change. A query draws one
        of the products, which is what `lookup` with `latest_by` does, and reads its last level.

        Needs: nothing
        Run it with: python examples/gallery/stock_queries_read_the_latest_level_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        SEED = 42
        UNTIL = 200


        def build(env):
            """Starts the five product loops and the query source on `env`."""
            sampler = Sampler(seed=SEED)
            change = sampler.generator("tasks.update_stock.payload.level.args.1.args.1")
            pick = sampler.generator("tasks.read_stock.vars.row")
            gap = DistributionConfig(dist="exponential", rate=0.5)
            gap.stream = "arrival.queries"
            instances = itertools.count()
            levels = {}  # the last level of each product

            def product(number):
                sku = f"sku-{number}"
                for _ in itertools.count():
                    level = max(0, levels.get(sku, 100) + int(change.integers(-12, 11)))
                    levels[sku] = level
                    env.publish_event(
                        sku,
                        {"sku": sku, "level": level},
                        task="update_stock",
                        instance=next(instances),
                    )
                    yield env.timeout(5)

            def queries():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    # The products first appear in the order 1 to 5, and each has a latest level
                    sku = f"sku-{int(pick.integers(len(levels))) + 1}"
                    env.publish_event(
                        f"queries-{number}",
                        {"sku": sku, "level": levels[sku]},
                        task="read_stock",
                        instance=number - 1,
                    )


            for number in range(1, 6):
                env.process(product(number))
            env.process(queries())


        def run():
            """Runs the model for 200 simulation seconds."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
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

??? example "Taxi Rides"

    === "YAML"

        ```yaml title="examples/gallery/taxi_rides.yaml"
        # Taxi rides with a pickup, a drop-off, a distance and a fare.
        #
        # A ride starts about every 10 seconds. Its distance is 0.5 to 20 km, its duration is
        # 3 to 40 minutes, and the fare is 3 plus 2.2 for each km and 0.4 for each minute. The
        # pickup is in a box about 10 km across. Each ride is one record, written at the pickup
        # with the drop-off time that follows from the duration.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/taxi_rides.yaml

        simulation:
          sim_id: Taxi
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          rides: {dist: exponential, rate: 0.1, spawn: ride}

        tasks:
          ride:
            vars:
              distance: {gen: uniform, low: 0.5, high: 20, decimals: 2}
              minutes: {gen: uniform, low: 3, high: 40, decimals: 1}
            payload:
              ride_id: {gen: sequence, start: 1}
              pickup_time: {gen: now}
              dropoff_time:
                gen: add
                args:
                  - {gen: now}
                  - {gen: expr, expr: "minutes * 60"}
              passengers:
                gen: weighted
                options: {1: 70, 2: 15, 3: 5, 4: 5, 5: 5}
              pickup_latitude: {gen: uniform, low: 40.7, high: 40.8, decimals: 5}
              pickup_longitude: {gen: uniform, low: -74.02, high: -73.93, decimals: 5}
              distance_km: {gen: var, name: distance}
              fare: {gen: expr, expr: "3 + 2.2 * distance + 0.4 * minutes", decimals: 2}
              payment:
                gen: weighted
                options: {card: 65, cash: 33, dispute: 2}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="examples/gallery/taxi_rides_builder.py"
        """Taxi rides with a pickup, a drop-off, a distance and a fare, builder API.

        The builder version of `taxi_rides.yaml`: a ride about every 10 seconds, for 10 minutes.

        Needs: nothing
        Run it with: python examples/gallery/taxi_rides_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 600


        def build() -> SimulationContext:
            """Builds the taxi company."""
            app = SimulationContext(
                sim_id="Taxi",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("rides", "exponential", rate=0.1, spawn="ride")
            ride_payload = Template(
                {
                    "ride_id": {"gen": "sequence", "start": 1},
                    "pickup_time": {"gen": "now"},
                    "dropoff_time": {
                        "gen": "add",
                        "args": [{"gen": "now"}, {"gen": "expr", "expr": "minutes * 60"}],
                    },
                    "passengers": {
                        "gen": "weighted",
                        "options": {1: 70, 2: 15, 3: 5, 4: 5, 5: 5},
                    },
                    "pickup_latitude": {
                        "gen": "uniform",
                        "low": 40.7,
                        "high": 40.8,
                        "decimals": 5,
                    },
                    "pickup_longitude": {
                        "gen": "uniform",
                        "low": -74.02,
                        "high": -73.93,
                        "decimals": 5,
                    },
                    "distance_km": {"gen": "var", "name": "distance"},
                    "fare": {
                        "gen": "expr",
                        "expr": "3 + 2.2 * distance + 0.4 * minutes",
                        "decimals": 2,
                    },
                    "payment": {
                        "gen": "weighted",
                        "options": {"card": 65, "cash": 33, "dispute": 2},
                    },
                },
                name="tasks.ride",
                vars={
                    "distance": {"gen": "uniform", "low": 0.5, "high": 20, "decimals": 2},
                    "minutes": {"gen": "uniform", "low": 3, "high": 40, "decimals": 1},
                },
            )

            @app.task(name="ride")
            def ride(task_id):
                """Gives one ride."""
                return ride_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/taxi_rides_low_level.py"
        """Taxi rides with a pickup, a drop-off, a distance and a fare, low-level API.

        The low-level version of `taxi_rides.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's.

        Needs: nothing
        Run it with: python examples/gallery/taxi_rides_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 600
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        PASSENGERS = {1: 70, 2: 15, 3: 5, 4: 5, 5: 5}
        PAYMENT = {"card": 65, "cash": 33, "dispute": 2}


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def uniform(rng, low, high, decimals):
            """A number in [low, high), as the `uniform` generator draws it."""
            return round(low + (high - low) * rng.random(), decimals)


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            place = "tasks.ride"
            passengers = sampler.generator(f"{place}.payload.passengers")
            latitude = sampler.generator(f"{place}.payload.pickup_latitude")
            longitude = sampler.generator(f"{place}.payload.pickup_longitude")
            payment = sampler.generator(f"{place}.payload.payment")
            distance = sampler.generator(f"{place}.vars.distance")
            minutes = sampler.generator(f"{place}.vars.minutes")
            gap = DistributionConfig(dist="exponential", rate=0.1)
            gap.stream = "arrival.rides"

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    km = uniform(distance, 0.5, 20, 2)
                    length = uniform(minutes, 3, 40, 1)
                    pickup = START + timedelta(seconds=env.now)
                    dropoff = datetime.fromisoformat(
                        pickup.isoformat(timespec="milliseconds")
                    ) + timedelta(seconds=length * 60)
                    ride = {
                        "ride_id": number,
                        "pickup_time": pickup.isoformat(timespec="milliseconds"),
                        "dropoff_time": dropoff.isoformat(timespec="milliseconds"),
                        "passengers": weighted(passengers, PASSENGERS),
                        "pickup_latitude": uniform(latitude, 40.7, 40.8, 5),
                        "pickup_longitude": uniform(longitude, -74.02, -73.93, 5),
                        "distance_km": km,
                        "fare": round(3 + 2.2 * km + 0.4 * length, 2),
                        "payment": weighted(payment, PAYMENT),
                    }
                    env.publish_event(f"rides-{number}", ride, task="ride", instance=number - 1)


            env.process(source())


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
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

??? example "Traces of Nested Spans"

    === "YAML"

        ```yaml title="examples/gallery/requests_become_traces_of_nested_spans.yaml"
        # Each request becomes a trace of nested spans, and each child span names its parent.
        #
        # The gateway span covers an auth check and a database call that run inside it, so each
        # child starts and ends within its parent's time. Every span has the trace id of its
        # request, an id of its own, its parent's id (null for the gateway span), its start in
        # seconds from the start of the run and its duration in milliseconds.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/requests_become_traces_of_nested_spans.yaml

        simulation:
          sim_id: Api
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          requests:
            dist: exponential
            rate: 0.5
            attributes:
              trace_id: {gen: uuid}
              gateway_span: {gen: uuid}
              began: {gen: expr, expr: t}
            spawn: auth

        # A span's record is published when it ends, so the children come before the gateway
        tasks:
          auth:
            vars:
              duration: {gen: integer, bounds: [5, 15]}
            service_time: duration / 1000
            payload:
              trace_id: {gen: attr, name: trace_id}
              span_id: {gen: uuid}
              parent_span_id: {gen: attr, name: gateway_span}
              name: check token
              start: {gen: expr, expr: "t - duration / 1000"}
              duration_ms: {gen: var, name: duration}
            next: orders_db
          orders_db:
            vars:
              duration: {gen: integer, bounds: [10, 120]}
            service_time: duration / 1000
            payload:
              trace_id: {gen: attr, name: trace_id}
              span_id: {gen: uuid}
              parent_span_id: {gen: attr, name: gateway_span}
              name: SELECT orders
              start: {gen: expr, expr: "t - duration / 1000"}
              duration_ms: {gen: var, name: duration}
            next: gateway
          gateway:
            vars:
              duration: {gen: integer, bounds: [20, 60]}
            service_time: duration / 1000
            payload:
              trace_id: {gen: attr, name: trace_id}
              span_id: {gen: attr, name: gateway_span}
              parent_span_id: null
              name: GET /orders
              start: {gen: attr, name: began}
              duration_ms: {gen: expr, expr: "round((t - attr.began) * 1000, 3)"}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/gallery/requests_become_traces_of_nested_spans_builder.py"
        """Each request becomes a trace of nested spans, and each child span names its parent.

        The Builder form of requests_become_traces_of_nested_spans.yaml, with the same records.
        The gateway span covers an auth check and a database call that run inside it, so each
        child starts and ends within its parent's time.

        Needs: nothing
        Run it with: python examples/gallery/requests_become_traces_of_nested_spans_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 120


        def duration(low, high):
            """The task's `duration` var, drawn once for each span, in milliseconds."""
            return {"duration": generator({"gen": "integer", "bounds": [low, high]})}


        def child_span(task, name):
            """The payload of a span inside the gateway span, whose id is its parent's id."""
            return Template(
                {
                    "trace_id": {"gen": "attr", "name": "trace_id"},
                    "span_id": {"gen": "uuid"},
                    "parent_span_id": {"gen": "attr", "name": "gateway_span"},
                    "name": name,
                    "start": {"gen": "expr", "expr": "t - duration / 1000"},
                    "duration_ms": {"gen": "var", "name": "duration"},
                },
                name=f"tasks.{task}",
            )


        gateway_payload = Template(
            {
                "trace_id": {"gen": "attr", "name": "trace_id"},
                "span_id": {"gen": "attr", "name": "gateway_span"},
                "parent_span_id": None,
                "name": "GET /orders",
                "start": {"gen": "attr", "name": "began"},
                "duration_ms": {"gen": "expr", "expr": "round((t - attr.began) * 1000, 3)"},
            },
            name="tasks.gateway",
        )


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Api",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_arrival(
                    "requests",
                    "exponential",
                    rate=0.5,
                    attributes={
                        "trace_id": generator({"gen": "uuid"}),
                        "gateway_span": generator({"gen": "uuid"}),
                        "began": generator({"gen": "expr", "expr": "t"}),
                    },
                    spawn="auth",
                )
            )

            # A span's record is published when it ends, so the children come before the gateway
            auth_payload = child_span("auth", "check token")
            orders_db_payload = child_span("orders_db", "SELECT orders")

            @app.task(
                name="auth",
                vars=duration(5, 15),
                service_time="duration / 1000",
                next="orders_db",
            )
            def auth(task_id):
                return auth_payload

            @app.task(
                name="orders_db",
                vars=duration(10, 120),
                service_time="duration / 1000",
                next="gateway",
            )
            def orders_db(task_id):
                return orders_db_payload

            @app.task(name="gateway", vars=duration(20, 60), service_time="duration / 1000")
            def gateway(task_id):
                return gateway_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/requests_become_traces_of_nested_spans_low_level.py"
        """Each request becomes a trace of nested spans, and each child span names its parent.

        The Low-level form of requests_become_traces_of_nested_spans.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. The gateway span covers an auth check
        and a database call that run inside it, so each child starts and ends within its
        parent's time.

        Needs: nothing
        Run it with: python examples/gallery/requests_become_traces_of_nested_spans_low_level.py
        """

        import itertools
        import logging
        import uuid
        from datetime import datetime

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        SEED = 42
        UNTIL = 120
        # The tasks of a request in order: the task, the span's name and its duration range in ms
        SPANS = [
            ("auth", "check token", 5, 15),
            ("orders_db", "SELECT orders", 10, 120),
            ("gateway", "GET /orders", 20, 60),
        ]


        def build(env):
            """Starts the request source on `env`."""
            sampler = Sampler(seed=SEED)
            gap = DistributionConfig(dist="exponential", rate=0.5)
            gap.stream = "arrival.requests"
            duration = {
                task: sampler.generator(f"tasks.{task}.vars.duration") for task, *_ in SPANS
            }
            trace_id = sampler.generator("arrivals.requests.attributes.trace_id")
            gateway_span = sampler.generator("arrivals.requests.attributes.gateway_span")
            span_id = {
                task: sampler.generator(f"tasks.{task}.payload.span_id")
                for task, *_ in SPANS
                if task != "gateway"
            }
            # Each task numbers its own instances
            instances = {task: itertools.count() for task, *_ in SPANS}

            def uuid_of(rng):
                return str(uuid.UUID(bytes=rng.bytes(16), version=4))

            def request(key):
                # The trace and the gateway span are the request's own, and the children name them
                trace, gateway, began = uuid_of(trace_id), uuid_of(gateway_span), env.now
                for task, name, low, high in SPANS:
                    instance = next(instances[task])
                    milliseconds = int(duration[task].integers(low, high + 1))
                    env.publish_event(key, {"status": "started"}, task=task, instance=instance)
                    yield env.timeout(milliseconds / 1000)
                    span = {
                        "trace_id": trace,
                        "span_id": gateway if task == "gateway" else uuid_of(span_id[task]),
                        "parent_span_id": None if task == "gateway" else gateway,
                        "name": name,
                        "start": began if task == "gateway" else env.now - milliseconds / 1000,
                        "duration_ms": (
                            round((env.now - began) * 1000, 3)
                            if task == "gateway"
                            else milliseconds
                        ),
                    }
                    env.publish_event(key, span, task=task, instance=instance)


            def requests():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(request(f"requests-{number}"))

            env.process(requests())


        def run():
            """Runs the model for 120 simulation seconds."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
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
