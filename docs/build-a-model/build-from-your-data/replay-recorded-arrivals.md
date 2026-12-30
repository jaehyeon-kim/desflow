# Replay Recorded Arrivals

You have a model of a packing line and a list of the orders that came in the last ten days. **How long would these orders have waited with two packers in place of three?**

1. You have one row for each order, with the time when it came: `orders-1` after 30.2 seconds, `orders-2` after 30.5 and so on.
2. You name this file in your model, in place of a distribution.
3. In a run, the same orders come at the same times. You change the number of packers and compare the waits.

Only the arrivals come from the data. The steps, the packers and the packing times are those of your model. [Fit a Distribution](fit-a-distribution.md) finds the packing time, and also arrivals that are only like the recorded ones, for a question about days that you have not seen. [Build from Your Data](index.md) compares the ways.

---

## Get the Recorded Orders

The pages of this section use the log of one shop. If you have no `packing_log` folder yet, make it as in [Get a Log](packing-line.md#get-a-log): save `packing_line.yaml` from [Full Files](#full-files) and run it once.

This script then takes the orders out of the log. Your own orders may be in such a file already:

```bash
python log_columns.py
```

It writes `orders.csv`, with a row for each of the 1,462 orders:

```text
time,order_id,size
30.2,orders-1,small
30.5,orders-2,medium
239.2,orders-3,medium
```

---

## Replay

Name the file, the column with the time, and the fields that each order keeps. Leave `fields` out to keep them all:

=== "YAML"

    ```yaml title="docs/snippets/yaml/packing_replay.yaml:replay"
    arrivals:
      orders:
        replay:
          # A CSV or Parquet file, relative to this blueprint
          path: orders.csv
          time: time
          unit: s
          fields: [order_id, size]
        spawn: pick
    ```

=== "Builder"

    ```python title="docs/snippets/guides/packing_replay.py:replay"
    # A CSV or Parquet file, or a list of dicts
    .add_arrival_replay(
        "orders",
        "orders.csv",
        time="time",
        unit="s",
        fields=["order_id", "size"],
        spawn="pick",
    )
    ```

    With an `@app.arrival_loop` of your own in place of `spawn`, `wait_for_arrival("orders")` waits for the next row.

=== "Low-level"

    ```python title="docs/snippets/guides/packing_replay_low_level.py:replay"
    def replay(env, line):
        """Starts each order at the time when it really came."""
        for row in read_trace("orders.csv", time="time", unit="s", fields=["order_id"]):
            yield env.timeout(row.time - env.now)
            env.process(line.order(row.fields["order_id"]))
    ```

    `read_trace` reads and checks the rows, and returns each with its simulation `time`, row `number` and `fields`.

`unit` says what the time column holds: `ms`, `s`, `min` or `h` since the start of the run, or `timestamp` for a date and time. With `timestamp`, set `logical_start_time` to the start of your recording, so that desflow knows which moment is second 0. The fields become attributes, which every task can read.

---

## Compare Two and Three Packers

=== "YAML"

    `packing_replay.yaml` reads the number of packers from `PACKERS`:

    ```bash
    desflow run packing_replay.yaml --stdout | grep sort.wait_mean | tail -n 1
    desflow run packing_replay.yaml --var PACKERS=2 --stdout | grep sort.wait_mean | tail -n 1
    ```

    ```text
    {"stream_type":"telemetry","sim_ts":864000.0,"timestamp":"...","path_id":"Shop.stats.tasks.sort.wait_mean","value":237.11563053856676}
    {"stream_type":"telemetry","sim_ts":864000.0,"timestamp":"...","path_id":"Shop.stats.tasks.sort.wait_mean","value":8387.560358371678}
    ```

=== "Builder"

    ```bash
    python packing_replay.py
    ```

    ```text
    3 packers: an order waits 4.0 minutes to be sorted
    2 packers: an order waits 139.8 minutes to be sorted
    ```

=== "Low-level"

    ```bash
    python packing_replay_low_level.py
    ```

    ```text
    3 packers: an order waits 4.0 minutes to be sorted
    2 packers: an order waits 139.8 minutes to be sorted
    ```

**First check the model.** With three packers, as in the real line, an order waits 4.0 minutes to be sorted. In the log it waited 3.4 minutes, so the model is close to what happened.

**Then read the answer.** With two packers, the same orders would have waited 2.3 hours on average. [Example: Packing Line](packing-line.md#change-the-capacity) asks the same question about random days, with the model that `desflow discover` wrote, and finds 1.9 hours.

**The recording sets when orders come, not how long they take.** The packing times are still random. This can explain a difference between the result and the recorded days.

---

## Read the Rows from Storage or a Database

The orders can also be read where they are stored. A file on S3 or another object store needs `filesystem`, and the `parquet` extra. The settings are the same as for the [storage sinks](../../generate-and-send-data/write-records-out/files-s3-and-cloud-storage.md):

=== "YAML"

    ```yaml title="docs/snippets/full/arrivals-from-data/stored_orders.yaml:cloud"
    # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
    stored:
      replay:
        path: warehouse/orders.parquet
        filesystem:
          type: s3
          access_key: user
          secret_key: password
          endpoint_override: 127.0.0.1:8333
          scheme: http
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders.py:cloud"
    # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
    app.add_arrival_replay(
        "stored",
        "warehouse/orders.parquet",
        filesystem={
            "type": "s3",
            "access_key": "user",
            "secret_key": "password",
            "endpoint_override": "127.0.0.1:8333",
            "scheme": "http",
        },
        spawn="pack",
    )
    ```

=== "Low-level"

    Read the file with PyArrow, and give its rows to `read_trace`:

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py:cloud"
    def rows_of_file(path):
        """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )
        return pq.read_table(path, filesystem=storage).to_pylist()
    ```

    ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py:replay"
    def replay(env, sampler, packers, rows):
        """Starts each order at its own time, in seconds from the start of the run."""
        for row in read_trace(rows, time="time", unit="s", fields=["order_id", "size"]):
            yield env.timeout(row.time - env.now)
            key = f"stored-{row.number}"
            env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))
    ```

A PostgreSQL query needs an `ORDER BY` on the time, and the `postgres` extra:

=== "YAML"

    ```yaml title="docs/snippets/full/arrivals-from-data/queried_orders.yaml:query"
    # The orders of one day, by the time they were placed
    queried:
      replay:
        dsn: postgresql://user:password@127.0.0.1:5432/odctl
        query: SELECT placed_at, order_id, size FROM orders WHERE placed_at::date =
          '2027-01-04' ORDER BY placed_at
        time: placed_at
        unit: timestamp
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders.py:query"
    # The orders of one day, by the time they were placed
    app.add_arrival_replay(
        "queried",
        dsn="postgresql://user:password@127.0.0.1:5432/odctl",
        query=(
            "SELECT placed_at, order_id, size FROM orders "
            "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
        ),
        time="placed_at",
        unit="timestamp",
        spawn="pack",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py:query"
    async def rows_of_query():
        """The orders of one day, by the time they were placed."""
        database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
        try:
            found = await database.fetch(
                "SELECT placed_at, order_id, size FROM orders "
                "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
            )
        finally:
            await database.close()
        return [dict(row) for row in found]
    ```

    Here the rows have a date and time, so `read_trace` also needs the start of the run:

    ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py:replay"
    def replay(env, sampler, packers, rows):
        """Starts each order at its own date and time."""
        first = env.start_datetime
        kept = ["order_id", "size"]
        for row in read_trace(
            rows, time="placed_at", unit="timestamp", start=first, fields=kept
        ):
            yield env.timeout(row.time - env.now)
            key = f"queried-{row.number}"
            env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))
    ```

---

## Replay a Share of the Rows, or Go On after the Last

`fraction: 0.1` keeps about one order in ten: a smaller day with the same busy hours. The same seed keeps the same orders.

`on_end` says what happens after the last row:

| Value | What happens |
|---|---|
| `stop` | no more orders come. This is the default |
| `loop` | the rows start again, later by the length of the recording. Set an `until`, because this has no end |
| `switch` | the arrival goes on with the `dist` or the `stream` that you write beside `replay` |

This arrival begins with a tenth of the recorded orders and then follows the live ones. For orders that come only from Kafka or Redis, read [Messages That Start Orders](../../run-live/receive-messages.md#messages-that-start-orders):

=== "YAML"

    ```yaml title="docs/snippets/full/arrivals-from-data/recorded_then_live.yaml:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    orders:
      replay: {path: local_replay_orders.csv, fraction: 0.1, on_end: switch}
      stream: {}
      spawn: pack
    ```

=== "Builder"

    ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live.py:switch"
    # A tenth of the recorded orders, and after the last one the messages of a topic
    app.add_arrival_replay(
        "orders",
        "local_replay_orders.csv",
        fraction=0.1,
        on_end="switch",
        stream={},
        spawn="pack",
    )
    ```

=== "Low-level"

    `replay_rows` gives the rows of `read_trace` in turn, with a share of them left out, or repeated without an end:

    ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live_low_level.py:rows"
    def orders(env, sampler):
        """A tenth of the recorded orders, and then the messages of a topic."""
        task_ids = itertools.count()
        rows = replay_rows(
            read_trace("local_replay_orders.csv", time="time", unit="s"),
            fraction=0.1,
            generator=sampler.generator("arrival.orders.fraction"),
        )
        for row in rows:
            yield env.timeout(row.time - env.now)
            task_id = next(task_ids)
            env.process(pack(env, f"orders-{task_id + 1}", task_id, row.fields))
        while True:
            message = yield env.stream("orders")
            task_id = next(task_ids)
            env.process(pack(env, f"orders-{task_id + 1}", task_id, message))
    ```

    The second loop takes the messages, as [Messages That Start Orders](../../run-live/receive-messages.md#messages-that-start-orders) shows. With `loop=True`, `replay_rows` never ends, so there is no second loop.

---

## Rules and Limits

- The rows must be in time order. Rows with the same time come in the order of the file. A row before the start stops the run.
- A row without a valid time stops the run too, unless `on_invalid` is `skip`.
- Text that looks like a number becomes one, so an id such as `00123` in a CSV file becomes 123. A query keeps the types of its columns.
- A row with too many or too few values, or two columns with one name, is refused.
- There is no rate to change during the run. The `dist` after `on_end: switch` has one as usual.
- Replications, experiments and `--sample` replay the rows too.

---

## Full Files

??? example "Replay, and Compare Two and Three Packers"

    === "YAML"

        ```yaml title="docs/snippets/yaml/packing_replay.yaml"
        # The packing line, written by hand, with the orders that really came.
        #
        # log_columns.py takes orders.csv out of the log. PACKERS sets the number of packers.
        # Run it with: desflow run packing_replay.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          pickers: {current_cap: 1}
          packers: {current_cap: "${PACKERS:-3}"}

        services:
          pick: {dist: exponential, mean: 2 min}
          sort: {dist: gamma, shape: 4, scale: 80}
          pack: {dist: lognormal, mean: 900, std: 500}
          check: {dist: exponential, mean: 200}
          send: {dist: exponential, mean: 100}

        arrivals:
          orders:
            replay:
              # A CSV or Parquet file, relative to this blueprint
              path: orders.csv
              time: time
              unit: s
              fields: [order_id, size]
            spawn: pick

        tasks:
          pick:
            service: pick
            resource: pickers
            payload: {activity: Pick}
            next: sort
          sort:
            service: sort
            resource: packers
            payload: {activity: Sort}
            # Three orders in ten need no box
            next:
              weights: {pack: 7, send: 3}
          pack:
            service: pack
            resource: packers
            payload: {activity: Pack}
            next: check
          check:
            service: check
            resource: packers
            payload: {activity: Check}
            # One packed order in eight is packed again
            next:
              weights: {send: 7, pack: 1}
          send:
            service: send
            resource: pickers
            payload: {activity: Send}

        stats: {level: typical, interval: 1 hour}

        run: {until: 10 days}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/packing_replay.py"
        """The packing line, written by hand, with the orders that really came.

        It replays orders.csv, which log_columns.py takes out of the log, with three packers and
        with two. Run it with: python packing_replay.py
        """

        from desflow import Next, SimulationContext


        def line(packers) -> SimulationContext:
            """The packing line, with the orders of the log."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("pickers", current_cap=1)
                .add_resource("packers", current_cap=packers)
                .add_service("pick", dist="exponential", mean="2 min")
                .add_service("sort", dist="gamma", shape=4, scale=80)
                .add_service("pack", dist="lognormal", mean=900, std=500)
                .add_service("check", dist="exponential", mean=200)
                .add_service("send", dist="exponential", mean=100)
                # A CSV or Parquet file, or a list of dicts
                .add_arrival_replay(
                    "orders",
                    "orders.csv",
                    time="time",
                    unit="s",
                    fields=["order_id", "size"],
                    spawn="pick",
                )
                .with_stats("typical", interval="1 hour")
            )

            @app.task(service_id="pick", resource_id="pickers", next="sort")
            def pick(task_id):
                return {"activity": "Pick"}

            # Three orders in ten need no box
            @app.task(
                service_id="sort",
                resource_id="packers",
                next=Next(weights={"pack": 7, "send": 3}),
            )
            def sort(task_id):
                return {"activity": "Sort"}

            @app.task(service_id="pack", resource_id="packers", next="check")
            def pack(task_id):
                return {"activity": "Pack"}

            # One packed order in eight is packed again
            @app.task(
                service_id="check",
                resource_id="packers",
                next=Next(weights={"send": 7, "pack": 1}),
            )
            def check(task_id):
                return {"activity": "Check"}

            @app.task(service_id="send", resource_id="pickers")
            def send(task_id):
                return {"activity": "Send"}

            return app


        if __name__ == "__main__":
            for packers in (3, 2):
                app = line(packers)
                app.run(until="10 days")
                wait = app.env.stats.readings()["Shop.stats.tasks.sort.wait_mean"]
                print(f"{packers} packers: an order waits {wait / 60:.1f} minutes to be sorted")
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/packing_replay_low_level.py"
        """The packing line, written by hand, with the orders that really came: the low-level API.

        It replays orders.csv, which log_columns.py takes out of the log, with three packers and
        with two. Run it with: python packing_replay_low_level.py
        """

        import itertools
        from collections import defaultdict

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicResource,
            Next,
            Router,
            SimParameter,
            SimulationContext,
            Upstream,
            read_trace,
        )


        def params(packers) -> SimParameter:
            return SimParameter(
                sim_id="Shop",
                service={
                    "pick": DistributionConfig(dist="exponential", mean=120),
                    "sort": DistributionConfig(dist="gamma", shape=4, scale=80),
                    "pack": DistributionConfig(dist="lognormal", mean=900, std=500),
                    "check": DistributionConfig(dist="exponential", mean=200),
                    "send": DistributionConfig(dist="exponential", mean=100),
                },
                resources={
                    "pickers": CapacityConfig(current_cap=1, max_cap=1),
                    "packers": CapacityConfig(current_cap=packers, max_cap=3),
                },
            )


        class Line:
            """The steps of an order, from the shelves to the van."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.pools = {
                    name: DynamicResource(env, "Shop", name) for name in ("pickers", "packers")
                }
                self.numbers = defaultdict(itertools.count)  # one count for each step
                # Three orders in ten need no box, and one packed order in eight is packed again
                self.after_sorting = Router(Next(weights={"pack": 7, "send": 3}))
                self.after_sorting.rng = sampler.generator("route.sort")
                self.after_checking = Router(Next(weights={"send": 7, "pack": 1}))
                self.after_checking.rng = sampler.generator("route.check")

            def step(self, name, pool, key):
                """One step: wait for somebody of the pool, and work."""
                number, stats = next(self.numbers[name]), self.env.stats
                stats.task_queued(name, number)
                with self.pools[pool].request() as request:
                    yield request
                    stats.task_started(name, number)
                    time = self.env.registry.get_config(f"Shop.service.{name}")
                    yield self.env.timeout(self.sampler.sample(time))
                stats.task_finished(name, number)
                self.env.publish_event(key, {"activity": name.capitalize()}, name, number)
                return Upstream(number, key, {}, {})

            def order(self, key):
                yield from self.step("pick", "pickers", key)
                done = yield from self.step("sort", "packers", key)
                after = self.after_sorting.choose(done)
                while after == "pack":
                    yield from self.step("pack", "packers", key)
                    done = yield from self.step("check", "packers", key)
                    after = self.after_checking.choose(done)
                yield from self.step("send", "pickers", key)


        def replay(env, line):
            """Starts each order at the time when it really came."""
            for row in read_trace("orders.csv", time="time", unit="s", fields=["order_id"]):
                yield env.timeout(row.time - env.now)
                env.process(line.order(row.fields["order_id"]))


        def shop(packers) -> SimulationContext:
            def model(env, sampler):
                env.registry.register_sim_parameter(params(packers))
                return [env.process(replay(env, Line(env, sampler)))]

            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            return app.add_low_level(model).with_stats("typical", interval="1 hour")


        if __name__ == "__main__":
            for packers in (3, 2):
                app = shop(packers)
                app.run(until="10 days")
                wait = app.env.stats.readings()["Shop.stats.tasks.sort.wait_mean"]
                print(f"{packers} packers: an order waits {wait / 60:.1f} minutes to be sorted")
        ```

??? example "Get a Log: packing_line.yaml and log_columns.py"

    ```yaml title="docs/snippets/yaml/packing_line.yaml"
    # A packing line that writes the event log of the Packing Line example page.
    #
    # A picker fetches each order from the shelves and sends it off at the end. Packers
    # sort, pack and check it. Three orders in ten need no box, and one packed order in
    # eight fails its check and is packed again. What the box costs depends on the size. The
    # events go to packing_log/ as JSON Lines. Run it with: desflow run packing_line.yaml
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 4
      logical_start_time: 2026-03-02T00:00:00

    resources:
      pickers: {current_cap: 1}
      packers: {current_cap: 3}

    services:
      pick: {dist: exponential, mean: 2 min}
      sort: {dist: gamma, shape: 4, scale: 80}
      pack: {dist: lognormal, mean: 900, std: 500}
      check: {dist: exponential, mean: 200}
      send: {dist: exponential, mean: 100}

    arrivals:
      orders:
        dist: exponential
        mean: 10 min
        spawn: pick
        attributes:
          size:
            gen: weighted
            options: {small: 5, medium: 3, large: 2}

    tasks:
      pick:
        service: pick
        resource: pickers
        attributes: [size]
        payload:
          activity: Pick
          resource: pickers
          order_number: {gen: sequence, start: 1, format: "O-{:05d}"}
          customer: {gen: fake, method: name}
        next: sort
      sort:
        service: sort
        resource: packers
        vars:
          wrapping:
            gen: weighted
            options: {box: 7, none: 3}
        payload:
          activity: Sort
          resource: packers
          wrapping: {gen: var, name: wrapping}
        # The answer is kept, so that the next step can follow it
        set:
          wrapping: {gen: var, name: wrapping}
        next:
          when:
            - {condition: attr.wrapping == 'box', task: pack}
          default: send
      pack:
        service: pack
        resource: packers
        attributes: [size]
        payload:
          activity: Pack
          resource: packers
          box_cost:
            gen: switch
            on: {gen: attr, name: size}
            cases:
              small: {gen: sample, dist: gamma, shape: 4, scale: 0.15, decimals: 2}
              medium: {gen: sample, dist: gamma, shape: 4, scale: 0.25, decimals: 2}
              large: {gen: sample, dist: gamma, shape: 4, scale: 0.5, decimals: 2}
        next: check
      check:
        service: check
        resource: packers
        payload: {activity: Check, resource: packers}
        next:
          weights: {send: 7, pack: 1}
      send:
        service: send
        resource: pickers
        payload: {activity: Send, resource: pickers}

    egress:
      # One file for each batch of events, in a folder of its own
      - type: Jsonl
        config: {default_path: packing_log/events.jsonl}

    run: {until: 10 days, drain: true}
    ```

    ```python title="docs/snippets/guides/log_columns.py"
    """Takes the inputs of a model out of the log of the packing line.

    pack_times.csv holds how long each packing took, gaps.csv the time between one order and
    the next, and orders.csv when each order came and its size.
    Run it beside packing_log with: python log_columns.py
    """

    import csv
    import json
    from pathlib import Path

    records = [
        json.loads(line)
        for file in Path("packing_log").glob("*.jsonl")
        for line in file.read_text("utf-8").splitlines()
    ]
    records.sort(key=lambda record: record["sim_ts"])

    started, sizes = {}, {}
    pack_times, orders = [], []
    for record in records:
        key, task, now = record["key"], record["task"], record["sim_ts"]
        if task == "pick" and record.get("status") == "queued":
            orders.append((round(now, 1), key))  # the order came
        if task == "pack" and record.get("status") == "started":
            started[key] = now
        if task == "pack" and "activity" in record:
            pack_times.append(round(now - started[key], 1))  # it is packed
        if "size" in record:
            sizes[key] = record["size"]

    with open("pack_times.csv", "w", newline="", encoding="utf-8") as file:
        csv.writer(file).writerows([["pack_seconds"], *([time] for time in pack_times)])
    with open("gaps.csv", "w", newline="", encoding="utf-8") as file:
        times = [time for time, _ in orders]
        gaps = ([round(b - a, 1)] for a, b in zip(times, times[1:]))
        csv.writer(file).writerows([["gap_seconds"], *gaps])
    with open("orders.csv", "w", newline="", encoding="utf-8") as file:
        rows = ((time, key, sizes[key]) for time, key in orders)
        csv.writer(file).writerows([["time", "order_id", "size"], *rows])
    print(f"{len(pack_times)} packing times and {len(orders)} orders")
    ```

??? example "Read the Rows from Storage"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/stored_orders.yaml"
        # The recorded orders of a Parquet file on object storage, each packed by one packer.
        #
        # Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        # orders_to_storage.py writes.
        # Run it with: desflow run stored_orders.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
          stored:
            replay:
              path: warehouse/orders.parquet
              filesystem:
                type: s3
                access_key: user
                secret_key: password
                endpoint_override: 127.0.0.1:8333
                scheme: http
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, size]

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "size": "medium"},
            {"time": 6.5, "order_id": "A1002", "size": "small"},
            {"time": 30.0, "order_id": "A1003", "size": "large"},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/stored_orders.py"
        """The recorded orders of a Parquet file on object storage, builder API.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        orders_to_storage.py writes.
        Run it with: python stored_orders.py
        """

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

        # A Parquet file on S3-compatible storage, here SeaweedFS from odctl
        app.add_arrival_replay(
            "stored",
            "warehouse/orders.parquet",
            filesystem={
                "type": "s3",
                "access_key": "user",
                "secret_key": "password",
                "endpoint_override": "127.0.0.1:8333",
                "scheme": "http",
            },
            spawn="pack",
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            order = entity.attributes
            return {
                "event_type": "order_packed",
                "order_id": order["order_id"],
                "size": order["size"],
            }


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "size": "medium"},
            {"time": 6.5, "order_id": "A1002", "size": "small"},
            {"time": 30.0, "order_id": "A1003", "size": "large"},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/stored_orders_low_level.py"
        """The recorded orders of a Parquet file on object storage, low-level API.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
        orders_to_storage.py writes.
        Run it with: python stored_orders_low_level.py
        """

        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            read_trace,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        def rows_of_file(path):
            """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
            storage = S3FileSystem(
                access_key="user",
                secret_key="password",
                endpoint_override="127.0.0.1:8333",
                scheme="http",
            )
            return pq.read_table(path, filesystem=storage).to_pylist()


        def pack(env, sampler, packers, key, task_id, fields):
            """One order: it waits for a packer, is packed, and keeps the fields of its row."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", **fields})
                env.stats.task_finished("pack", task_id)


        def replay(env, sampler, packers, rows):
            """Starts each order at its own time, in seconds from the start of the run."""
            for row in read_trace(rows, time="time", unit="s", fields=["order_id", "size"]):
                yield env.timeout(row.time - env.now)
                key = f"stored-{row.number}"
                env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            rows = rows_of_file("warehouse/orders.parquet")
            return [env.process(replay(env, sampler, packers, rows))]


        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_storage.py"
        """Writes three recorded orders to a Parquet file on S3-compatible storage, which
        stored_orders replays.

        Needs the parquet extra, SeaweedFS (odctl up seaweedfs) and a bucket called warehouse.
        Run it with: python orders_to_storage.py
        """

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow.fs import S3FileSystem

        ORDERS = [
            {"time": 5.0, "order_id": "A1001", "size": "medium"},
            {"time": 6.5, "order_id": "A1002", "size": "small"},
            {"time": 30.0, "order_id": "A1003", "size": "large"},
        ]
        storage = S3FileSystem(
            access_key="user",
            secret_key="password",
            endpoint_override="127.0.0.1:8333",
            scheme="http",
        )

        if __name__ == "__main__":
            table = pa.Table.from_pylist(ORDERS)
            pq.write_table(table, "warehouse/orders.parquet", filesystem=storage)
        ```

??? example "Read the Rows from a Database"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/queried_orders.yaml"
        # The recorded orders of a database table, each packed by one packer.
        #
        # Needs the postgres extra, a database (odctl up postgres), and the table that
        # orders_to_database.py writes.
        # Run it with: desflow run queried_orders.yaml
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          # The moment that is second 0 of the run
          logical_start_time: 2027-01-04T09:00:00+00:00

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 2}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 3 s}

        arrivals:
          # The orders of one day, by the time they were placed
          queried:
            replay:
              dsn: postgresql://user:password@127.0.0.1:5432/odctl
              query: SELECT placed_at, order_id, size FROM orders WHERE placed_at::date =
                '2027-01-04' ORDER BY placed_at
              time: placed_at
              unit: timestamp
            spawn: pack

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            # The recorded fields, carried by each order
            attributes: [order_id, size]

        run: {until: 2 min}
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", "medium"),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", "small"),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", "large"),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, size text)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/queried_orders.py"
        """The recorded orders of a database table, each packed by one packer, builder API.

        Needs the postgres extra, a database (odctl up postgres), and the table that
        orders_to_database.py writes.
        Run it with: python queried_orders.py
        """

        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext

        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # The moment that is second 0 of the run
            logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
        )
        app.add_resource("packers", current_cap=1, max_cap=2)
        app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

        # The orders of one day, by the time they were placed
        app.add_arrival_replay(
            "queried",
            dsn="postgresql://user:password@127.0.0.1:5432/odctl",
            query=(
                "SELECT placed_at, order_id, size FROM orders "
                "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
            ),
            time="placed_at",
            unit="timestamp",
            spawn="pack",
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack(task_id, context, entity):
            # The recorded fields, carried by each order
            order = entity.attributes
            return {
                "event_type": "order_packed",
                "order_id": order["order_id"],
                "size": order["size"],
            }


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", "medium"),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", "small"),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", "large"),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, size text)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/queried_orders_low_level.py"
        """The recorded orders of a database table, each packed by one packer, low-level API.

        Needs the postgres extra, a database (odctl up postgres), and the table that
        orders_to_database.py writes.
        Run it with: python queried_orders_low_level.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicResource,
            SimParameter,
            SimulationContext,
            read_trace,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
            resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
        )


        async def rows_of_query():
            """The orders of one day, by the time they were placed."""
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                found = await database.fetch(
                    "SELECT placed_at, order_id, size FROM orders "
                    "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
                )
            finally:
                await database.close()
            return [dict(row) for row in found]


        def pack(env, sampler, packers, key, task_id, fields):
            """One order: it waits for a packer, is packed, and keeps the fields of its row."""
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", **fields})
                env.stats.task_finished("pack", task_id)


        def replay(env, sampler, packers, rows):
            """Starts each order at its own date and time."""
            first = env.start_datetime
            kept = ["order_id", "size"]
            for row in read_trace(
                rows, time="placed_at", unit="timestamp", start=first, fields=kept
            ):
                yield env.timeout(row.time - env.now)
                key = f"queried-{row.number}"
                env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            rows = asyncio.run(rows_of_query())
            return [env.process(replay(env, sampler, packers, rows))]


        app = SimulationContext(
            sim_id="Shop",
            factor=0,
            random_seed=42,
            # The moment that is second 0 of the run
            logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
        )
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```python title="docs/snippets/full/arrivals-from-data/orders_to_database.py"
        """Writes three recorded orders to a table called orders, which queried_orders replays.

        Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
        Run it with: python orders_to_database.py
        """

        import asyncio
        from datetime import datetime, timezone

        import asyncpg

        ORDERS = [
            (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", "medium"),
            (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", "small"),
            (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", "large"),
        ]


        async def write_orders():
            database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
            try:
                await database.execute(
                    "CREATE TABLE orders (placed_at timestamptz, order_id text, size text)"
                )
                await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
            finally:
                await database.close()


        if __name__ == "__main__":
            asyncio.run(write_orders())
        ```

??? example "Replay a Share of the Rows, or Go On after the Last"

    === "YAML"

        ```yaml title="docs/snippets/full/arrivals-from-data/recorded_then_live.yaml"
        # A tenth of the recorded orders, and then the orders that another system sends to the
        # Kafka topic shop-orders. Each is packed in 3 seconds.
        #
        # Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends
        # messages. Run it with: desflow run recorded_then_live.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          - type: Console
            config: {format: json}

        ingress:
          - type: Kafka
            arrival: orders
            config:
              topic: shop-orders
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        arrivals:
          # A tenth of the recorded orders, and after the last one the messages of a topic
          orders:
            replay: {path: local_replay_orders.csv, fraction: 0.1, on_end: switch}
            stream: {}
            spawn: pack

        tasks:
          pack:
            service_time: 3
            payload:
              event_type: packed
              order_id: {gen: attr, name: order_id}

        run: {until: 2 min}
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Builder"

        ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live.py"
        """A tenth of the recorded orders, and then the messages of a Kafka topic, builder API.

        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python recorded_then_live.py
        """

        from desflow import ConsoleEgress, KafkaIngress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_ingress(KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders"))
        # A tenth of the recorded orders, and after the last one the messages of a topic
        app.add_arrival_replay(
            "orders",
            "local_replay_orders.csv",
            fraction=0.1,
            on_end="switch",
            stream={},
            spawn="pack",
        )


        @app.task(service_time=3)
        def pack(task_id, context, entity):
            return {"event_type": "packed", "order_id": entity.attributes["order_id"]}


        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until=120)
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```

    === "Low-level"

        ```python title="docs/snippets/full/arrivals-from-data/recorded_then_live_low_level.py"
        """A tenth of the recorded orders, and then the messages of a Kafka topic, low-level API.

        Needs the kafka extra and a broker: odctl up kafka-lite. send_orders.py sends messages.
        Run it with: python recorded_then_live_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            DynamicRealtimeEnvironment,
            KafkaIngress,
            Sampler,
            SimParameter,
            SimulationContext,
            read_trace,
            replay_rows,
        )


        def pack(env, key, task_id, fields):
            def publish(value):
                env.publish_event(key, value, task="pack", instance=task_id)

            publish({"status": "started"})
            env.stats.task_started("pack", task_id)
            yield env.timeout(3)
            publish({"event_type": "packed", "order_id": fields["order_id"]})
            env.stats.task_finished("pack", task_id)


        def orders(env, sampler):
            """A tenth of the recorded orders, and then the messages of a topic."""
            task_ids = itertools.count()
            rows = replay_rows(
                read_trace("local_replay_orders.csv", time="time", unit="s"),
                fraction=0.1,
                generator=sampler.generator("arrival.orders.fraction"),
            )
            for row in rows:
                yield env.timeout(row.time - env.now)
                task_id = next(task_ids)
                env.process(pack(env, f"orders-{task_id + 1}", task_id, row.fields))
            while True:
                message = yield env.stream("orders")
                task_id = next(task_ids)
                env.process(pack(env, f"orders-{task_id + 1}", task_id, message))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
            return [env.process(orders(env, sampler))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            env.setup_ingress([KafkaIngress("shop-orders", "127.0.0.1:9092", arrival="orders")])
            model(env, Sampler(seed=42))
            try:
                env.run(until=120)
            finally:
                env.teardown()
        ```

        ```text title="docs/snippets/full/arrivals-from-data/local_replay_orders.csv"
        time,order_id,items
        1.0,A1001,2
        2.3,A1002,1
        2.5,A1003,1
        3.6,A1004,1
        9.6,A1005,2
        9.7,A1006,4
        11.1,A1007,2
        11.3,A1008,4
        11.5,A1009,1
        18.9,A1010,1
        18.9,A1011,4
        21.2,A1012,2
        21.3,A1013,2
        22.2,A1014,2
        24.1,A1015,3
        26.2,A1016,2
        26.5,A1017,2
        27.7,A1018,1
        29.8,A1019,2
        31.5,A1020,4
        35.3,A1021,4
        37.5,A1022,4
        38.6,A1023,2
        42.6,A1024,2
        42.8,A1025,3
        44.7,A1026,3
        48.0,A1027,3
        50.3,A1028,1
        50.6,A1029,4
        51.1,A1030,3
        51.5,A1031,4
        52.9,A1032,1
        56.5,A1033,3
        57.5,A1034,3
        59.8,A1035,4
        60.0,A1036,1
        67.2,A1037,4
        70.2,A1038,1
        70.4,A1039,3
        73.0,A1040,4
        ```

        ```python title="docs/snippets/full/arrivals-from-data/send_orders.py"
        """Sends three orders to the Kafka topic shop-orders, while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python send_orders.py
        """

        import asyncio
        import json
        from datetime import datetime, timezone

        from aiokafka import AIOKafkaProducer


        async def send_orders():
            producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
            await producer.start()
            try:
                for number in range(1, 4):
                    placed_at = datetime.now(timezone.utc).isoformat()
                    order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
                    await producer.send_and_wait("shop-orders", json.dumps(order).encode())
            finally:
                await producer.stop()


        if __name__ == "__main__":
            asyncio.run(send_orders())
        ```
