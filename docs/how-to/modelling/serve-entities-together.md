# Serve Entities Together

An oven bakes a whole tray of loaves at once. A van leaves with twenty parcels, not with one. In such a model the orders wait for each other first, are then served together once, and go on alone. This page shows how, and when a batch should not wait any longer.

---

## Before You Start

- [Several Resources](../../user-guide/resources/several-resources.md#take-two-at-once-or-hand-one-on) describes how a task holds a resource and what its queue does.
- [Tasks and Processes](../../user-guide/tasks-and-processes/index.md) describes `next`, which each order in a batch keeps.

---

## Steps

### Group the Entities in a Batch

Give the task a `batch` with a `size` and a `timeout`. The orders that come to the task wait together. The batch **closes** when it is full, or when the first of them has waited for the `timeout`. Then the oven runs once for all of them, and each order goes on to its own next task.

`size` can also be an expression, which is read when the first order joins. A size of 1 or less closes the batch at once.

Here seven orders arrive 1 second apart, and an oven bakes them in batches of 3, or sooner when 2.5 seconds pass. The oven takes 4 seconds for a batch:

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together.yaml:batch"
    bake:
      # The batch closes with 3 members, or 2.5 seconds after its first member
      # name defaults to the task's name; tasks with the same name share one open batch
      batch: {name: oven_run, size: 3, timeout: 2.5}
      resource: oven  # one run of the oven serves the whole batch
      service_time: 4
      payload: {event_type: baked}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/serve_together.py:batch"
    # The batch closes with 3 members, or 2.5 seconds after its first member
    @app.task(
        batch={"size": 3, "timeout": 2.5},
        resource_id="oven",  # one run of the oven serves the whole batch
        service_time=4,
    )
    def bake(task_id):
        return {"event_type": "baked"}
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/serve_together_low_level.py:batch"
    def closes_by_size(batch):
        return len(batch["members"]) == SIZE

    def close(batch):
        if not batch["closed"].triggered:
            batch["closed"].succeed()
            open_batch.clear()

    def timer(batch):
        yield env.timeout(TIMEOUT)  # 2.5 seconds after the first member
        close(batch)

    def member(key, batch):
        batch["members"].append(key)
        if closes(batch):  # tested each time a member joins
            close(batch)
        yield batch["closed"]
        seen.append((env.now, key, "started"))  # every member, at the close
        if key == batch["members"][0]:
            # The first member runs the oven once for the whole batch
            with oven.request() as request:
                yield request
                yield env.timeout(SERVICE)
            batch["served"].succeed()
        yield batch["served"]
        seen.append((env.now, key, "baked"))  # every member goes on by itself
    ```

The Low-level form has no batch to call, so the script keeps a list of members and an event that closes it. `closes_by_size` is the test made each time a member joins. The first member runs the oven once, and every member waits for that run to end.

### Close a Batch by an Expression

Your own rule can close a batch. `close_when` is an expression that is read each time an order joins. It can use `batch.size`, how many are in it, and `batch.age`, how long the first one has waited.

**Add a `timeout` too.** The rule is read only when somebody joins. If nobody comes any more, the last batch waits for ever.

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together_close_when.yaml:close"
    # Close with 2 members once the first has waited 2 seconds, or at 5 members
    batch: {size: 5, close_when: batch.size >= 2 and batch.age >= 2}
    ```

=== "Builder"

    `@app.task(batch=...)` takes the same mapping as a dict: `batch={"size": 5, "close_when": "batch.size >= 2 and batch.age >= 2"}`.

=== "Low-level"

    ```python title="docs/snippets/guides/serve_together_low_level.py:close"
    def closes_by_expression(batch):
        """batch.size >= 2 and batch.age >= 2, or 5 members."""
        size = len(batch["members"])
        age = env.now - batch["since"]  # seconds since the first member joined
        return size == 5 or (size >= 2 and age >= 2)
    ```

    `member` calls this function each time a member joins, in place of `closes_by_size`, and the batch has no timer.

Run `python serve_together.py close_when`, or the Low-level script in the same way, to print these lines. `desflow run serve_together_close_when.yaml --stdout` prints the same batches as records:

```text
check: (3.0, 'orders-1', 'started')
check: (3.0, 'orders-2', 'started')
check: (3.0, 'orders-3', 'started')
check: (6.0, 'orders-4', 'started')
check: (6.0, 'orders-5', 'started')
check: (6.0, 'orders-6', 'started')
check: (7.0, 'orders-1', 'baked')
check: (7.0, 'orders-2', 'baked')
check: (7.0, 'orders-3', 'baked')
check: (11.0, 'orders-4', 'baked')
check: (11.0, 'orders-5', 'baked')
check: (11.0, 'orders-6', 'baked')
```

The third order joins at 3 seconds, when the first has waited 2, so the batch closes. The next closes at 6 in the same way. The seventh order joins a new batch at 7 and is never baked, because nobody comes after it.

### Publish `started` When the Service Starts

When does an order stop waiting: when its tray is full, or when the oven is free? By default `started` is published when the batch closes, even if the oven is still busy. With `started: service` it is published when the oven takes the batch, so the time before counts as waiting:

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together_started.yaml:started"
    # Publish started when the oven takes the batch, not when the batch closes
    batch: {size: 3, timeout: 2.5, started: service}
    ```

=== "Builder"

    `@app.task(batch=...)` takes the same key: `batch={"size": 3, "timeout": 2.5, "started": "service"}`.

=== "Low-level"

    Publish the record of each member after `yield request`, not at the close.

The second batch then starts at 7 seconds and not at 6, and the third at 11 and not at 9.5.

### Share a Batch Between Tasks

Bread and rolls can share a tray. Give the batches of both tasks the same `name`. Everything else about the two must be equal: `size`, `timeout`, `close_when`, `started`, `resource` and the service. If something differs, the file is refused when it loads, and the message names both tasks.

### Know What Happens to a Member

An order in a batch can still run out of patience or be interrupted, and it keeps its own payload and `next`:

- **It is interrupted before the batch closes:** it leaves the batch, and joins the next one at the back.
- **Its `patience` ends before the batch closes:** it leaves the batch. After that, patience no longer counts.
- **It fails:** only this order goes to its `on_fail`.

??? note "Rules for a batch"

    - One order of a closed batch asks for the resource for all of them, the **serving member**. It publishes `interrupted` when it is interrupted under `resume` or `restart`, and `resumed` when it gets the unit.
    - Any other member of a closed batch publishes `interrupted` and `resumed` at the same instant, and goes on waiting for the serving member.
    - An interrupt before the close publishes `interrupted` and no `resumed`. The wait counts the time spent in the batch.
    - Under `on_interrupt: abandon` a member leaves the batch, and `size` counts those who are left. If the serving member leaves, the next one serves, and the service starts again.
    - A serving member that balks at a full line leaves, the next one asks, and it balks too.
    - `batch.size` and `batch.age` work only in `close_when`.
    - A batch takes no `get`, `seize`, `open`, `cancel` or `decide`.

---

## Check the Result

The YAML file has the same model, and `desflow run serve_together.yaml --stdout` prints its records. The Builder script prints one short line for each: the time, the order and the status.

```bash
# With uv
uv run --no-project --with desflow serve_together.py
# With pip
pip install desflow
python serve_together.py
```

```text
check: (3.0, 'orders-1', 'started')
check: (3.0, 'orders-2', 'started')
check: (3.0, 'orders-3', 'started')
check: (6.0, 'orders-4', 'started')
check: (6.0, 'orders-5', 'started')
check: (6.0, 'orders-6', 'started')
check: (7.0, 'orders-1', 'baked')
check: (7.0, 'orders-2', 'baked')
check: (7.0, 'orders-3', 'baked')
check: (9.5, 'orders-7', 'started')
check: (11.0, 'orders-4', 'baked')
check: (11.0, 'orders-5', 'baked')
check: (11.0, 'orders-6', 'baked')
check: (15.0, 'orders-7', 'baked')
```

Three trays are baked:

- **Orders 1 to 3:** the tray is full at 3 seconds, and baked at 7.
- **Orders 4 to 6:** the tray is full at 6, but the oven is busy until 7. It is baked at 11.
- **Order 7:** it is alone. After 2.5 seconds it no longer waits for others, and is baked from 11 to 15.

`serve_together_low_level.py` prints the same rows, with whole numbers for some of the times.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/serve_together.yaml"
        # The Serve Entities Together guide: seven orders arrive 1 second apart, and an
        # oven bakes them in batches of 3, or sooner when 2.5 seconds pass. Run it with:
        # desflow run serve_together.yaml --stdout
        simulation: {sim_id: Bakery, factor: 0, random_seed: 42}

        resources:
          oven: {current_cap: 1}

        arrivals:
          orders: {dist: constant, value: 1, max_events: 7, spawn: bake}

        tasks:
          bake:
            # The batch closes with 3 members, or 2.5 seconds after its first member
            # name defaults to the task's name; tasks with the same name share one open batch
            batch: {name: oven_run, size: 3, timeout: 2.5}
            resource: oven  # one run of the oven serves the whole batch
            service_time: 4
            payload: {event_type: baked}

        run: {until: 30}
        ```

        ```yaml title="docs/snippets/yaml/serve_together_close_when.yaml"
        # The Serve Entities Together guide: the same oven, with a batch that closes by an
        # expression. Run it with: desflow run serve_together_close_when.yaml --stdout
        simulation: {sim_id: Bakery, factor: 0, random_seed: 42}

        resources:
          oven: {current_cap: 1}

        arrivals:
          orders: {dist: constant, value: 1, max_events: 7, spawn: bake}

        tasks:
          bake:
            # Close with 2 members once the first has waited 2 seconds, or at 5 members
            batch: {size: 5, close_when: batch.size >= 2 and batch.age >= 2}
            resource: oven
            service_time: 4
            payload: {event_type: baked}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/serve_together.py"
        """The Serve Entities Together guide, builder API: seven orders arrive 1 second apart,
        and an oven bakes them in batches of 3, or sooner when 2.5 seconds pass.

        `batch_records(blueprint)` returns the (time, key, status) of each `started` and `baked`
        record; with a path, it runs that blueprint, and without one, it builds the model, with
        a batch that closes by an expression when `close_when` is true.
        """

        import asyncio
        import queue
        import sys

        from desflow import SimulationContext


        class Capture:
            """An egress that keeps every event it receives."""

            def __init__(self):
                self.events = []

            async def run(self, egress_queue):
                try:
                    while True:
                        try:
                            batch = egress_queue.get_nowait()
                            self.events += [r for r in batch if r["stream_type"] == "event"]
                        except queue.Empty:
                            await asyncio.sleep(0.005)
                except asyncio.CancelledError:
                    pass


        def _app() -> SimulationContext:
            app = SimulationContext("Bakery", factor=0)
            app.add_resource("oven", current_cap=1)
            app.add_arrival("orders", "constant", value=1, max_events=7, spawn="bake")
            return app


        def build() -> SimulationContext:
            app = _app()

            # The batch closes with 3 members, or 2.5 seconds after its first member
            @app.task(
                batch={"size": 3, "timeout": 2.5},
                resource_id="oven",  # one run of the oven serves the whole batch
                service_time=4,
            )
            def bake(task_id):
                return {"event_type": "baked"}

            return app


        def build_close_when() -> SimulationContext:
            app = _app()

            # Close with 2 members once the first has waited 2 seconds, or at 5 members
            @app.task(
                batch={"size": 5, "close_when": "batch.size >= 2 and batch.age >= 2"},
                resource_id="oven",
                service_time=4,
            )
            def bake(task_id):
                return {"event_type": "baked"}

            return app


        def batch_records(blueprint: str = "", close_when: bool = False) -> list:
            if blueprint:
                app = SimulationContext.from_yaml(blueprint)
            else:
                app = build_close_when() if close_when else build()
            capture = Capture()
            app.add_egress(capture)
            app.run(until=30)
            return sorted(
                (e["sim_ts"], e["key"], e["value"].get("status", "baked"))
                for e in capture.events
                if e["value"].get("status", "baked") in ("started", "baked")
            )


        if __name__ == "__main__":
            for row in batch_records(close_when="close_when" in sys.argv[1:]):
                print("check:", row)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/serve_together_low_level.py"
        """The Serve Entities Together guide, low-level API: seven orders arrive 1 second apart,
        and an oven bakes them in batches of 3, or sooner when 2.5 seconds pass.

        SimPy has no batch, so a batch is a list of members and an event that closes it.
        `batch_records()` returns the (time, key, status) of each `started` and `baked` record,
        for a batch that closes by size and timeout, or by an expression when `close_when` is
        true.
        """

        import sys

        from simpy import Resource

        from desflow import DynamicRealtimeEnvironment

        SIZE = 3  # members that close a batch
        TIMEOUT = 2.5  # seconds after the first member that close it
        SERVICE = 4  # seconds the oven takes for a whole batch


        def batch_records(close_when: bool = False) -> list:
            env = DynamicRealtimeEnvironment(factor=0)
            oven = Resource(env, capacity=1)
            seen = []
            open_batch: list = []  # the batch that still takes members: none, or one

            def closes_by_size(batch):
                return len(batch["members"]) == SIZE

            def close(batch):
                if not batch["closed"].triggered:
                    batch["closed"].succeed()
                    open_batch.clear()

            def timer(batch):
                yield env.timeout(TIMEOUT)  # 2.5 seconds after the first member
                close(batch)

            def member(key, batch):
                batch["members"].append(key)
                if closes(batch):  # tested each time a member joins
                    close(batch)
                yield batch["closed"]
                seen.append((env.now, key, "started"))  # every member, at the close
                if key == batch["members"][0]:
                    # The first member runs the oven once for the whole batch
                    with oven.request() as request:
                        yield request
                        yield env.timeout(SERVICE)
                    batch["served"].succeed()
                yield batch["served"]
                seen.append((env.now, key, "baked"))  # every member goes on by itself


            def closes_by_expression(batch):
                """batch.size >= 2 and batch.age >= 2, or 5 members."""
                size = len(batch["members"])
                age = env.now - batch["since"]  # seconds since the first member joined
                return size == 5 or (size >= 2 and age >= 2)


            closes = closes_by_expression if close_when else closes_by_size

            def orders():
                for number in range(1, 8):
                    yield env.timeout(1)
                    if not open_batch:
                        batch = {
                            "members": [],
                            "since": env.now,
                            "closed": env.event(),
                            "served": env.event(),
                        }
                        open_batch.append(batch)
                        if not close_when:
                            env.process(timer(batch))
                    env.process(member(f"orders-{number}", open_batch[0]))

            env.process(orders())
            env.run(until=30)
            env.teardown()
            return sorted(seen)


        if __name__ == "__main__":
            for row in batch_records(close_when="close_when" in sys.argv[1:]):
                print("check:", row)
        ```
