# Serve in Batches

A **batch** serves several entities with one service, such as a van that takes twenty parcels. The entities wait for each other, are served together once, and go on alone. This page sets the size of a batch, its time limit and the rule that closes it.

---

## Before You Start

- [Hold Several Resources](../../user-guide/resources/several-resources.md#request-several-resources) describes how a task holds a resource and what its queue does.
- [Task Flow, Routing and Rework](../../user-guide/model-parts/task-flow.md) describes `next`, which each order in a batch keeps.

---

## Steps

### Group the Entities in a Batch

Give the task a `batch` with a `size` and a `timeout`. The orders that come to the task wait together. The batch **closes** when it is full, or when the first of them has waited for the `timeout`. Then the van drives once for all of them, and each order goes on to its own next task.

`size` can also be an expression, which is read when the first order joins. A size of 1 or less closes the batch at once.

Here seven orders arrive 1 second apart, and a van delivers them in batches of 3, or sooner when 2.5 seconds pass. A round takes 4 seconds. The times are this short only so that you can follow each step:

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together.yaml:batch"
    deliver:
      # The batch closes with 3 members, or 2.5 seconds after its first member
      # name defaults to the task's name; tasks with the same name share one open batch
      batch: {name: van_round, size: 3, timeout: 2.5}
      resource: van  # one round of the van serves the whole batch
      service_time: 4
      payload: {event_type: delivered}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/serve_together.py:batch"
    # The batch closes with 3 members, or 2.5 seconds after its first member
    @app.task(
        batch=Batch(size=3, timeout=2.5),
        resource_id="van",  # one round of the van serves the whole batch
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}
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
            # The first member takes the van once for the whole batch
            with van.request() as request:
                yield request
                yield env.timeout(SERVICE)
            batch["served"].succeed()
        yield batch["served"]
        seen.append((env.now, key, "delivered"))  # every member goes on by itself
    ```

The Low-level form has no batch to call, so the script keeps a list of members and an event that closes it. `closes_by_size` is the test made each time a member joins. The first member takes the van once, and every member waits for that round to end.

### Close a Batch by an Expression

`close_when` closes a batch by a rule of your own. It is an expression that is read each time an order joins. It can use `batch.size`, how many are in it, and `batch.age`, how long the first one has waited.

**Add a `timeout` too.** The rule is read only when an order joins, so without a timeout the last batch can wait for ever.

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together_close_when.yaml:close"
    # Close with 2 members once the first has waited 2 seconds, or at 5 members
    batch: {size: 5, close_when: batch.size >= 2 and batch.age >= 2}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/serve_together.py:close"
    # Close with 2 members once the first has waited 2 seconds, or at 5 members
    @app.task(
        batch=Batch(size=5, close_when="batch.size >= 2 and batch.age >= 2"),
        resource_id="van",
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}
    ```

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
check: (7.0, 'orders-1', 'delivered')
check: (7.0, 'orders-2', 'delivered')
check: (7.0, 'orders-3', 'delivered')
check: (11.0, 'orders-4', 'delivered')
check: (11.0, 'orders-5', 'delivered')
check: (11.0, 'orders-6', 'delivered')
```

The third order joins at 3 seconds, when the first has waited 2, so the batch closes. The next closes at 6 in the same way. The seventh order joins a new batch at 7 and is never delivered, because no order comes after it.

### Publish `started` When the Service Starts

The wait of an order can end when its batch closes or when the van takes it. By default `started` is published when the batch closes, even if the van is still away. With `started: service` it is published when the van takes the batch, so the time before counts as waiting:

=== "YAML"

    ```yaml title="docs/snippets/yaml/serve_together_started.yaml:started"
    # Publish started when the van takes the batch, not when the batch closes
    batch: {size: 3, timeout: 2.5, started: service}
    ```

=== "Builder"

    ```python title="docs/snippets/guides/serve_together.py:started"
    # Publish started when the van takes the batch, not when the batch closes
    @app.task(
        batch=Batch(size=3, timeout=2.5, started="service"),
        resource_id="van",
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}
    ```

=== "Low-level"

    This `member` takes the place of the one above:

    ```python title="docs/snippets/guides/serve_together_low_level.py:started"
    def member_started_with_service(key, batch):
        batch["members"].append(key)
        if closes(batch):
            close(batch)
        yield batch["closed"]
        if key == batch["members"][0]:
            with van.request() as request:
                yield request
                # Every member starts when the van takes the batch
                seen.extend((env.now, one, "started") for one in batch["members"])
                yield env.timeout(SERVICE)
            batch["served"].succeed()
        yield batch["served"]
        seen.append((env.now, key, "delivered"))
    ```

The second batch then starts at 7 seconds and not at 6, and the third at 11 and not at 9.5.

### Share a Batch Between Tasks

Standard and express parcels can share a van. Give the batches of both tasks the same `name`. Everything else about the two must be equal: `size`, `timeout`, `close_when`, `started`, `resource` and the service. If something differs, the file is refused when it loads, and the message names both tasks.

### State of a Batch Member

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
check: (7.0, 'orders-1', 'delivered')
check: (7.0, 'orders-2', 'delivered')
check: (7.0, 'orders-3', 'delivered')
check: (9.5, 'orders-7', 'started')
check: (11.0, 'orders-4', 'delivered')
check: (11.0, 'orders-5', 'delivered')
check: (11.0, 'orders-6', 'delivered')
check: (15.0, 'orders-7', 'delivered')
```

The van drives three times:

- **Orders 1 to 3:** the batch is full at 3 seconds, and delivered at 7.
- **Orders 4 to 6:** the batch is full at 6, but the van is away until 7. It is delivered at 11.
- **Order 7:** no other order joins. After 2.5 seconds the batch closes, and the van is out with it from 11 to 15.

`serve_together_low_level.py` prints the same rows, with whole numbers for some of the times.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/serve_together.yaml"
        # The batch guide: seven orders arrive 1 second apart, and a
        # van delivers them in batches of 3, or sooner when 2.5 seconds pass. Run it with:
        # desflow run serve_together.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          van: {current_cap: 1}

        arrivals:
          orders: {dist: constant, value: 1, max_events: 7, spawn: deliver}

        tasks:
          deliver:
            # The batch closes with 3 members, or 2.5 seconds after its first member
            # name defaults to the task's name; tasks with the same name share one open batch
            batch: {name: van_round, size: 3, timeout: 2.5}
            resource: van  # one round of the van serves the whole batch
            service_time: 4
            payload: {event_type: delivered}

        run: {until: 30}
        ```

        ```yaml title="docs/snippets/yaml/serve_together_close_when.yaml"
        # The batch guide: the same van, with a batch that closes by an
        # expression. Run it with: desflow run serve_together_close_when.yaml --stdout
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        resources:
          van: {current_cap: 1}

        arrivals:
          orders: {dist: constant, value: 1, max_events: 7, spawn: deliver}

        tasks:
          deliver:
            # Close with 2 members once the first has waited 2 seconds, or at 5 members
            batch: {size: 5, close_when: batch.size >= 2 and batch.age >= 2}
            resource: van
            service_time: 4
            payload: {event_type: delivered}

        run: {until: 30}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/serve_together.py"
        """The batch guide, builder API: seven orders arrive 1 second apart,
        and a van delivers them in batches of 3, or sooner when 2.5 seconds pass.

        `batch_records(blueprint)` returns the (time, key, status) of each `started` and `delivered`
        record; with a path, it runs that blueprint, and without one, it builds the model, with
        a batch that closes by an expression when `close_when` is true, or whose members start
        with the service when `started` is.
        """

        import asyncio
        import queue
        import sys

        from desflow import Batch, SimulationContext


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
            app = SimulationContext("Shop", factor=0)
            app.add_resource("van", current_cap=1)
            app.add_arrival("orders", "constant", value=1, max_events=7, spawn="deliver")
            return app


        def build() -> SimulationContext:
            app = _app()

            # The batch closes with 3 members, or 2.5 seconds after its first member
            @app.task(
                batch=Batch(size=3, timeout=2.5),
                resource_id="van",  # one round of the van serves the whole batch
                service_time=4,
            )
            def deliver(task_id):
                return {"event_type": "delivered"}

            return app


        def build_close_when() -> SimulationContext:
            app = _app()

            # Close with 2 members once the first has waited 2 seconds, or at 5 members
            @app.task(
                batch=Batch(size=5, close_when="batch.size >= 2 and batch.age >= 2"),
                resource_id="van",
                service_time=4,
            )
            def deliver(task_id):
                return {"event_type": "delivered"}

            return app


        def build_started() -> SimulationContext:
            app = _app()

            # Publish started when the van takes the batch, not when the batch closes
            @app.task(
                batch=Batch(size=3, timeout=2.5, started="service"),
                resource_id="van",
                service_time=4,
            )
            def deliver(task_id):
                return {"event_type": "delivered"}

            return app


        def batch_records(
            blueprint: str = "", close_when: bool = False, started: bool = False
        ) -> list:
            if blueprint:
                app = SimulationContext.from_yaml(blueprint)
            else:
                app = (
                    build_started()
                    if started
                    else build_close_when()
                    if close_when
                    else build()
                )
            capture = Capture()
            app.add_egress(capture)
            app.run(until=30)
            return sorted(
                (e["sim_ts"], e["key"], e["value"].get("status", "delivered"))
                for e in capture.events
                if e["value"].get("status", "delivered") in ("started", "delivered")
            )


        if __name__ == "__main__":
            for row in batch_records(close_when="close_when" in sys.argv[1:]):
                print("check:", row)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/serve_together_low_level.py"
        """The batch guide, low-level API: seven orders arrive 1 second apart,
        and a van delivers them in batches of 3, or sooner when 2.5 seconds pass.

        SimPy has no batch, so a batch is a list of members and an event that closes it.
        `batch_records()` returns the (time, key, status) of each `started` and `delivered` record,
        for a batch that closes by size and timeout, or by an expression when `close_when` is
        true. With `started`, its members start when the van takes the batch.
        """

        import sys

        from simpy import Resource

        from desflow import DynamicRealtimeEnvironment

        SIZE = 3  # members that close a batch
        TIMEOUT = 2.5  # seconds after the first member that close it
        SERVICE = 4  # seconds the van takes for a whole batch


        def batch_records(close_when: bool = False, started: bool = False) -> list:
            env = DynamicRealtimeEnvironment(factor=0)
            van = Resource(env, capacity=1)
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
                    # The first member takes the van once for the whole batch
                    with van.request() as request:
                        yield request
                        yield env.timeout(SERVICE)
                    batch["served"].succeed()
                yield batch["served"]
                seen.append((env.now, key, "delivered"))  # every member goes on by itself


            def closes_by_expression(batch):
                """batch.size >= 2 and batch.age >= 2, or 5 members."""
                size = len(batch["members"])
                age = env.now - batch["since"]  # seconds since the first member joined
                return size == 5 or (size >= 2 and age >= 2)


            def member_started_with_service(key, batch):
                batch["members"].append(key)
                if closes(batch):
                    close(batch)
                yield batch["closed"]
                if key == batch["members"][0]:
                    with van.request() as request:
                        yield request
                        # Every member starts when the van takes the batch
                        seen.extend((env.now, one, "started") for one in batch["members"])
                        yield env.timeout(SERVICE)
                    batch["served"].succeed()
                yield batch["served"]
                seen.append((env.now, key, "delivered"))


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
                    joins = member_started_with_service if started else member
                    env.process(joins(f"orders-{number}", open_batch[0]))

            env.process(orders())
            env.run(until=30)
            env.teardown()
            return sorted(seen)


        if __name__ == "__main__":
            for row in batch_records(close_when="close_when" in sys.argv[1:]):
                print("check:", row)
        ```

??? example "Count the trips that started"

    ```yaml title="docs/snippets/yaml/serve_together_started.yaml"
    # The batch guide, with started published when the van takes the
    # batch. Run it with: desflow run serve_together_started.yaml --stdout
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      van: {current_cap: 1}

    arrivals:
      orders: {dist: constant, value: 1, max_events: 7, spawn: deliver}

    tasks:
      deliver:
        # Publish started when the van takes the batch, not when the batch closes
        batch: {size: 3, timeout: 2.5, started: service}
        resource: van
        service_time: 4
        payload: {event_type: delivered}

    run: {until: 30}
    ```
