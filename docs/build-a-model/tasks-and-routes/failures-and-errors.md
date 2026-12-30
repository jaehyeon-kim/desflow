# Failures and Errors

A task can fail by a condition, by a wait that fails or by an exception in its function. This page covers how a task fails, how `on_fail` handles it, and what an unhandled failure does. For failures of Kafka, a database or a file, see [Backpressure and Failures](../../generate-and-send-data/write-records-out/choose-a-sink.md#backpressure-and-failures).

---

## Let a Task Fail

Three keys say what you need:

- `fail` is the condition. It is read after the work is done.
- `fail_reason` is why.
- `on_fail` is the task that handles it. It reads the reason as `upstream.reason`.

An order that is packed after the cut-off is refunded. The second part shows that `on_fail` also catches a failure that comes from somewhere else, here from a child flow:

=== "YAML"

    ```yaml title="docs/snippets/full/failures/late_orders.yaml:fail"
    pack:
      service: packing
      resource: packers
      # The task fails when this condition holds after its service
      fail: t > 12
      # The reason is text, a number or a generator
      fail_reason: after the cut-off
      # Where the order goes after a failure; it reads upstream.status and upstream.reason
      on_fail: refund
      payload: {event_type: packed}
    refund:
      payload:
        event_type: refunded
        why: {gen: expr, expr: upstream.reason}
    ```

    ```yaml title="docs/snippets/full/failures/late_orders.yaml:on-fail-alone"
    check:
      # The wait fails when the child flow fails; on_fail needs no fail condition
      wait: {task: inspect}
      on_fail: hold
      payload: {event_type: checked}
    inspect:
      service: packing
      fail: t > 12
      fail_reason: failed inspection
      payload: {event_type: inspected}
    hold:
      payload:
        event_type: held
        why: {gen: expr, expr: upstream.reason}
    ```

=== "Builder"

    ```python title="docs/snippets/full/failures/late_orders.py:fail"
    @app.task(
        service_id="packing",
        resource_id="packers",
        # The task fails when this holds after its service. A function of the task id and
        # the payload works too
        fail="t > 12",
        # The reason is text, a number or a generator
        fail_reason="after the cut-off",
        # Where the order goes after a failure
        on_fail="refund",
    )
    def pack(task_id):
        return {"event_type": "packed"}


    @app.task()
    def refund(task_id, upstream):
        return {"event_type": "refunded", "why": upstream.payload["reason"]}
    ```

    `fail` is an expression as in YAML, which can also read the order, as in `attr.gift == 1`, or a function of the task id and the payload. The Builder keeps an empty or 0 reason as YAML does.

=== "Low-level"

    A process catches the exception of the child it yields, as SimPy code does:

    ```python title="docs/snippets/full/failures/late_orders_low_level.py:fail"
    def pack(env, key):
        with packers.request() as request:
            yield request
            yield env.timeout(2)
        if env.now > 12:
            failed = {"status": "failed", "reason": "after the cut-off"}
            env.publish_event(key, failed)
            raise TaskFailed("pack", "after the cut-off")
        env.publish_event(key, {"event_type": "packed"})

    def order(env, key):
        try:
            yield env.process(pack(env, key))
        except TaskFailed as failure:
            # What on_fail would start
            why = {"event_type": "refunded", "why": failure.reason}
            env.publish_event(key, why)
    ```

`on_fail` catches everything that can go wrong in the task: its own `fail`, a wait that fails, an expression that cannot be worked out, and an exception in your function.

A failed task publishes a record with `"status": "failed"` and the reason, in place of its usual record. Its signal fails too, so the tasks that wait for it know. The [statistics](../../run-a-study/measure-one-run/built-in-statistics.md) count the failures of each task.

---

## Unhandled Failures

Without `on_fail`, a failure **stops the run**. That is the default because a mistake in your model should not go unnoticed. A child flow first passes its failure to the task that waits for it, and the run stops only when that task does not handle it.

When a run generates data, one failed order should not end it. Choose `continue`:

=== "YAML"

    Under `run`:

    ```yaml title="docs/snippets/full/failures/unhandled.yaml:unhandled"
    # stop, the default, raises a failure nobody handles to the caller of run();
    # continue defuses it and the run goes on
    on_unhandled_failure: continue
    ```

=== "Builder"

    Under `stop`, the failure reaches the caller of `run()` as an exception. `TaskFailed` names the task and the reason, and this prints `pack failed: after the cut-off`:

    ```python title="docs/snippets/full/failures/unhandled.py:task-failed"
    # Under stop, the first failure that no on_fail handles reaches the caller of run()
    try:
        shop().run(until=60, on_unhandled_failure="stop")
    except TaskFailed as failure:
        print(f"{failure.task} failed: {failure.reason}")
    ```

=== "Low-level"

    `on_unhandled_failure="continue"` of the environment covers only a signal that fails. A process that fails stops the run, as in SimPy, unless a callback of the process defuses the failure:

    ```python title="docs/snippets/full/failures/unhandled_low_level.py:continue"
    def go_on(process):
        """A callback of the process: a failure that nobody handles does not stop the run."""
        if not process.ok:
            print(f"not handled: {process.value}")
            process.defused = True
    ```

In YAML and the Builder, `continue` writes the failure to the records and goes on with the other orders.

---

## Error Classes

[Errors to Catch](../../reference/api/index.md#errors-to-catch) lists all errors of desflow. One of them belongs to signals. A run that ends on a signal ([Start, End and Warm-up](../time-and-run-control/start-end-and-warm-up.md#stop-early)) raises `SignalFailed` when that signal fails:

=== "YAML"

    `run.stop` names the signal. When the signal fails, `desflow run` reports the reason and exits with an error.

=== "Builder"

    This prints `closing failed: 5 boxes are missing`:

    ```python title="docs/snippets/full/failures/unhandled.py:signal-failed"
    # A run that stops on a signal raises the reason the signal failed with. The packing
    # failures are left to continue, so only the signal ends the run
    try:
        shop().run(until=60, on_unhandled_failure="continue", stop=Stop(signal="closing"))
    except SignalFailed as failure:
        print(f"{failure.signal} failed: {failure.reason}")
    ```

=== "Low-level"

    This prints `closing failed: 5 boxes are missing`:

    ```python title="docs/snippets/full/failures/unhandled_low_level.py:stop-event"
    closing = env.event()

    def close(env):
        yield env.timeout(30)
        closing.fail(RuntimeError("5 boxes are missing"))

    env.process(close(env))
    try:
        env.run(until=closing)  # raises the exception the event failed with
    except RuntimeError as failure:
        print(f"closing failed: {failure}")
    ```

---

## Full Files

??? example "Let a Task Fail"

    === "YAML"

        ```yaml title="docs/snippets/full/failures/late_orders.yaml"
        # Let a Task Fail: an order packed after 12 seconds is refunded, and a check whose
        # inspection fails is held.
        # Run it with: desflow run late_orders.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 2 s}

        arrivals:
          # An order every 5 s and a checked order every 7 s
          orders: {dist: constant, value: 5 s, spawn: pack}
          checks: {dist: constant, value: 7 s, spawn: check}

        tasks:
          pack:
            service: packing
            resource: packers
            # The task fails when this condition holds after its service
            fail: t > 12
            # The reason is text, a number or a generator
            fail_reason: after the cut-off
            # Where the order goes after a failure; it reads upstream.status and upstream.reason
            on_fail: refund
            payload: {event_type: packed}
          refund:
            payload:
              event_type: refunded
              why: {gen: expr, expr: upstream.reason}
          check:
            # The wait fails when the child flow fails; on_fail needs no fail condition
            wait: {task: inspect}
            on_fail: hold
            payload: {event_type: checked}
          inspect:
            service: packing
            fail: t > 12
            fail_reason: failed inspection
            payload: {event_type: inspected}
          hold:
            payload:
              event_type: held
              why: {gen: expr, expr: upstream.reason}

        run: {until: 40 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/failures/late_orders.py"
        """Let a Task Fail: an order packed after 12 seconds is refunded, and a check whose
        inspection fails is held.

        Run it with: python late_orders.py
        """

        from desflow import ConsoleEgress, SimulationContext, Wait

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress(format="json"))
            .add_resource("packers", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=2)
            # An order every 5 s and a checked order every 7 s
            .add_arrival("orders", dist="constant", value=5, spawn="pack")
            .add_arrival("checks", dist="constant", value=7, spawn="check")
        )


        @app.task(
            service_id="packing",
            resource_id="packers",
            # The task fails when this holds after its service. A function of the task id and
            # the payload works too
            fail="t > 12",
            # The reason is text, a number or a generator
            fail_reason="after the cut-off",
            # Where the order goes after a failure
            on_fail="refund",
        )
        def pack(task_id):
            return {"event_type": "packed"}


        @app.task()
        def refund(task_id, upstream):
            return {"event_type": "refunded", "why": upstream.payload["reason"]}


        # The wait fails when the child flow fails; on_fail needs no fail condition
        @app.task(wait=Wait(task="inspect"), on_fail="hold")
        def check(task_id):
            return {"event_type": "checked"}


        @app.task(service_id="packing", fail="t > 12", fail_reason="failed inspection")
        def inspect(task_id):
            return {"event_type": "inspected"}


        @app.task()
        def hold(task_id, upstream):
            return {"event_type": "held", "why": upstream.payload["reason"]}


        if __name__ == "__main__":
            app.run(until="40 s")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/failures/late_orders_low_level.py"
        """Let a Task Fail: an order packed after 12 seconds is refunded, and a check whose
        inspection fails is held.

        Run it with: python late_orders_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
            TaskFailed,
        )

        PARAMS = SimParameter(
            sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=1)}
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")

            def pack(env, key):
                with packers.request() as request:
                    yield request
                    yield env.timeout(2)
                if env.now > 12:
                    failed = {"status": "failed", "reason": "after the cut-off"}
                    env.publish_event(key, failed)
                    raise TaskFailed("pack", "after the cut-off")
                env.publish_event(key, {"event_type": "packed"})

            def order(env, key):
                try:
                    yield env.process(pack(env, key))
                except TaskFailed as failure:
                    # What on_fail would start
                    why = {"event_type": "refunded", "why": failure.reason}
                    env.publish_event(key, why)


            def inspect(env, key):
                yield env.timeout(2)
                if env.now > 12:
                    failed = {"status": "failed", "reason": "failed inspection"}
                    env.publish_event(key, failed)
                    raise TaskFailed("inspect", "failed inspection")
                env.publish_event(key, {"event_type": "inspected"})

            def check(env, key):
                try:
                    yield env.process(inspect(env, key))
                except TaskFailed as failure:
                    failed = {"status": "failed", "reason": failure.reason}
                    env.publish_event(key, failed)
                    env.publish_event(key, {"event_type": "held", "why": failure.reason})
                else:
                    env.publish_event(key, {"event_type": "checked"})

            def every(env, seconds, task, name):
                for number in itertools.count(1):
                    yield env.timeout(seconds)
                    env.process(task(env, f"{name}-{number}"))

            env.process(every(env, 5, order, "orders"))
            env.process(every(env, 7, check, "checks"))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="40 s")
        ```

??? example "Unhandled Failures"

    === "YAML"

        ```yaml title="docs/snippets/full/failures/unhandled.yaml"
        # When Nobody Handles It: orders packed after 12 seconds fail, and no on_fail handles
        # them. The run goes on until the closing signal, which fails too, so the command ends
        # with the error "5 boxes are missing".
        # Run it with: desflow run unhandled.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 2 s}

        signals:
          closing: {once: true}

        arrivals:
          orders: {dist: constant, value: 5 s, spawn: pack}
          closer: {dist: constant, value: 30 s, spawn: close}

        tasks:
          pack:
            service: packing
            resource: packers
            fail: t > 12
            fail_reason: after the cut-off
            payload: {event_type: packed}
          close:
            signal: closing
            fail: "True"
            fail_reason: 5 boxes are missing
            payload: {event_type: closed}

        run:
          until: 1 min
          stop: {signal: closing}
          # stop, the default, raises a failure nobody handles to the caller of run();
          # continue defuses it and the run goes on
          on_unhandled_failure: continue
        ```

    === "Builder"

        ```python title="docs/snippets/full/failures/unhandled.py"
        """When Nobody Handles It: orders packed after 12 seconds fail, and no on_fail handles
        them. The first run stops at the first failure. The second goes on until the closing
        signal, which fails too.

        Run it with: python unhandled.py
        """

        from desflow import SignalFailed, SimulationContext, Stop, TaskFailed


        def shop() -> SimulationContext:
            """Orders every 5 seconds, and a closing at 30 seconds that always fails."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_resource("packers", current_cap=1, max_cap=1)
                .add_service("packing", dist="constant", value=2)
                .add_arrival("orders", dist="constant", value=5, spawn="pack")
                .add_arrival("closer", dist="constant", value=30, spawn="close")
                .add_signal("closing", once=True)
            )

            @app.task(
                service_id="packing",
                resource_id="packers",
                fail="t > 12",
                fail_reason="after the cut-off",
            )
            def pack(task_id):
                return {"event_type": "packed"}

            @app.task(signal="closing", fail="True", fail_reason="5 boxes are missing")
            def close(task_id):
                return {"event_type": "closed"}

            return app


        # Under stop, the first failure that no on_fail handles reaches the caller of run()
        try:
            shop().run(until=60, on_unhandled_failure="stop")
        except TaskFailed as failure:
            print(f"{failure.task} failed: {failure.reason}")

        # A run that stops on a signal raises the reason the signal failed with. The packing
        # failures are left to continue, so only the signal ends the run
        try:
            shop().run(until=60, on_unhandled_failure="continue", stop=Stop(signal="closing"))
        except SignalFailed as failure:
            print(f"{failure.signal} failed: {failure.reason}")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/failures/unhandled_low_level.py"
        """When Nobody Handles It: orders packed after 12 seconds fail, and nobody catches the
        failure. The first run stops at the first failure. The second goes on until the closing
        event, which fails too.

        Run it with: python unhandled_low_level.py
        """

        from desflow import DynamicRealtimeEnvironment, TaskFailed


        def pack(env):
            yield env.timeout(2)
            if env.now > 12:
                raise TaskFailed("pack", "after the cut-off")


        def orders(env, when_done=()):
            """An order every 5 seconds. The functions of when_done run when its packing ends."""
            while True:
                yield env.timeout(5)
                packing = env.process(pack(env))
                packing.callbacks.extend(when_done)


        def stop_at_first_failure():
            env = DynamicRealtimeEnvironment(factor=0)
            env.process(orders(env))
            try:
                env.run(until=60)
            except TaskFailed as failure:
                print(f"{failure.task} failed: {failure.reason}")
            env.teardown()


        def go_on(process):
            """A callback of the process: a failure that nobody handles does not stop the run."""
            if not process.ok:
                print(f"not handled: {process.value}")
                process.defused = True


        def stop_at_closing():
            env = DynamicRealtimeEnvironment(factor=0)
            env.process(orders(env, when_done=[go_on]))

            closing = env.event()

            def close(env):
                yield env.timeout(30)
                closing.fail(RuntimeError("5 boxes are missing"))

            env.process(close(env))
            try:
                env.run(until=closing)  # raises the exception the event failed with
            except RuntimeError as failure:
                print(f"closing failed: {failure}")
            env.teardown()


        if __name__ == "__main__":
            stop_at_first_failure()
            stop_at_closing()
        ```
