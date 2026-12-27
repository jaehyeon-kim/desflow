# Failures and Errors

A parcel is damaged, a check does not pass, your own function raises an error. In a real shop somebody deals with it and the day goes on. This page shows how a task fails, who deals with it, and what happens when nobody does. Is it Kafka, a database or a file that fails? See [When a Sink Is Slow or Breaks](../live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks).

---

## Let a Task Fail

Three keys say what you need:

- `fail` is the condition. It is read after the work is done.
- `fail_reason` is why.
- `on_fail` is the task that deals with it. It reads the reason as `upstream.reason`.

An order that is packed after the cut-off is refunded. The second part shows that `on_fail` also catches a failure that comes from somewhere else, here from a child flow:

=== "YAML"

    ```yaml title="docs/snippets/yaml/failures.yaml:fail"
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

    ```yaml title="docs/snippets/yaml/failures.yaml:on-fail-alone"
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

    ```python title="docs/snippets/pages/shop_forms.py:fail"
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

    ```python title="docs/snippets/pages/shop_parts_low_level.py:fail"
    def pack(env):
        yield env.timeout(5)
        if env.now > 12:
            raise TaskFailed("pack", "after the cut-off")
        env.publish_event("orders", {"event_type": "packed"})

    def order(env):
        try:
            yield env.process(pack(env))
        except TaskFailed as failure:
            # What on_fail would start
            why = {"event_type": "refunded", "why": failure.reason}
            env.publish_event("orders", why)
    ```

`on_fail` catches everything that can go wrong in the task: its own `fail`, a wait that fails, an expression that cannot be worked out, and an exception in your function.

A failed task publishes a record with `"status": "failed"` and the reason, in place of its usual record. Its signal fails too, so the tasks that wait for it know. The [statistics](../results/statistics.md) count the failures of each task.

---

## When Nobody Handles It

Without `on_fail`, a failure **stops the run**. That is the default because a mistake in your model should not go unnoticed. A child flow first passes its failure to the task that waits for it, and only if nobody there deals with it does the run stop.

If you generate data, one broken order should not end the night's run. Choose `continue`:

=== "YAML"

    Under `run`:

    ```yaml title="docs/snippets/yaml/task_endings.yaml:unhandled"
    # stop, the default, raises a failure nobody handles to the caller of run();
    # continue defuses it and the run goes on
    on_unhandled_failure: continue
    ```

=== "Builder"

    Under `stop`, the failure reaches the caller of `run()` as an exception. `TaskFailed` names the task and the reason, and this prints `pack failed: after the cut-off`:

    ```python title="docs/snippets/pages/failures.py:task-failed"
    # Under stop, the first failure that no on_fail handles reaches the caller of run()
    try:
        shop().run(until=60, on_unhandled_failure="stop")
    except TaskFailed as failure:
        print(f"{failure.task} failed: {failure.reason}")
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:continue"
    # stop is the default; continue logs a failure nobody handles, and the run goes on
    env = DynamicRealtimeEnvironment(factor=0, on_unhandled_failure="continue")
    ```

`continue` writes the failure to the records and goes on with the other orders.

---

## Errors You Can Catch

[Errors to Catch](../../reference/api/index.md#errors-to-catch) lists all errors of desflow. One of them belongs to signals. A run that ends on a signal ([Start, End and Warm-up](../time-and-pacing/run-length.md#stop-early)) raises `SignalFailed` when that signal fails:

=== "YAML"

    `run.stop` names the signal. When the signal fails, `desflow run` reports the reason and exits with an error.

=== "Builder"

    This prints `closing failed: 5 boxes are missing`:

    ```python title="docs/snippets/pages/failures.py:signal-failed"
    # A run that stops on a signal raises the reason the signal failed with. The packing
    # failures are left to continue, so only the signal ends the run
    try:
        shop().run(until=60, on_unhandled_failure="continue", stop=Stop(signal="closing"))
    except SignalFailed as failure:
        print(f"{failure.signal} failed: {failure.reason}")
    ```

=== "Low-level"

    This prints `closing failed: 5 boxes are missing`:

    ```python title="docs/snippets/pages/shop_parts_low_level.py:stop-event"
    closing = env.event()

    def close(env):
        yield env.timeout(9)
        closing.fail(RuntimeError("5 boxes are missing"))

    env.process(close(env))
    try:
        env.run(until=closing)  # raises the exception the event failed with
    except RuntimeError as failure:
        print(f"closing failed: {failure}")
    ```
