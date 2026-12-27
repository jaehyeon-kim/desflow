# Tasks

A **task** is what one order does. Packing is a task: the order waits for a packer, the packer works for a while, and a record says that the order is packed. This page shows how to write one, and what to do when a customer gives up or the work is interrupted.

---

## A Task

Name how long the work takes (`service`), who or what is needed for it (`resource`), and what the record says at the end (`payload`):

=== "YAML"

    ```yaml title="docs/snippets/yaml/tasks.yaml:task"
    tasks:
      pack_order:
        service: packing  # how long the work takes
        resource: packers  # what it holds while it works
        payload: {event_type: order_packed}  # the finished event's value
        next: print_label  # the task that follows; Task Flow has the other forms
      return_logged:
        # No service and no resource: publishes its payload at once
        payload: {event_type: return_logged}
    ```

    A `payload` mapping may hold generated fields. This task adds a `delivery` to the finished event, standard for nine orders in ten and express for the tenth:

    ```yaml title="docs/snippets/yaml/tasks.yaml:payload-mapping"
    # A payload with generated fields: nine orders in ten are standard, one is express
    pack_with_delivery:
      service: packing
      resource: packers
      payload:
        event_type: order_packed
        delivery:
          gen: weighted
          options: {standard: 0.9, express: 0.1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/tasks.py:builder-task"
    @app.task(service_id="packing", resource_id="packers", next="print_label")
    def pack_order(task_id: int):
        # Runs when the order gets a packer, before the packing time.
        # The returned dict is the finished event's value.
        return {"event_type": "order_packed"}


    @app.task()  # no service and no resource: publishes at once
    def return_logged(task_id: int):
        return {"event_type": "return_logged"}
    ```

    The function is called with the task id and whatever the caller passes. It also receives `entity`, `upstream`, `item` and `context` by keyword when it declares a parameter of that name: the entity, what the previous task handed on, what a store `get` took, and the running simulation. A function that declares none of them is called without them.

    A function that returns a `Template` gives the same generated fields as the YAML tab:

    ```python title="docs/snippets/pages/tasks.py:builder-payload-mapping"
    # A payload with generated fields: nine orders in ten are standard, one is express
    delivery = Template(
        {
            "event_type": "order_packed",
            "delivery": {"gen": "weighted", "options": {"standard": 0.9, "express": 0.1}},
        },
        name="tasks.pack_with_delivery",
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack_with_delivery(task_id: int):
        return delivery
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/tasks.py:low-level-task"
    def pack_order_process(env, sampler, packers, key, task_id, label_ids):
        """What @app.task does, by hand."""
        path_id = "Shop.service.packing"

        def publish(value):
            env.publish_event(key, value, task="pack_order", instance=task_id)

        publish(
            {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
        )
        with packers.request() as request:
            yield request
            publish(
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "started",
                }
            )
            payload = {"event_type": "order_packed"}
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish(payload)
        # next: print_label, a new instance for the same order
        yield from print_label_process(env, sampler, key, next(label_ids))
    ```

    This is ordinary SimPy: `packers.request()` waits for a unit, `env.timeout` waits the service time, and leaving the `with` block releases the unit. The `env.publish_event` call at each step produces the records.

desflow does the rest: the order joins the queue, gets a packer, keeps it for the packing time and gives it back. `return_logged` has no service and no resource. It takes no time and only writes a record.

---

## A Timed Step

Some work takes time but nobody has to be free for it, such as a label that prints or paint that dries. Give a `service` and no `resource`. Nobody waits, however many orders there are:

=== "YAML"

    ```yaml title="docs/snippets/yaml/tasks.yaml:timed-step"
    print_label:
      # A service and no resource: a timed step that starts at once
      service: labelling
      payload: {event_type: label_printed}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/tasks.py:builder-timed-step"
    @app.task(service_id="labelling")  # a service and no resource: starts at once
    def print_label(task_id: int):
        return {"event_type": "label_printed"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/tasks.py:low-level-timed-step"
    def print_label_process(env, sampler, key, task_id):
        """A timed step: started at once, with no queued event."""
        path_id = "Shop.service.labelling"

        def publish(value):
            env.publish_event(key, value, task="print_label", instance=task_id)

        publish(
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "labelling",
                "status": "started",
            }
        )
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        publish({"event_type": "label_printed"})
    ```

---

## Arrivals Start Tasks

A task runs when something starts it. For the first task of an order, that is an arrival with `spawn`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/tasks.yaml:arrival"
    arrivals:
      # Each arrival spawns one pack_order, and one return_logged
      # An order every 5 s on average (rate 0.2)
      orders: {dist: exponential, rate: 0.2, spawn: pack_order}
      # A return every 10 s on average (rate 0.1)
      returns: {dist: exponential, rate: 0.1, spawn: return_logged}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/tasks.py:builder-arrival"
    # Each arrival starts one pack_order
    # An order every 5 s on average (rate 0.2)
    app.add_arrival("orders", dist="exponential", rate=0.2, spawn="pack_order")
    ```

    When starting one task is not enough, for example because the task depends on the order, write the loop yourself. This one does what `spawn="return_logged"` does. Pass the new entity to the task with `entity=`, so that its records keep its key:

    ```python title="docs/snippets/pages/tasks.py:builder-arrival-loop"
    # A return every 10 s on average (rate 0.1)
    app.add_arrival("returns", dist="exponential", rate=0.1)


    @app.arrival_loop("returns")
    def returns(context: SimulationContext):
        while True:
            # Draws the next gap, waits for it, and returns the new entity, keyed returns-1, ...
            parcel = yield context.wait_for_arrival("returns")
            task_id = context.next_instance("return_logged")  # the task's one counter
            context.spawn(return_logged(task_id, entity=parcel))  # the loop goes on at once
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/tasks.py:low-level-arrival"
    def orders_process(env, sampler, packers):
        """What an arrival with spawn does, by hand."""
        gap = env.registry.get_config("Shop.arrival.orders")
        label_ids = itertools.count()
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            key = f"orders-{task_id + 1}"
            env.process(pack_order_process(env, sampler, packers, key, task_id, label_ids))
            task_id += 1
    ```

    In the low-level API every loop is started once, before the run:

    ```python title="docs/snippets/pages/tasks.py:low-level-start"
    env.process(orders_process(env, sampler, packers))  # start each loop once
    env.process(breaks_process(env, "packers", every=50, duration=5))
    ```

The first order gets the key `orders-1`, the next `orders-2`. [Task Flow, Routing and Rework](../model-parts/task-flow.md) shows how one task starts the next.

---

## Records of a Task

Here is the first order, packed and then labelled:

<!-- records: task-events -->
```text
[EVT] {'sim_ts': 1.6063438520913942, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'queued'}}
[EVT] {'sim_ts': 1.6063438520913942, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'path_id': 'Shop.service.packing', 'sim_id': 'Shop', 'service': 'packing', 'status': 'started'}}
[EVT] {'sim_ts': 5.58163205023515, 'timestamp': '...', 'key': 'orders-1', 'task': 'pack_order', 'instance': 0, 'value': {'event_type': 'order_packed'}}
[EVT] {'sim_ts': 5.58163205023515, 'timestamp': '...', 'key': 'orders-1', 'task': 'print_label', 'instance': 0, 'value': {'path_id': 'Shop.service.labelling', 'sim_id': 'Shop', 'service': 'labelling', 'status': 'started'}}
[EVT] {'sim_ts': 7.58163205023515, 'timestamp': '...', 'key': 'orders-1', 'task': 'print_label', 'instance': 0, 'value': {'event_type': 'label_printed'}}
```

Packing writes three records: `queued` when the order joins the queue, `started` when a packer takes it, and your payload at the end. The time between the first two is the waiting time. The label had nobody to wait for, so it has no `queued`.

`key` is the order, `task` is the task, and `instance` counts the runs of the task from 0. [Record Fields and Telemetry](../../reference/records-and-telemetry.md) describes every field.

---

## Leave the Line

Customers do not wait for ever. Some give up after a while (**reneging**), and some see the long queue and do not join it (**balking**):

- `patience: 8 s` is how long the order waits. Then it leaves the queue.
- `balk` is a condition. When it is true, the order does not join.
- `on_renege` and `on_balk` name the task for those who left. Without them the order is gone.

[Customers Who Leave a Queue](../../how-to/modelling/reneging-and-balking.md) shows both in all three forms, with a follow-up task for those who left. A queue with a [`queue_limit`](../resources/units-and-queues.md#queue-limit) also turns orders away when it is full. Patience ends when the work starts: nobody leaves while being packed.

---

## Interrupts

A machine breaks down, or a more urgent order takes the packer. What happens to the work that was half done? `on_interrupt` decides:

| Value | What the task does |
|---|---|
| `resume` | it goes on with the time that was left. This is the default |
| `restart` | it starts again with a new time |
| `abandon` | it gives everything back and stops. `on_interrupt_next` can name another task for the order |

With `resume` and `restart`, a task that still has its packer goes on at once. A task that lost its packer, or still waited for one, asks again at the back of the line. You can name a task to run first, with `on_interrupt_run`: repair the printer, then go on with the label.

In this model, a gift that loses its packer is packed by hand, and a printer that jams is repaired:

=== "YAML"

    ```yaml title="docs/snippets/yaml/task_options.yaml:abandon"
    pack_gift:
      service: packing
      resource: packers
      priority: 1
      # A gift that loses its packer gives it up and is packed by hand instead
      on_interrupt: abandon
      on_interrupt_next: pack_by_hand
      payload: {event_type: gift_packed}
    pack_by_hand:
      service: packing
      payload: {event_type: packed_by_hand}
    ```

    ```yaml title="docs/snippets/yaml/task_options.yaml:run"
    print_label:
      service: labelling
      # After an interrupt, retool runs as a child flow of the same entity, and then
      # the label goes on with the time it had left
      on_interrupt: resume
      on_interrupt_run: retool
      payload: {event_type: label_printed}
    retool:
      service: repairing
      payload:
        event_type: retooled
        left: {gen: expr, expr: cause.left}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/task_options.py:abandon"
    @app.task(
        service_id="packing",
        resource_id="packers",
        priority=1,
        # A gift that loses its packer gives it up and is packed by hand instead
        on_interrupt="abandon",
        on_interrupt_next="pack_by_hand",
    )
    def pack_gift(task_id):
        return {"event_type": "gift_packed"}


    @app.task(service_id="packing")
    def pack_by_hand(task_id):
        return {"event_type": "packed_by_hand"}
    ```

    ```python title="docs/snippets/pages/task_options.py:run"
    @app.task(
        service_id="labelling",
        # After an interrupt, retool runs as a child flow of the same entity, and then
        # the label goes on with the time it had left
        on_interrupt="resume",
        on_interrupt_run="retool",
    )
    def print_label(task_id):
        return {"event_type": "label_printed"}


    retooled = Template(
        {"event_type": "retooled", "left": {"gen": "expr", "expr": "cause.left"}},
        name="tasks.retool",
    )


    @app.task(service_id="repairing")
    def retool(task_id):
        return retooled
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/shop_parts_low_level.py:abandon"
    def pack_gift(env, key):
        try:
            with packers.request(priority=1) as request:
                yield request
                yield env.timeout(6)
            env.publish_event(key, {"event_type": "gift_packed"})
        except simpy.Interrupt as interrupt:
            # Another order took the packer, so the gift is packed by hand instead
            assert isinstance(interrupt.cause, Preempted)
            yield env.timeout(6)
            env.publish_event(key, {"event_type": "packed_by_hand"})
    ```

    ```python title="docs/snippets/pages/shop_parts_low_level.py:resume"
    def print_label(env, key):
        left = 5.0
        while left > 0:
            start = env.now
            try:
                yield env.timeout(left)
                left = 0
            except simpy.Interrupt:
                left -= env.now - start
                yield env.process(retool(env, key))  # then the time it had left
        env.publish_event(key, {"event_type": "label_printed"})

    def retool(env, key):
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "retooled"})
    ```

    A process whose interrupted request still waits, or that wants its unit back, asks again: [Interruptions](../../learn/shop-logic/interruptions.md) shows the loop. [Priority and Urgent Orders](../resources/priority-and-preemption.md) says what takes a unit.

The other task can read why the work stopped, as `cause.<name>`. `cause.left` is the time that was left. After a more urgent order took the packer, there are also `by`, `usage_since` and `resource`, and after an [`interrupt`](actions-on-events.md#stop-other-work) there is `value`.

- `on_interrupt_run` does not work together with a `resource`, or with a `request` in a `wait`.

---

## Task Keys

Everything a task can do, and where to read about it. [YAML Keys](../../reference/yaml-keys.md) has the type of each key:

| Keys | What they set | Described in |
|---|---|---|
| `service`, `service_time`, `resource` | how long the work takes, and the resource it holds | [A Task](#a-task) and [Units and Queues](../resources/units-and-queues.md) |
| `priority`, `preempt` | the task's place in a resource's line, and whether it may take a unit | [Priority and Urgent Orders](../resources/priority-and-preemption.md) |
| `keep`, `seize`, `release` | holding a unit across tasks, or from one step to another | [Hold Several Resources](../resources/several-resources.md) |
| `patience`, `balk`, `on_renege`, `on_balk` | leaving the line | [Leave the Line](#leave-the-line) |
| `on_interrupt`, `on_interrupt_next`, `on_interrupt_run` | what the task does when it is interrupted | [Interrupts](#interrupts) |
| `interrupt`, `subscribe`, `listen` | interrupting other tasks, being told when a flow ends, and acting on a signal without waiting | [Actions on Events](actions-on-events.md) |
| `payload`, `id_field`, `item_field`, `attributes` | the value of the finished event | [A Task](#a-task) and [Values and Records](../model-parts/values-and-records.md#give-a-record-its-own-key) |
| `key`, `key_field` | the key of the task's records | [Values and Records](../model-parts/values-and-records.md#give-a-record-its-own-key) |
| `next`, `set`, `set_args`, `activate`, `deactivate` | where the entity goes next and what it carries | [Task Flow, Routing and Rework](../model-parts/task-flow.md) |
| `vars`, `vars_once`, `on_start`, `finish_vars`, `history` | values drawn for the task, and the rows it keeps | [Values and Records](../model-parts/values-and-records.md#draw-a-value-once-and-use-it-again) |
| `get`, `put` | taking from and adding to a store or container | [Stock: Stores and Containers](../model-parts/stores-and-containers.md) |
| `wait` | waiting for time, a condition, a signal or other work | [Signals and Waiting](signals-and-waiting.md) |
| `open`, `cancel`, `resume` | naming a request, taking it back, and waking a parked task | [Advanced Waiting](advanced-waiting.md) |
| `signal`, `spawn`, `on` | what happens when the task ends | [Signals and Waiting](signals-and-waiting.md) and [Actions on Events](actions-on-events.md) |
| `fail`, `fail_reason`, `on_fail` | when a task fails and where it goes | [Failures and Errors](failures.md) |
| `batch` | serving several entities with one run of the service | [Serve in Batches](../../how-to/modelling/serve-entities-together.md) |

---

## What a Task Does Step by Step

You need this list only when the exact order matters, for example because a payload reads the stock:

![pack_order in three steps. queued: orders-1 joins the packers queue, and the record has status queued. started: it gets a packer and the function returns the payload, and the record has status started. finished: after the packing time the payload is published and the packer released](../../assets/diagrams/task-life.png)

| Step | What happens | Record |
|---|---|---|
| Arrives | `balk` is read. If it is true, the task ends here | `balked`, or `queued` if there is anything to wait for |
| Waits | the patience starts. `open`, `listen`, `cancel` and `seize` act, then the `wait` | |
| Joins a batch | with `batch`, it waits for the others | |
| Takes its units | first the resource, then the `get` | `started` |
| Is served | a Python function runs and gives its payload, then the service time passes | |
| Ends | the `put`, then the `fail` condition | your payload, or `failed` |
| Acts | the resource is free again. Then `signal`, `interrupt`, `set`, `set_args` and `release` act | |
| Goes on | the next task is chosen, by `next`, `on_fail`, `on_renege` or `on_balk`. Then the `on` actions run, and the next task starts | |

**When is the payload made?** A payload written in YAML, or as a `Template`, is filled after the service time, so it shows the shop at the end of the packing. A Python function runs before the service time, so a dict that it returns shows the shop at the start.

**A unit that you took with `seize` stays taken** until a `release`, also after the order is done.

**Two resources, two orders.** When one task takes A and then B, and another takes B and then A, each can wait for the other for ever. desflow warns about it. [Hold Several Resources](../resources/several-resources.md#always-take-them-in-the-same-order) explains why.
