# Several Resources

Wrapping a gift needs a picker **and** a bench. An operation needs a surgeon and a room. This page shows how one task takes several resources, and how an order keeps one from step to step.

---

## Take Two at Once, or Hand One On

- `resource: [picker, bench]` takes both. The work starts when the order has the two, and both are free again at the end.
- `keep: [picker]` hands the picker to the next task. That task gives the picker back when its own work starts.

=== "YAML"

    ```yaml title="examples/yaml/competing_resources.yaml:tasks"
    tasks:
      pick:
        service: picking
        resource: picker
        # The picker stays with the order until pack has started.
        keep: [picker]
        payload: {event_type: order_picked}
        next: pack
      pack:
        service: packing
        resource: bench
        payload: {event_type: order_packed}
      wrap:
        service: wrapping
        # Holds the picker, then the bench too: acquired in this order.
        resource: [picker, bench]
        payload: {event_type: gift_wrapped}
    ```

=== "Builder"

    ```python title="examples/builder/competing_resources_example.py:tasks"
    # The picker stays with the order until pack has started
    @app.task(service_id="picking", resource_id="picker", keep=["picker"], next="pack")
    def pick(task_id, context):
        return {"event_type": "order_picked"}


    @app.task(service_id="packing", resource_id="bench")
    def pack(task_id, context):
        return {"event_type": "order_packed"}


    # Holds the picker, then the bench too: acquired in this order
    @app.task(service_id="wrapping", resource_id=["picker", "bench"])
    def wrap(task_id, context):
        return {"event_type": "gift_wrapped"}
    ```

=== "Low-level"

    ```python title="examples/low-level/competing_resources_example.py:tasks"
    def pick(shop, key):
        """Picks an order and keeps the picker for pack, which gives it back."""
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "pick", "picking")
        stats.flow_started("orders")  # the order enters the shop
        status("queued")
        stats.task_queued("pick", task_id)
        picker = shop.picker.request()
        yield picker
        status("started")
        stats.task_started("pick", task_id)
        yield env.timeout(duration())
        publish({"event_type": "order_picked"})
        stats.task_finished("pick", task_id)
        yield from pack(shop, key, picker)


    def pack(shop, key, picker):
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "pack", "packing")
        status("queued")
        stats.task_queued("pack", task_id)
        with shop.bench.request() as bench:
            yield bench
            status("started")
            stats.task_started("pack", task_id)
            shop.picker.release(picker)  # the order is on the bench
            yield env.timeout(duration())
            publish({"event_type": "order_packed"})
            stats.task_finished("pack", task_id)
        stats.flow_finished("orders")


    def wrap(shop, key):
        """Holds the picker, then the bench too: acquired in this order."""
        env, stats = shop.env, shop.env.stats
        task_id, publish, status, duration = shop.step(key, "wrap", "wrapping")
        stats.flow_started("gifts")
        status("queued")
        stats.task_queued("wrap", task_id)
        with shop.picker.request() as picker:
            yield picker
            with shop.bench.request() as bench:
                yield bench
                status("started")
                stats.task_started("wrap", task_id)
                yield env.timeout(duration())
                publish({"event_type": "gift_wrapped"})
                stats.task_finished("wrap", task_id)
        stats.flow_finished("gifts")
    ```

    In the low-level API several resources are nested requests, and a handoff is a request released by the next process.

**An order holds the first while it waits for the second.** The picker stands beside a gift and does nothing until a bench is free. That costs capacity, and it is easy to overlook. [Competing Resources](../../learn/shop-logic/competing-resources.md) measures how much.

If the order gives up or its flow ends, everything it holds is given back. `patience` covers the wait for both.

---

## Hold a Unit Between Steps

Sometimes an order keeps something for longer than one step, such as a hospital bed. `seize` takes it, and `release` gives it back, some tasks later:

=== "YAML"

    ```yaml title="docs/snippets/yaml/seize_release.yaml:seize"
    tasks:
      pick:
        service: picking
        # Asks for the picker now, with priority 1 and without taking the unit from
        # another order, and keeps it across the next task
        seize: {resource: picker, priority: 1, preempt: false}
        payload: {event_type: order_picked}
        next: pack
      pack:
        service: packing
        resource: bench
        # Gives the picker back once the order is on the bench
        release: picker
        payload: {event_type: order_packed}
      # Frees the picker from every rush order that still holds it
      clear:
        release: {resource: picker, task: pick, where: attr.rush}
        payload: {event_type: picker_cleared}
    ```

=== "Builder"

    `@app.task(seize="picker")` and `@app.task(release="picker")` take the same values.

=== "Low-level"

    The process holds the request itself: `picker = shop.picker.request()` and `yield picker`, then `shop.picker.release(picker)` when the order is on the bench.

**Do not forget the `release`.** What was taken with `seize` stays taken, even when the order is long gone.

`seize` can have a `priority`, a `preempt` and a `patience` of its own. `release` can also free the units that other orders hold, as `clear` does above, or one request that you gave a [name](../tasks-and-processes/advanced-waiting.md#name-an-event-and-cancel-it).

---

## Always Take Them in the Same Order

Task one takes the picker and then the bench. Task two takes the bench and then the picker. One day each has its first and waits for its second, and neither can go on. This is a **deadlock**: the model stands still for ever.

Take shared resources in the same order in every task, and it cannot happen. desflow writes a warning with the names of both tasks when it sees two orders. `seize`, `keep` and the `request` of a wait count too.

---

## Example: Competing Resources

Orders keep the picker until they are on the bench, and gifts hold the picker and the bench together. It needs no other service and ends after 120 seconds of simulation.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api yaml
        cd competing-resources/yaml

        # 3. Run it
        desflow run competing_resources.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api yaml
        cd competing-resources/yaml

        # 3. Run it
        desflow run competing_resources.yaml
        ```

    The whole file is [`examples/yaml/competing_resources.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/competing_resources.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api builder
        cd competing-resources/builder

        # 3. Run it
        uv run --no-project --with desflow competing_resources_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api builder
        cd competing-resources/builder

        # 3. Run it
        python competing_resources_example.py
        ```

    The whole file is [`examples/builder/competing_resources_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/competing_resources_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get competing-resources --api low-level
        cd competing-resources/low-level

        # 3. Run it
        uv run --no-project --with desflow competing_resources_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get competing-resources --api low-level
        cd competing-resources/low-level

        # 3. Run it
        python competing_resources_example.py
        ```

    The whole file is [`examples/low-level/competing_resources_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/competing_resources_example.py).
