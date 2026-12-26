# Processes

Packers go on a break every hour. A machine gets slower during the day. Neither is the work of one order. Such things are **processes**: they start once, when the run starts, and go on beside the orders.

---

## A Process

The packers take 5 seconds off every 50 seconds:

=== "YAML"

    A blueprint writes this without Python. One entity exists when the run starts, and two tasks hand it to each other: each waits, writes the capacity with an `on:` action, and names the other as its `next`.

    ```yaml title="docs/snippets/yaml/tasks.yaml:break-arrival"
    # One entity exists when the run starts and drives the breaks
    shifts: {initial: 1, spawn: take_break}
    ```

    ```yaml title="docs/snippets/yaml/tasks.yaml:break"
    # The packers go on a 5-second break every 50 seconds: wait, set the capacity with
    # on:, and hand over to the other task, which sets it back
    take_break:
      wait: {timeout: 50 s}
      on:
        - {path: Shop.resources.packers.current_cap, value: 0}
      payload: {event_type: break_started}
      next: end_break
    end_break:
      wait: {timeout: 5 s}
      on:
        - {path: Shop.resources.packers.current_cap, value: 1}
      payload: {event_type: break_ended}
      next: take_break
    ```

    A `processes` entry names a Python function of your own, for work the keys cannot say:

    ```yaml title="docs/snippets/yaml/tasks_process.yaml:process"
    processes:
      # Called as breaks(context, resource="packers", every=50, duration=5)
      - function: !python shop_logic.breaks
        kwargs: {resource: packers, every: 50, duration: 5}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/tasks.py:builder-process"
    def breaks(context: SimulationContext, resource: str, every: float, duration: float):
        """Takes every packer off for a break of `duration` seconds every `every` seconds."""
        path = f"{context.sim_id}.resources.{resource}.current_cap"
        registry = context.env.registry
        while True:
            yield context.env.timeout(every)
            normal = registry.get(path).value
            registry.update(path, 0)
            yield context.env.timeout(duration)
            registry.update(path, normal)


    app.add_process(breaks, resource="packers", every=50, duration=5)
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/tasks.py:low-level-process"
    def breaks_process(env, resource: str, every: float, duration: float):
        """What add_process starts, by hand: a plain SimPy generator."""
        path = f"Shop.resources.{resource}.current_cap"
        while True:
            yield env.timeout(every)
            normal = env.registry.get(path).value
            env.registry.update(path, 0)
            yield env.timeout(duration)
            env.registry.update(path, normal)
    ```

While the capacity is 0, no new order is packed. The packer who is at work finishes the order first, as [Units and Queues](../resources/units-and-queues.md#change-the-capacity-during-a-run) explains.

**Do you need Python for this?** For a break or a shift plan, no: use the YAML above, or a [scenario](../live-runs-and-connectors/scenarios.md#script-an-experiment) for changes at set times. A Python process is for logic of your own.

---

## What a Process Can Do

In the function, `context.env` is the running simulation:

| You want to | Write |
|---|---|
| wait | `yield context.env.timeout(50)` |
| read or change a parameter | `context.env.registry.get(path).value`, `context.env.registry.update(path, value)` |
| publish a record | `context.env.publish_event(key, value)` |
| use a resource, a store or a container of the model | `context.get_resource(name)`, `context.get_store(name)`, `context.get_container(name)`, then `request()`, `get()` or `put()` as in SimPy |
| start work and go on | `context.spawn(generator)` |
| start work and wait for it | `yield context.call(task, entity=...)` |
| interrupt a task that runs | `context.interrupt("pack_order", where="attr.express == 0")`, which returns how many it stopped |
| fire a signal or wait for it | `context.signal(name)` |

A process has no key and writes no records of its own. If something should have those, it is a [task](tasks.md).

---

## See What Runs Now

A condition can read what a task is doing: `process.name` is its name, `process.instance` its number, and `process.target` what it waits for, such as `timeout`, `service`, `signal.<name>`, `resource.<name>` or `get.<name>`. In the `where` of an `interrupt` or a `running`, these describe each task that is looked at. That is how you interrupt only the orders that are being packed: `where: "process.target == 'service'"`.

In Python, `context.env.active_process` is the SimPy process that runs now.

---

## Example: Process Interaction

An order is inspected, a gift is wrapped, and each order waits for the courier or goes by post. It needs no other service and ends after 300 seconds of simulation.

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-interaction --api yaml
        cd process-interaction/yaml

        # 3. Find the bottleneck, with no run
        desflow explain process_interaction.yaml

        # 4. Run it
        desflow run process_interaction.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api yaml
        cd process-interaction/yaml

        # 3. Find the bottleneck, with no run
        desflow explain process_interaction.yaml

        # 4. Run it
        desflow run process_interaction.yaml
        ```

    The whole file is [`examples/yaml/process_interaction.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/process_interaction.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-interaction --api builder
        cd process-interaction/builder

        # 3. Run it
        uv run --no-project --with desflow process_interaction_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api builder
        cd process-interaction/builder

        # 3. Run it
        python process_interaction_example.py
        ```

    The whole file is [`examples/builder/process_interaction_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/process_interaction_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-interaction --api low-level
        cd process-interaction/low-level

        # 3. Run it
        uv run --no-project --with desflow process_interaction_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-interaction --api low-level
        cd process-interaction/low-level

        # 3. Run it
        python process_interaction_example.py
        ```

    The whole file is [`examples/low-level/process_interaction_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/process_interaction_example.py).
