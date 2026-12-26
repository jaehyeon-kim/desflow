# Signals and Waiting

An order cannot leave before its parcel is packed. A courier leaves at five, with or without the last order. Often, work has to wait for something that happens elsewhere. In desflow a task says so with `wait`.

[Waiting for a Signal](../../learn/shop-logic/process-interaction.md) in the tutorial builds a model with waits step by step. For a wait for several things at once, see [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md), and for an order that is put aside or a request that is cancelled, [Advanced Waiting](advanced-waiting.md).

---

## What Can a Task Wait For?

| You wait for | Write |
|---|---|
| some time to pass | `wait: {timeout: 40 s}` |
| something to become true | `wait: {condition: level.stock >= 5}` |
| news from another task (a **signal**) | `wait: {signal: courier_left}` |
| work that you start now for the same order (a **child flow**) | `wait: {task: inspect}` |
| tasks that already run | `wait: {running: {task: deliver}}` |
| a worker, or an item from a store | `wait: {request: vans}`, `wait: {get: {store: shelf}}` |

A task fires a signal when it ends: write `signal: courier_left` in the task that sees the courier off. [Actions on Events](actions-on-events.md) shows how to fire one with a value, or later.

The task waits first, and only then joins the queue for its own packer. So nobody keeps a packer busy with waiting.

---

## Wait for the First, or for All

Give each thing a name and put them in a group:

- `any` goes on when the first one happens.
- `all` goes on when every one has happened.
- `at_least` goes on when so many have happened.

Afterwards `wait.<name>.done` says whether it happened, and `wait.<name>.value` is what it brought.

[Wait for the Courier or the Limit](../../learn/shop-logic/process-interaction.md#wait-for-the-courier-or-the-limit) in the tutorial builds the most common one, a wait with a limit. [Wait for One or All](../../how-to/modelling/wait-for-one-or-all.md) has a runnable model for each kind of group, and shows what happens when two things come at the same moment or when one fails.

---

## Wait for Work That You Start

A task can start other work for the same order and go on when that work is done. Here `check` starts `inspect`, and waits also while a gift that failed the inspection is wrapped:

=== "YAML"

    ```yaml title="examples/yaml/process_interaction.yaml:check"
    check:
      # Starts the child flow inspect and waits for it to end.
      wait: {task: inspect}
      payload: {event_type: order_checked}
      next: dispatch
    inspect:
      service: inspecting
      payload: {event_type: inspected}
      # A gift fails inspection; on_fail sends it to wrap, and the flow goes on.
      fail: attr.gift == 1
      fail_reason: gift needs wrapping
      on_fail: wrap
    wrap:
      service: wrapping
      payload: {event_type: wrapped}
    ```

=== "Builder"

    ```python title="examples/builder/process_interaction_example.py:check"
    # Starts the child flow inspect and waits for it to end
    @app.task(wait=Wait(task="inspect"), next="dispatch")
    def check(task_id, context):
        return {"event_type": "order_checked"}


    # A gift fails inspection; on_fail sends it to wrap, and the flow goes on
    @app.task(
        service_id="inspecting",
        fail="attr.gift == 1",
        fail_reason="gift needs wrapping",
        on_fail="wrap",
    )
    def inspect(task_id, context):
        return {"event_type": "inspected"}


    @app.task(service_id="wrapping")
    def wrap(task_id, context):
        return {"event_type": "wrapped"}
    ```

=== "Low-level"

    ```python title="examples/low-level/process_interaction_example.py:check"
    def check(shop, key, arrival):
        """Starts the child process inspect and waits for it to end."""
        env, stats, task_id = shop.env, shop.env.stats, shop.next_id("check")
        shop.publish(key, "check", task_id, {"status": "queued"})
        stats.task_queued("check", task_id)
        yield env.process(inspect(shop, key, arrival))
        shop.publish(key, "check", task_id, {"status": "started"})
        stats.task_started("check", task_id)
        shop.publish(key, "check", task_id, {"event_type": "order_checked"})
        stats.task_finished("check", task_id)
        yield from dispatch(shop, key, arrival)


    def inspect(shop, key, arrival):
        """A gift fails inspection and is wrapped instead; returns the last payload."""
        env, stats, task_id = shop.env, shop.env.stats, shop.next_id("inspect")
        path_id = "Shop.service.inspecting"
        shop.publish(
            key,
            "inspect",
            task_id,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "inspecting",
                "status": "started",
            },
        )
        stats.task_started("inspect", task_id)
        yield env.timeout(shop.service("inspecting")[1])
        if GIFT[arrival] == 1:
            failed = {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "inspecting",
                "status": "failed",
                "reason": "gift needs wrapping",
            }
            shop.publish(key, "inspect", task_id, failed)
            stats.task_failed("inspect", task_id)
            return (yield env.process(wrap(shop, key)))
        payload = {"event_type": "inspected"}
        shop.publish(key, "inspect", task_id, payload)
        stats.task_finished("inspect", task_id)
        return payload


    def wrap(shop, key):
        env, stats, task_id = shop.env, shop.env.stats, shop.next_id("wrap")
        path_id = "Shop.service.wrapping"
        shop.publish(
            key,
            "wrap",
            task_id,
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "wrapping",
                "status": "started",
            },
        )
        stats.task_started("wrap", task_id)
        yield env.timeout(shop.service("wrapping")[1])
        payload = {"event_type": "wrapped"}
        shop.publish(key, "wrap", task_id, payload)
        stats.task_finished("wrap", task_id)
        return payload
    ```

    The low-level API is plain SimPy here: a child is `env.process(...)`, its value is what it returns, and `env.any_of` and `env.all_of` wait for the first or for every event. `Signal(env, name)` is the named event that the builder and YAML use.

---

## Signals That Happen Once, and Signals That Repeat

The shop closes once a day. A courier leaves many times. A signal can be either:

| Declared as | After it has happened |
|---|---|
| `closing: {}` | it stays true. A task that starts to wait later goes on at once. A second firing is refused |
| `courier_left: {once: false}` | it is over. A task that starts to wait later waits for the next one |

Once is the default. If your orders wait for a courier that has already left and go on at once, you forgot `once: false`.

---

## Give Values to a Child Flow, and Get Some Back

`args` hands values to the task that you start. It reads them as `arg.<name>`:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:child"
    # Start a child flow of label_box for this entity, with the box number as arg.box
    wait:
      any:
        child:
          task: label_box
          args: {box: 7}
        limit: {timeout: 30 s}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:child"
    @app.task(
        # Start a child flow of label_box for this entity, with the box number as arg.box
        wait=Wait(
            any={
                "child": Wait(task="label_box", args={"box": 7}),
                "limit": Wait(timeout=30),
            }
        ),
        next="stage",
    )
    def sort(task_id):
        return {"event_type": "sorted"}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:child"
    def label_box(env, box):
        """Labels one box; its number is an argument."""
        yield env.timeout(3)
        return {"event_type": "box_labelled", "box": box}


    def sort(env):
        """Wait for the label of box 7, for 30 seconds at most."""
        child = env.process(label_box(env, box=7))
        yield child | env.timeout(30)
        if child.triggered:
            print(child.value)  # {'event_type': 'box_labelled', 'box': 7}
    ```

With `share_args: true`, the child writes into the names of its parent. Here weighing and pricing go on at the same time, and packing reads both results. Give them different names, because they run together:

=== "YAML"

    ```yaml title="docs/snippets/yaml/shared_args.yaml:share"
    tasks:
      check_order:
        payload: null
        wait:
          all:
            weigh: {task: weigh, share_args: true}
            price: {task: price, share_args: true}
        next: pack
      weigh:
        service_time: 20
        payload: null
        set_args: {weight: 3}
      price:
        service_time: 30
        payload: null
        set_args: {amount: 45}
      pack:
        payload:
          event_type: packed
          weight: {gen: expr, expr: arg.weight}  # written by weigh
          amount: {gen: expr, expr: arg.amount}  # written by price
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shared_args.py:share"
    @app.task(
        wait=Wait(
            all={
                "weigh": Wait(task="weigh", share_args=True),
                "price": Wait(task="price", share_args=True),
            }
        ),
        next="pack",
    )
    def check_order(task_id):
        return None


    @app.task(service_time=20, set_args={"weight": 3})
    def weigh(task_id):
        return None


    @app.task(service_time=30, set_args={"amount": 45})
    def price(task_id):
        return None


    packed = Template(
        {
            "event_type": "packed",
            "weight": {"gen": "expr", "expr": "arg.weight"},  # written by weigh
            "amount": {"gen": "expr", "expr": "arg.amount"},  # written by price
        },
        name="tasks.pack",
    )


    @app.task()
    def pack(task_id):
        return packed
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:share"
    def weigh(env, args):
        yield env.timeout(20)
        args["weight"] = 3


    def price(env, args):
        yield env.timeout(30)
        args["amount"] = 45


    def check_order(env):
        """Both children write into one dictionary, which the order reads after them."""
        args = {}
        yield env.process(weigh(env, args)) & env.process(price(env, args))
        print({"event_type": "packed", **args})
    ```

The value of a child flow is the last record that it published, so `wait.child.value.<field>` often is enough.

---

## Wait for Work That Already Runs

`running` waits for tasks that are on their way. This order waits for its delivery, unless the van has already left with it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:running"
    # Wait until every flow of the deliver task has ended, unless it has left with the
    # van
    wait:
      running: {task: deliver, where: process.target != 'service', whole_flow: true}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/wait_groups.py:running"
    @app.task(
        # Wait until every flow of the deliver task has ended, unless it has left with
        # the van
        wait=Wait(
            running=Running(
                task="deliver",
                where="process.target != 'service'",
                whole_flow=True,
            )
        ),
        next="file",
    )
    def close(task_id):
        return {"event_type": "closed"}
    ```

=== "Low-level"

    Keep the processes that you start, and wait for those that still run:

    ```python title="docs/snippets/pages/wait_groups_low_level.py:running"
    def close(env):
        """Wait until every delivery that still runs has ended."""
        yield env.all_of([one for one in deliveries if one.is_alive])
    ```

`where` picks among them, and `whole_flow: true` waits until the whole flow is over and not only that task. If nothing runs, there is no wait.

---

## Start Work and Do Not Wait

`spawn` starts something of its own and goes on at once. Two deliveries leave for each packed order:

=== "YAML"

    ```yaml title="docs/snippets/yaml/wait_groups.yaml:spawn"
    # Two deliveries start for each packed order
    spawn: {task: deliver, count: 2}
    ```

=== "Builder"

    As an argument of `@app.task`:

    ```python title="docs/snippets/pages/wait_groups.py:spawn"
    # Two deliveries start for each packed order
    spawn=Spawn(task="deliver", count=2),
    ```

    A process calls `context.spawn(generator)` once for each entity it starts.

=== "Low-level"

    ```python title="docs/snippets/pages/wait_groups_low_level.py:spawn"
    def deliver(env):
        yield env.timeout(20)


    deliveries = []


    def packed(env):
        """Two deliveries start for each packed order, and nobody waits for them."""
        yield env.timeout(3)  # the packing
        deliveries.extend(env.process(deliver(env)) for _ in range(2))
    ```

Each delivery is a new entity with its own key, such as `deliver-1`. It can read which order started it as `attr.parent`. Add `after: 3 s` to start it later, and `copy_attributes: true` to give it the attributes of the order. It gets them as they are at the `spawn`, also when it starts later. `args` hands on single values, also read at the `spawn`. The new entity reads them as `arg.<name>`. [A Stolen Card](../../gallery/data-generation/payments-and-bets.md#a-stolen-card) uses this for three payments that come two seconds after another one.

A task that you start with `spawn` needs a name that no arrival has.

---

## Good to Know

- **Waiting counts as waiting.** The time is part of the waiting time in the statistics, and `patience` covers it.
- **What did not win an `any`** is forgotten: a queue place is given up, a timeout no longer counts. A child flow goes on, because that work has started.
- **An empty group** is done at once.
- **Conditions cost time.** desflow checks a waiting condition after every change that it could depend on. With many orders waiting on conditions, use a signal when you can.

If you need more, [Advanced Waiting](advanced-waiting.md) shows how to wait for a number of things that you know only during the run, how to cancel a request, and how to park an order. [Actions on Events](actions-on-events.md) shows how to do something at the moment when an event happens.

---

## Example: Process Events

A packer prepares parcels while the van is out, and is told when it is back. A packed order tells a waiting shipper, and closing time starts a sweep of the floor. It needs no other service and ends on its own after 12 seconds of simulation.

=== "YAML"

    ```yaml title="examples/yaml/process_events.yaml:events"
    signals:
      # ready re-arms; the one-shot closing fires once and spawns a sweep
      ready: {once: false}
      closing:
        once: true
        on:
          - spawn: {task: sweep, after: 1 s}

    arrivals:
      orders: {dist: constant, value: 6, spawn: pack}
      shippers: {dist: constant, value: 7, spawn: ship}
      closers: {dist: constant, value: 9, spawn: close}
      packers: {dist: constant, value: 8, spawn: prepare}

    tasks:
      # A packed order fires ready from its own finished payload; a shipper reads it
      pack:
        service: packing
        payload: {event_type: order_packed}
        on:
          - fire: {signal: ready, from: pack}
      ship:
        wait: {signal: ready}
        payload: {event_type: order_shipped}
      # Fires the one-shot closing when the shop closes
      close:
        signal: closing
        payload: {event_type: shop_closed}
      sweep:
        service: sweeping
        payload: {event_type: floor_swept}
      # The packer sends the van out and is interrupted when it is back
      prepare:
        service: preparing
        subscribe: {task: van_round}
        on_interrupt: abandon
        payload: {event_type: parcels_prepared}
      van_round:
        service: driving
        payload: {event_type: van_back}
    ```

=== "Builder"

    ```python title="examples/builder/process_events_example.py:events"
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_egress(ConsoleEgress())
        .add_service("packing", dist="constant", value=2)
        .add_service("driving", dist="constant", value=2)
        .add_service("sweeping", dist="constant", value=1)
        .add_service("preparing", dist="constant", value=100)
        # ready re-arms; the one-shot closing fires once and spawns a sweep
        .add_signal("ready", once=False)
        .add_signal("closing", once=True, on=[On(spawn=Spawn(task="sweep", after=1))])
        .add_arrival("orders", dist="constant", value=6)
        .add_arrival("shippers", dist="constant", value=7)
        .add_arrival("closers", dist="constant", value=9)
        .add_arrival("packers", dist="constant", value=8)
    )


    # A packed order fires ready from its own finished payload; a shipper reads it
    @app.task(service_id="packing", on=[On(fire=Fire(signal="ready", from_="pack"))])
    def pack(task_id):
        return {"event_type": "order_packed"}


    @app.task(wait=Wait(signal="ready"))
    def ship(task_id):
        return {"event_type": "order_shipped"}


    # Fires the one-shot closing when the shop closes
    @app.task(signal="closing")
    def close(task_id):
        return {"event_type": "shop_closed"}


    @app.task(service_id="sweeping")
    def sweep(task_id):
        return {"event_type": "floor_swept"}


    # The packer sends the van out and is interrupted when it is back
    @app.task(
        service_id="preparing", subscribe=Wait(task="van_round"), on_interrupt="abandon"
    )
    def prepare(task_id):
        return {"event_type": "parcels_prepared"}


    @app.task(service_id="driving")
    def van_round(task_id):
        return {"event_type": "van_back"}
    ```

=== "Low-level"

    Plain SimPy does each of these. `shop.ready` is a `Signal`, and the whole file is in the Low-level tab of the Quick Start below:

    ```python title="examples/low-level/process_events_example.py:ready"
    def pack(shop, key):
        """Packs an order, then fires ready with its finished payload."""
        env, task_id = shop.env, shop.next_id("pack")
        shop.publish(
            key,
            "pack",
            task_id,
            {
                "path_id": "Shop.service.packing",
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            },
        )
        yield env.timeout(shop.service("packing"))
        payload = {"event_type": "order_packed"}
        shop.publish(key, "pack", task_id, payload)
        shop.ready.fire(payload)


    def ship(shop, key):
        """Waits for the ready signal, then ships."""
        task_id = shop.next_id("ship")
        shop.publish(key, "ship", task_id, {"status": "queued"})
        yield shop.ready.wait()
        shop.publish(key, "ship", task_id, {"status": "started"})
        shop.publish(key, "ship", task_id, {"event_type": "order_shipped"})
    ```

    ```python title="examples/low-level/process_events_example.py:close"
    def close(shop, key):
        """Closes the shop and starts a sweep one second later, as a new entity."""
        env, task_id = shop.env, shop.next_id("close")
        shop.publish(key, "close", task_id, {"event_type": "shop_closed"})
        simpy.util.start_delayed(env, sweep(shop, "sweep-1"), 1)
        yield env.timeout(0)
    ```

    ```python title="examples/low-level/process_events_example.py:prepare"
    def prepare(shop, key):
        """Sends the van out, prepares parcels, and is interrupted when the van is back."""
        env, task_id = shop.env, shop.next_id("prepare")
        shop.publish(
            key,
            "prepare",
            task_id,
            {
                "path_id": "Shop.service.preparing",
                "sim_id": "Shop",
                "service": "preparing",
                "status": "started",
            },
        )
        trip = env.process(van_round(shop, key))
        done = yield env.any_of([trip, env.timeout(100)])
        if trip in done:
            cause = {"event": "van_round", "value": trip.value}
            shop.publish(
                key,
                "prepare",
                task_id,
                {
                    "path_id": "Shop.service.preparing",
                    "sim_id": "Shop",
                    "service": "preparing",
                    "status": "interrupted",
                    "cause": cause,
                },
            )
    ```

Run it:

=== "YAML"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-events --api yaml
        cd process-events/yaml

        # 3. Run it
        desflow run process_events.yaml
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-events --api yaml
        cd process-events/yaml

        # 3. Run it
        desflow run process_events.yaml
        ```

    The whole file is [`examples/yaml/process_events.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/yaml/process_events.yaml).

=== "Builder"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-events --api builder
        cd process-events/builder

        # 3. Run it
        uv run --no-project --with desflow process_events_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-events --api builder
        cd process-events/builder

        # 3. Run it
        python process_events_example.py
        ```

    The whole file is [`examples/builder/process_events_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/builder/process_events_example.py).

=== "Low-level"

    **Quick Start**

    `desflow examples get` downloads the example at the release you install, into a folder of its own. Pick uv or pip:

    === "uv"

        ```bash
        # 1. Install
        uv tool install desflow

        # 2. Download the example
        desflow examples get process-events --api low-level
        cd process-events/low-level

        # 3. Run it
        uv run --no-project --with desflow process_events_example.py
        ```

    === "pip"

        ```bash
        # 1. Install
        pip install desflow

        # 2. Download the example
        desflow examples get process-events --api low-level
        cd process-events/low-level

        # 3. Run it
        python process_events_example.py
        ```

    The whole file is [`examples/low-level/process_events_example.py`](https://github.com/jaehyeon-kim/desflow/blob/main/examples/low-level/process_events_example.py).
