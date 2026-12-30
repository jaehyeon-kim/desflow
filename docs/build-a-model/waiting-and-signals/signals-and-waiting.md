# Signals and Waiting

A task can wait for something that happens elsewhere in the model, such as a time, a condition, a signal or other work. The key `wait` says what it waits for.

[Waiting for a Signal](../../learn/shop-logic/process-interaction.md) in the tutorial builds a model with waits step by step. For a wait for several things at once, see [Wait for One or All](wait-for-one-or-all.md), and for an order that is put aside or a request that is cancelled, [Advanced Waiting](advanced-waiting.md).

---

## Wait Conditions

| Wait for | Write |
|---|---|
| some time to pass | `wait: {timeout: 40 s}` |
| something to become true | `wait: {condition: level.stock >= 5}` |
| an event of another task (a **signal**) | `wait: {signal: courier_left}` |
| work that you start now for the same order (a **child flow**) | `wait: {task: inspect}` |
| tasks that already run | `wait: {running: {task: deliver}}` |
| a worker, or an item from a store | `wait: {request: vans}`, `wait: {get: {store: shelf}}` |

A task fires a signal when it ends: write `signal: courier_left` in the task that ends when the courier leaves. [Actions on Events](actions-on-events.md) shows how to fire one with a value, or later.

The task waits first, and only then joins the queue for its own packer. So no packer is held during the wait.

An `any` group waits for the first of several things, and an `all` group for all of them, as [Wait for One or All](wait-for-one-or-all.md) shows.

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

## One-Time and Repeating Signals

A signal happens once, such as closing time, or repeats, such as the departures of a courier:

| Declared as | After it has happened |
|---|---|
| `closing: {}` | it stays true. A task that starts to wait later goes on at once. A second firing is refused |
| `courier_left: {once: false}` | it is over. A task that starts to wait later waits for the next one |

Once is the default. Without `once: false`, a task that waits for a repeating event goes on at once after the first firing.

---

## Pass Values to and from a Child Flow

`args` hands values to the task that you start. It reads them as `arg.<name>`:

=== "YAML"

    ```yaml title="docs/snippets/full/signals-and-waiting/deliveries.yaml:child"
    # Start a child flow of label_box for this entity, with the box number as arg.box
    wait:
      any:
        child:
          task: label_box
          args: {box: 7}
        limit: {timeout: 30 s}
    ```

=== "Builder"

    ```python title="docs/snippets/full/signals-and-waiting/deliveries.py:child"
    @app.task(
        # Start a child flow of label_box for this entity, with the box number as arg.box
        wait=Wait(
            any={
                "child": Wait(task="label_box", args={"box": 7}),
                "limit": Wait(timeout=30),
            }
        ),
        next="close",
    )
    def sort(task_id):
        return {"event_type": "sorted"}
    ```

=== "Low-level"

    ```python title="docs/snippets/full/signals-and-waiting/deliveries_low_level.py:child"
    def label_box(env, key, box):
        """Labels one box; its number is an argument."""
        yield env.timeout(3)
        labelled = {"event_type": "box_labelled", "box": box}
        env.publish_event(key, labelled)
        return labelled

    def sort(env, key):
        """Wait for the label of box 7, for 30 seconds at most."""
        child = env.process(label_box(env, key, box=7))
        yield child | env.timeout(30)
        # After the wait, child.triggered says whether the label is there, and
        # child.value is {"event_type": "box_labelled", "box": 7}
        env.publish_event(key, {"event_type": "sorted"})
    ```

With `share_args: true`, the child writes into the names of its parent. Here weighing and pricing go on at the same time, and packing reads both results. Give them different names, because they run together:

=== "YAML"

    ```yaml title="docs/snippets/full/signals-and-waiting/weigh_and_price.yaml:share"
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

    ```python title="docs/snippets/full/signals-and-waiting/weigh_and_price.py:share"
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
        return NO_RECORD


    @app.task(service_time=20, set_args={"weight": 3})
    def weigh(task_id):
        return NO_RECORD


    @app.task(service_time=30, set_args={"amount": 45})
    def price(task_id):
        return NO_RECORD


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

    ```python title="docs/snippets/full/signals-and-waiting/weigh_and_price_low_level.py:share"
    def weigh(env, args):
        yield env.timeout(20)
        args["weight"] = 3


    def price(env, args):
        yield env.timeout(30)
        args["amount"] = 45


    def check_order(env, key):
        """Both children write into one dictionary, which the order reads after them."""
        args = {}
        yield env.process(weigh(env, args)) & env.process(price(env, args))
        env.publish_event(key, {"event_type": "packed", **args})
    ```

The value of a child flow is the last record that it published, so `wait.child.value.<field>` often is enough.

---

## Wait for a Running Process

`running` waits for tasks that are on their way. This order waits for its delivery, unless the van has already left with it:

=== "YAML"

    ```yaml title="docs/snippets/full/signals-and-waiting/deliveries.yaml:running"
    # Wait until every flow of the deliver task has ended, unless it has left with the
    # van
    wait:
      running: {task: deliver, where: process.target != 'service', whole_flow: true}
    ```

=== "Builder"

    ```python title="docs/snippets/full/signals-and-waiting/deliveries.py:running"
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
    )
    def close(task_id):
        return {"event_type": "closed"}
    ```

=== "Low-level"

    Keep the processes that you start, and wait for those that still run:

    ```python title="docs/snippets/full/signals-and-waiting/deliveries_low_level.py:running"
    def close(env, key):
        """Wait until every delivery that still runs has ended."""
        yield env.all_of([one for one in deliveries if one.is_alive])
        env.publish_event(key, {"event_type": "closed"})
    ```

`where` picks among them, and `whole_flow: true` waits until the whole flow is over and not only that task. If nothing runs, there is no wait. An entity that passes such a task many times keeps the result of each pass until it leaves the model, so a loop that never ends uses more and more memory.

---

## Start a Process Without Waiting

`spawn` starts something of its own and goes on at once. Two deliveries leave for each packed order:

=== "YAML"

    ```yaml title="docs/snippets/full/signals-and-waiting/deliveries.yaml:spawn"
    # Two deliveries start for each packed order
    spawn: {task: deliver, count: 2}
    ```

=== "Builder"

    As an argument of `@app.task`:

    ```python title="docs/snippets/full/signals-and-waiting/deliveries.py:spawn"
    # Two deliveries start for each packed order
    spawn=Spawn(task="deliver", count=2),
    ```

    A process calls `context.spawn(generator)` once for each entity it starts.

=== "Low-level"

    ```python title="docs/snippets/full/signals-and-waiting/deliveries_low_level.py:spawn"
    def deliver(env, key):
        with vans.request() as request:
            yield request
            yield env.timeout(20)
        env.publish_event(key, {"event_type": "delivered"})

    deliveries = []

    def pack(env, key):
        """Two deliveries start for each packed order, and nobody waits for them."""
        yield env.timeout(3)  # the packing
        env.publish_event(key, {"event_type": "packed"})
        for _ in range(2):
            delivery = deliver(env, f"deliver-{next(delivery_ids)}")
            deliveries.append(env.process(delivery))
    ```

Each delivery is a new entity with its own key, such as `deliver-1`. It can read which order started it as `attr.parent`. Add `after: 3 s` to start it later, and `copy_attributes: true` to give it the attributes of the order. It gets them as they are at the `spawn`, also when it starts later. `args` hands on single values, also read at the `spawn`. The new entity reads them as `arg.<name>`. [A Stolen Card](../../examples/ready-made-data-sets/payments-and-bets.md#a-stolen-card) uses this for three payments that come two seconds after another one.

A task that you start with `spawn` needs a name that no arrival has.

---

## Rules and Limits

- **Waiting counts as waiting.** The time is part of the waiting time in the statistics, and `patience` covers it.
- **What did not win an `any`** is forgotten: a queue place is given up, a timeout no longer counts. A child flow goes on, because that work has started.
- **An empty group** is done at once.
- **Conditions cost time.** desflow checks a waiting condition after every change that it could depend on. With many orders waiting on conditions, use a signal when you can.

If you need more, [Advanced Waiting](advanced-waiting.md) shows how to wait for a number of things that you know only during the run, how to cancel a request, and how to park an order. [Actions on Events](actions-on-events.md) shows how to do something at the moment when an event happens.

---

## Example: Courier and Gifts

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    Plain SimPy does each of these. `shop.ready` is a `Signal`, and the whole file is in [Full Files](#full-files):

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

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

    The whole file is in [Full Files](#full-files).

---

## Full Files

??? example "Wait for Work That You Start"

    === "YAML"

        ```yaml title="examples/yaml/process_interaction.yaml"
        # Process interaction: a signal, a wait with a time limit, a child flow and a failure,
        # in YAML.
        #
        # The YAML version of process_interaction_example.py, which --api builder downloads. A
        # packed order is inspected by a child flow it waits for; a gift fails inspection, and
        # on_fail sends it to be wrapped, which ends the child flow. The order then waits for
        # the courier, who leaves every 50 seconds and fires the signal courier_left, taking
        # every order that waits; an order that has waited 40 seconds goes by post instead.
        #
        # Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        # Run it from its folder with: desflow run process_interaction.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}
          inspecting: {dist: constant, value: 2 s}
          wrapping: {dist: constant, value: 3 s}

        signals:
          courier_left: {once: false}

        arrivals:
          orders:
            dist: exponential
            rate: 0.12
            spawn: pack
            attributes: {gift: 0}
          gifts:
            dist: exponential
            rate: 0.04
            spawn: pack
            attributes: {gift: 1}
          couriers: {dist: constant, value: 50, spawn: courier}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: check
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
          dispatch:
            # The courier's departure, or 40 seconds, whichever comes first.
            wait:
              any:
                courier: {signal: courier_left}
                limit: {timeout: 40 s}
            payload: {event_type: dispatched}
            next:
              when:
                - {condition: wait.courier.done, task: by_courier}
              default: by_post
          by_courier:
            payload: {event_type: sent_by_courier}
          by_post:
            payload: {event_type: sent_by_post}
          courier:
            payload: {event_type: courier_left}
            # Fires courier_left with this payload; every order waiting for it resumes.
            signal: courier_left

        # Every 60 seconds, finished and failed counts so far.
        stats: {level: basic, interval: 60}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/builder/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, builder API.

        A packed order is inspected by a child flow it waits for; a gift fails inspection,
        and on_fail sends it to be wrapped, which ends the child flow. The order then waits
        for the courier, who leaves every 50 seconds and fires the signal courier_left,
        taking every order that waits; an order that has waited 40 seconds goes by post
        instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Wait

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=4)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_service("inspecting", dist="constant", value=2)
            .add_service("wrapping", dist="constant", value=3)
            .add_signal("courier_left", once=False)
            .add_arrival("orders", dist="exponential", rate=0.12, attributes={"gift": 0})
            .add_arrival("gifts", dist="exponential", rate=0.04, attributes={"gift": 1})
            .add_arrival("couriers", dist="constant", value=50)
            # Every 60 seconds, finished and failed counts so far
            .with_stats("basic", interval=60.0)
        )


        @app.task(service_id="packing", resource_id="packers", next="check")
        def pack(task_id, context):
            return {"event_type": "order_packed"}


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


        # The courier's departure, or 40 seconds, whichever comes first
        @app.task(
            wait=Wait(any={"courier": Wait(signal="courier_left"), "limit": Wait(timeout=40)}),
            next=Next(
                when=[Rule(condition="wait.courier.done", task="by_courier")],
                default="by_post",
            ),
        )
        def dispatch(task_id, context):
            return {"event_type": "dispatched"}


        @app.task()
        def by_courier(task_id, context):
            return {"event_type": "sent_by_courier"}


        @app.task()
        def by_post(task_id, context):
            return {"event_type": "sent_by_post"}


        # Fires courier_left with this payload; every order waiting for it resumes
        @app.task(signal="courier_left")
        def courier(task_id, context):
            return {"event_type": "courier_left"}


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        app.arrival_loop("orders")(spawn_loop("orders", pack, "pack"))
        app.arrival_loop("gifts")(spawn_loop("gifts", pack, "pack"))
        app.arrival_loop("couriers")(spawn_loop("couriers", courier, "courier"))


        def run():
            """Runs 300 simulation seconds."""
            app.run(until=300)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, low-level API.

        The low-level version of `builder/process_interaction_example.py`. A packed order is
        inspected by a child process it waits for; a gift fails inspection, and is wrapped
        instead, which ends the child. The order then waits for the courier, who leaves every
        50 seconds and fires the signal courier_left, taking every order that waits; an
        order that has waited 40 seconds goes by post instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            Signal,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.12),
                "gifts": DistributionConfig(dist="exponential", rate=0.04),
                "couriers": DistributionConfig(dist="constant", value=50),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
                "inspecting": DistributionConfig(dist="constant", value=2),
                "wrapping": DistributionConfig(dist="constant", value=3),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        GIFT = {"orders": 0, "gifts": 1}


        class Shop:
            """The shop's parts and counters, shared by its processes."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.courier_left = Signal(env, "courier_left", once=False)
                self.ids = {}

            def next_id(self, task):
                return next(self.ids.setdefault(task, itertools.count()))

            def publish(self, key, task, task_id, value):
                self.env.publish_event(key, value, task=task, instance=task_id)

            def service(self, name):
                path_id = f"Shop.service.{name}"
                return path_id, self.sampler.sample(self.env.registry.get_config(path_id))


        def pack(shop, key, arrival):
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("pack")
            path_id = "Shop.service.packing"
            stats.flow_started(arrival)  # the order enters the shop
            shop.publish(
                key,
                "pack",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
            )
            stats.task_queued("pack", task_id)
            with shop.packers.request() as req:
                yield req
                shop.publish(
                    key,
                    "pack",
                    task_id,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                )
                stats.task_started("pack", task_id)
                yield env.timeout(shop.service("packing")[1])
                shop.publish(key, "pack", task_id, {"event_type": "order_packed"})
                stats.task_finished("pack", task_id)
            yield from check(shop, key, arrival)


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


        def dispatch(shop, key, arrival):
            """The courier's departure, or 40 seconds, whichever comes first."""
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("dispatch")
            shop.publish(key, "dispatch", task_id, {"status": "queued"})
            stats.task_queued("dispatch", task_id)
            courier = shop.courier_left.wait()
            done = yield env.any_of([courier, env.timeout(40)])
            shop.publish(key, "dispatch", task_id, {"status": "started"})
            stats.task_started("dispatch", task_id)
            shop.publish(key, "dispatch", task_id, {"event_type": "dispatched"})
            stats.task_finished("dispatch", task_id)
            task = "by_courier" if courier in done else "by_post"
            yield from send(shop, key, arrival, task)


        def send(shop, key, arrival, task):
            task_id = shop.next_id(task)
            event = "sent_by_courier" if task == "by_courier" else "sent_by_post"
            shop.publish(key, task, task_id, {"event_type": event})
            shop.env.stats.task_finished(task, task_id)
            shop.env.stats.flow_finished(arrival)
            yield shop.env.timeout(0)


        def courier(shop, key):
            """Fires courier_left; every order waiting for it resumes."""
            task_id = shop.next_id("courier")
            shop.env.stats.flow_started("couriers")
            payload = {"event_type": "courier_left"}
            shop.publish(key, "courier", task_id, payload)
            shop.env.stats.task_finished("courier", task_id)
            shop.courier_left.fire(payload)
            shop.env.stats.flow_finished("couriers")
            yield shop.env.timeout(0)


        def generator(shop, arrival):
            """Starts a pack, or a courier, for every arrival, keyed orders-1 and so on."""
            env = shop.env
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(shop.sampler.sample(gap))
                key = f"{arrival}-{number}"
                if arrival == "couriers":
                    env.process(courier(shop, key))
                else:
                    env.process(pack(shop, key, arrival))


        def build(env, sampler):
            """Builds the packers and the signal."""
            return Shop(env, sampler)


        def processes(env, sampler, shop):
            """The three arrivals, in the builder's order."""
            return [generator(shop, a) for a in ("orders", "gifts", "couriers")]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 60 seconds, finished and failed counts so far
            env.setup_stats("Shop", "basic", interval=60.0)
            sampler = Sampler(seed=42)
            shop = build(env, sampler)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=300)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Pass Values to and from a Child Flow"

    === "YAML"

        ```yaml title="docs/snippets/full/signals-and-waiting/weigh_and_price.yaml"
        # Give Values to a Child Flow, and Get Some Back: weighing and pricing write what they
        # found into the arguments of the order, and packing reads both.
        # Run it with: desflow run weigh_and_price.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        arrivals:
          # An order every 60 s
          orders: {dist: constant, value: 60 s, spawn: check_order}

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

        run: {until: 5 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/signals-and-waiting/weigh_and_price.py"
        """Give Values to a Child Flow, and Get Some Back: weighing and pricing write what they
        found into the arguments of the order, and packing reads both.

        Run it with: python weigh_and_price.py
        """

        from desflow import NO_RECORD, ConsoleEgress, SimulationContext, Wait
        from desflow.values import Template

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress(format="json"))
            # An order every 60 s
            .add_arrival("orders", dist="constant", value=60, spawn="check_order")
        )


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
            return NO_RECORD


        @app.task(service_time=20, set_args={"weight": 3})
        def weigh(task_id):
            return NO_RECORD


        @app.task(service_time=30, set_args={"amount": 45})
        def price(task_id):
            return NO_RECORD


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


        if __name__ == "__main__":
            app.run(until="5 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/signals-and-waiting/weigh_and_price_low_level.py"
        """Give Values to a Child Flow, and Get Some Back: weighing and pricing write what they
        found into the arguments of the order, and packing reads both.

        Run it with: python weigh_and_price_low_level.py
        """

        import itertools

        from desflow import ConsoleEgress, SimulationContext


        def weigh(env, args):
            yield env.timeout(20)
            args["weight"] = 3


        def price(env, args):
            yield env.timeout(30)
            args["amount"] = 45


        def check_order(env, key):
            """Both children write into one dictionary, which the order reads after them."""
            args = {}
            yield env.process(weigh(env, args)) & env.process(price(env, args))
            env.publish_event(key, {"event_type": "packed", **args})


        def orders(env):
            for number in itertools.count(1):
                yield env.timeout(60)
                env.process(check_order(env, f"orders-{number}"))


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.process(orders(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="5 min")
        ```

??? example "Wait for a Running Process"

    === "YAML"

        ```yaml title="docs/snippets/full/signals-and-waiting/deliveries.yaml"
        # Wait for Work That Already Runs: each packed order starts two deliveries, waits for
        # the label of its box, and is closed when both deliveries have ended.
        # Run it with: desflow run deliveries.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          vans: {current_cap: 1, max_cap: 1}

        services:
          packing: {dist: constant, value: 3 s}
          driving: {dist: constant, value: 20 s}

        arrivals:
          # An order every 60 s
          orders: {dist: constant, value: 60 s, spawn: pack}

        tasks:
          pack:
            service: packing
            payload: {event_type: packed}
            # Two deliveries start for each packed order
            spawn: {task: deliver, count: 2}
            next: sort
          deliver:
            service: driving
            resource: vans
            payload: {event_type: delivered}
          sort:
            # Start a child flow of label_box for this entity, with the box number as arg.box
            wait:
              any:
                child:
                  task: label_box
                  args: {box: 7}
                limit: {timeout: 30 s}
            payload: {event_type: sorted}
            next: close
          label_box:
            service: packing
            payload:
              event_type: box_labelled
              box: {gen: expr, expr: arg.box}
          close:
            # Wait until every flow of the deliver task has ended, unless it has left with the
            # van
            wait:
              running: {task: deliver, where: process.target != 'service', whole_flow: true}
            payload: {event_type: closed}

        run: {until: 5 min}
        ```

    === "Builder"

        ```python title="docs/snippets/full/signals-and-waiting/deliveries.py"
        """Wait for Work That Already Runs: each packed order starts two deliveries, waits for the
        label of its box, and is closed when both deliveries have ended.

        Run it with: python deliveries.py
        """

        from desflow import ConsoleEgress, Running, SimulationContext, Spawn, Wait
        from desflow.values import Template

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress(format="json"))
            .add_resource("vans", current_cap=1, max_cap=1)
            .add_service("packing", dist="constant", value=3)
            .add_service("driving", dist="constant", value=20)
            # An order every 60 s
            .add_arrival("orders", dist="constant", value=60, spawn="pack")
        )


        @app.task(
            service_id="packing",
            # Two deliveries start for each packed order
            spawn=Spawn(task="deliver", count=2),
            next="sort",
        )
        def pack(task_id):
            return {"event_type": "packed"}


        @app.task(service_id="driving", resource_id="vans")
        def deliver(task_id):
            return {"event_type": "delivered"}


        @app.task(
            # Start a child flow of label_box for this entity, with the box number as arg.box
            wait=Wait(
                any={
                    "child": Wait(task="label_box", args={"box": 7}),
                    "limit": Wait(timeout=30),
                }
            ),
            next="close",
        )
        def sort(task_id):
            return {"event_type": "sorted"}


        labelled = Template(
            {"event_type": "box_labelled", "box": {"gen": "expr", "expr": "arg.box"}},
            name="tasks.label_box",
        )


        @app.task(service_id="packing")
        def label_box(task_id):
            return labelled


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
        )
        def close(task_id):
            return {"event_type": "closed"}


        if __name__ == "__main__":
            app.run(until="5 min")
        ```

    === "Low-level"

        ```python title="docs/snippets/full/signals-and-waiting/deliveries_low_level.py"
        """Wait for Work That Already Runs: each packed order starts two deliveries, waits for the
        label of its box, and is closed when both deliveries have ended.

        Run it with: python deliveries_low_level.py
        """

        import itertools

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DynamicResource,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop", resources={"vans": CapacityConfig(current_cap=1, max_cap=1)}
        )


        def model(env, sampler):
            """Builds the shop in the environment it is given."""
            env.registry.register_sim_parameter(PARAMS)
            vans = DynamicResource(env, "Shop", "vans")
            delivery_ids = itertools.count(1)

            def deliver(env, key):
                with vans.request() as request:
                    yield request
                    yield env.timeout(20)
                env.publish_event(key, {"event_type": "delivered"})

            deliveries = []

            def pack(env, key):
                """Two deliveries start for each packed order, and nobody waits for them."""
                yield env.timeout(3)  # the packing
                env.publish_event(key, {"event_type": "packed"})
                for _ in range(2):
                    delivery = deliver(env, f"deliver-{next(delivery_ids)}")
                    deliveries.append(env.process(delivery))


            def label_box(env, key, box):
                """Labels one box; its number is an argument."""
                yield env.timeout(3)
                labelled = {"event_type": "box_labelled", "box": box}
                env.publish_event(key, labelled)
                return labelled

            def sort(env, key):
                """Wait for the label of box 7, for 30 seconds at most."""
                child = env.process(label_box(env, key, box=7))
                yield child | env.timeout(30)
                # After the wait, child.triggered says whether the label is there, and
                # child.value is {"event_type": "box_labelled", "box": 7}
                env.publish_event(key, {"event_type": "sorted"})


            def close(env, key):
                """Wait until every delivery that still runs has ended."""
                yield env.all_of([one for one in deliveries if one.is_alive])
                env.publish_event(key, {"event_type": "closed"})


            def order(env, key):
                yield from pack(env, key)
                yield from sort(env, key)
                yield from close(env, key)

            def orders(env):
                for number in itertools.count(1):
                    yield env.timeout(60)
                    env.process(order(env, f"orders-{number}"))

            env.process(orders(env))


        # The desflow commands read this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            app.add_egress(ConsoleEgress(format="json"))
            app.run(until="5 min")
        ```

??? example "Example: Process Events"

    === "YAML"

        ```yaml title="examples/yaml/process_events.yaml"
        # Process events: a one-shot signal, a spawn after a delay, a subscribe and an on:
        # action, in YAML.
        #
        # The YAML version of process_events_example.py, which --api builder downloads. A packer
        # prepares parcels while the van is out and is told when it is back (subscribe); a
        # packed order fires the
        # ready signal from its own payload (on: with fire ... from), which a shipper waiting
        # for it reads; and closing time fires the one-shot closing signal, whose on: spawns a
        # sweep one second later (spawn with after). The arrival gaps are set so each happens
        # once.
        #
        # Needs no containers. Runs unpaced and ends after 12 simulation seconds.
        # Run it from its folder with: desflow run process_events.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        services:
          packing: {dist: constant, value: 2 s}
          driving: {dist: constant, value: 2 s}
          sweeping: {dist: constant, value: 1 s}
          preparing: {dist: constant, value: 100 s}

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

        run: {until: 12}
        ```

    === "Builder"

        ```python title="examples/builder/process_events_example.py"
        """Process events: a one-shot signal, a spawn after a delay, a subscribe and an on: action, builder API.

        A packer prepares parcels while the van is out and is told when it is back
        (`subscribe`); a packed order
        fires the `ready` signal from its own payload (an `on:` action with `fire ... from`),
        which a shipper waiting for it reads; and closing time fires the one-shot `closing`
        signal, whose `on:` spawns a sweep one second later (`spawn` with `after`). The
        arrival gaps are set so each happens once, so the three API versions publish the same
        records.

        Needs no containers. Runs unpaced and ends after 12 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Fire, On, SimulationContext, Spawn, Wait

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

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


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), entity=entity))

            return loop


        app.arrival_loop("orders")(spawn_loop("orders", pack, "pack"))
        app.arrival_loop("shippers")(spawn_loop("shippers", ship, "ship"))
        app.arrival_loop("closers")(spawn_loop("closers", close, "close"))
        app.arrival_loop("packers")(spawn_loop("packers", prepare, "prepare"))


        def run():
            """Runs 12 simulation seconds."""
            app.run(until=12)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/process_events_example.py"
        """Process events: a one-shot signal, a spawn after a delay, a subscribe and an on: action, low-level API.

        The low-level version of `builder/process_events_example.py`. A packer prepares
        parcels while the van is out and is told when it is back; a packed order fires the `ready` signal from its own
        payload, which a shipper waiting for it reads; and closing time starts a sweep one
        second later, as a new entity. In the low-level API each of these is plain SimPy:
        `Signal`, an interrupt handled by `env.any_of`, and `simpy.util.start_delayed`.

        Needs no containers. Runs unpaced and ends after 12 simulation seconds.
        """

        import itertools
        import logging

        import simpy.util

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
            SimParameter,
            Signal,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="constant", value=6),
                "shippers": DistributionConfig(dist="constant", value=7),
                "closers": DistributionConfig(dist="constant", value=9),
                "packers": DistributionConfig(dist="constant", value=8),
            },
            service={
                "packing": DistributionConfig(dist="constant", value=2),
                "driving": DistributionConfig(dist="constant", value=2),
                "sweeping": DistributionConfig(dist="constant", value=1),
                "preparing": DistributionConfig(dist="constant", value=100),
            },
        )


        class Shop:
            """The shop's signal and counters, shared by its processes."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.ready = Signal(env, "ready", once=False)
                self.ids = {}

            def next_id(self, task):
                return next(self.ids.setdefault(task, itertools.count()))

            def publish(self, key, task, task_id, value):
                self.env.publish_event(key, value, task=task, instance=task_id)

            def service(self, name):
                return self.sampler.sample(self.env.registry.get_config(f"Shop.service.{name}"))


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


        def sweep(shop, key):
            """Sweeps the floor, a timed step started after the shop closes."""
            env, task_id = shop.env, shop.next_id("sweep")
            shop.publish(
                key,
                "sweep",
                task_id,
                {
                    "path_id": "Shop.service.sweeping",
                    "sim_id": "Shop",
                    "service": "sweeping",
                    "status": "started",
                },
            )
            yield env.timeout(shop.service("sweeping"))
            shop.publish(key, "sweep", task_id, {"event_type": "floor_swept"})


        def close(shop, key):
            """Closes the shop and starts a sweep one second later, as a new entity."""
            env, task_id = shop.env, shop.next_id("close")
            shop.publish(key, "close", task_id, {"event_type": "shop_closed"})
            simpy.util.start_delayed(env, sweep(shop, "sweep-1"), 1)
            yield env.timeout(0)


        def van_round(shop, key):
            """The van's round: a timed step that ends with its payload."""
            env, task_id = shop.env, shop.next_id("van_round")
            shop.publish(
                key,
                "van_round",
                task_id,
                {
                    "path_id": "Shop.service.driving",
                    "sim_id": "Shop",
                    "service": "driving",
                    "status": "started",
                },
            )
            yield env.timeout(shop.service("driving"))
            payload = {"event_type": "van_back"}
            shop.publish(key, "van_round", task_id, payload)
            return payload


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


        TASKS = {"orders": pack, "shippers": ship, "closers": close, "packers": prepare}


        def generator(shop, arrival):
            """Starts the arrival's task for every arrival, keyed orders-1 and so on."""
            env = shop.env
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            task = TASKS[arrival]
            for number in itertools.count(1):
                yield env.timeout(shop.sampler.sample(gap))
                env.process(task(shop, f"{arrival}-{number}"))


        def build(env, sampler):
            """Builds the shop's signal and counters."""
            return Shop(env, sampler)


        def processes(env, sampler, shop):
            """The four arrivals, in the builder's order."""
            return [generator(shop, a) for a in ("orders", "shippers", "closers", "packers")]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            sampler = Sampler(seed=42)
            shop = build(env, sampler)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=12)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```

??? example "Example: Courier and Gifts"

    === "YAML"

        ```yaml title="examples/yaml/process_interaction.yaml"
        # Process interaction: a signal, a wait with a time limit, a child flow and a failure,
        # in YAML.
        #
        # The YAML version of process_interaction_example.py, which --api builder downloads. A
        # packed order is inspected by a child flow it waits for; a gift fails inspection, and
        # on_fail sends it to be wrapped, which ends the child flow. The order then waits for
        # the courier, who leaves every 50 seconds and fires the signal courier_left, taking
        # every order that waits; an order that has waited 40 seconds goes by post instead.
        #
        # Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        # Run it from its folder with: desflow run process_interaction.yaml

        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          - {type: Console}

        resources:
          packers: {current_cap: 1, max_cap: 4}

        services:
          packing: {dist: triangular, low: 1 s, mode: 2 s, high: 4 s}
          inspecting: {dist: constant, value: 2 s}
          wrapping: {dist: constant, value: 3 s}

        signals:
          courier_left: {once: false}

        arrivals:
          orders:
            dist: exponential
            rate: 0.12
            spawn: pack
            attributes: {gift: 0}
          gifts:
            dist: exponential
            rate: 0.04
            spawn: pack
            attributes: {gift: 1}
          couriers: {dist: constant, value: 50, spawn: courier}

        tasks:
          pack:
            service: packing
            resource: packers
            payload: {event_type: order_packed}
            next: check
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
          dispatch:
            # The courier's departure, or 40 seconds, whichever comes first.
            wait:
              any:
                courier: {signal: courier_left}
                limit: {timeout: 40 s}
            payload: {event_type: dispatched}
            next:
              when:
                - {condition: wait.courier.done, task: by_courier}
              default: by_post
          by_courier:
            payload: {event_type: sent_by_courier}
          by_post:
            payload: {event_type: sent_by_post}
          courier:
            payload: {event_type: courier_left}
            # Fires courier_left with this payload; every order waiting for it resumes.
            signal: courier_left

        # Every 60 seconds, finished and failed counts so far.
        stats: {level: basic, interval: 60}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/builder/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, builder API.

        A packed order is inspected by a child flow it waits for; a gift fails inspection,
        and on_fail sends it to be wrapped, which ends the child flow. The order then waits
        for the courier, who leaves every 50 seconds and fires the signal courier_left,
        taking every order that waits; an order that has waited 40 seconds goes by post
        instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import logging

        from desflow import ConsoleEgress, Next, Rule, SimulationContext, Wait

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )

        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_egress(ConsoleEgress())
            .add_resource("packers", current_cap=1, max_cap=4)
            .add_service("packing", dist="triangular", low=1, mode=2, high=4)
            .add_service("inspecting", dist="constant", value=2)
            .add_service("wrapping", dist="constant", value=3)
            .add_signal("courier_left", once=False)
            .add_arrival("orders", dist="exponential", rate=0.12, attributes={"gift": 0})
            .add_arrival("gifts", dist="exponential", rate=0.04, attributes={"gift": 1})
            .add_arrival("couriers", dist="constant", value=50)
            # Every 60 seconds, finished and failed counts so far
            .with_stats("basic", interval=60.0)
        )


        @app.task(service_id="packing", resource_id="packers", next="check")
        def pack(task_id, context):
            return {"event_type": "order_packed"}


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


        # The courier's departure, or 40 seconds, whichever comes first
        @app.task(
            wait=Wait(any={"courier": Wait(signal="courier_left"), "limit": Wait(timeout=40)}),
            next=Next(
                when=[Rule(condition="wait.courier.done", task="by_courier")],
                default="by_post",
            ),
        )
        def dispatch(task_id, context):
            return {"event_type": "dispatched"}


        @app.task()
        def by_courier(task_id, context):
            return {"event_type": "sent_by_courier"}


        @app.task()
        def by_post(task_id, context):
            return {"event_type": "sent_by_post"}


        # Fires courier_left with this payload; every order waiting for it resumes
        @app.task(signal="courier_left")
        def courier(task_id, context):
            return {"event_type": "courier_left"}


        def spawn_loop(arrival, task, name):
            """Spawns `task` for every arrival of `arrival`."""

            def loop(context):
                while True:
                    entity = yield context.wait_for_arrival(arrival)
                    context.spawn(task(context.next_instance(name), context, entity=entity))

            return loop


        app.arrival_loop("orders")(spawn_loop("orders", pack, "pack"))
        app.arrival_loop("gifts")(spawn_loop("gifts", pack, "pack"))
        app.arrival_loop("couriers")(spawn_loop("couriers", courier, "courier"))


        def run():
            """Runs 300 simulation seconds."""
            app.run(until=300)


        if __name__ == "__main__":
            run()
        ```

    === "Low-level"

        ```python title="examples/low-level/process_interaction_example.py"
        """Process interaction: a signal, a wait with a time limit, a child flow and a failure, low-level API.

        The low-level version of `builder/process_interaction_example.py`. A packed order is
        inspected by a child process it waits for; a gift fails inspection, and is wrapped
        instead, which ends the child. The order then waits for the courier, who leaves every
        50 seconds and fires the signal courier_left, taking every order that waits; an
        order that has waited 40 seconds goes by post instead.

        Needs no containers. Runs unpaced and ends after 300 simulation seconds.
        """

        import itertools
        import logging

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            Signal,
        )

        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s [%(asctime)s] %(message)s"
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={
                "orders": DistributionConfig(dist="exponential", rate=0.12),
                "gifts": DistributionConfig(dist="exponential", rate=0.04),
                "couriers": DistributionConfig(dist="constant", value=50),
            },
            service={
                "packing": DistributionConfig(dist="triangular", low=1, mode=2, high=4),
                "inspecting": DistributionConfig(dist="constant", value=2),
                "wrapping": DistributionConfig(dist="constant", value=3),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
        )
        GIFT = {"orders": 0, "gifts": 1}


        class Shop:
            """The shop's parts and counters, shared by its processes."""

            def __init__(self, env, sampler):
                self.env, self.sampler = env, sampler
                self.packers = DynamicResource(env, "Shop", "packers")
                self.courier_left = Signal(env, "courier_left", once=False)
                self.ids = {}

            def next_id(self, task):
                return next(self.ids.setdefault(task, itertools.count()))

            def publish(self, key, task, task_id, value):
                self.env.publish_event(key, value, task=task, instance=task_id)

            def service(self, name):
                path_id = f"Shop.service.{name}"
                return path_id, self.sampler.sample(self.env.registry.get_config(path_id))


        def pack(shop, key, arrival):
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("pack")
            path_id = "Shop.service.packing"
            stats.flow_started(arrival)  # the order enters the shop
            shop.publish(
                key,
                "pack",
                task_id,
                {
                    "path_id": path_id,
                    "sim_id": "Shop",
                    "service": "packing",
                    "status": "queued",
                },
            )
            stats.task_queued("pack", task_id)
            with shop.packers.request() as req:
                yield req
                shop.publish(
                    key,
                    "pack",
                    task_id,
                    {
                        "path_id": path_id,
                        "sim_id": "Shop",
                        "service": "packing",
                        "status": "started",
                    },
                )
                stats.task_started("pack", task_id)
                yield env.timeout(shop.service("packing")[1])
                shop.publish(key, "pack", task_id, {"event_type": "order_packed"})
                stats.task_finished("pack", task_id)
            yield from check(shop, key, arrival)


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


        def dispatch(shop, key, arrival):
            """The courier's departure, or 40 seconds, whichever comes first."""
            env, stats, task_id = shop.env, shop.env.stats, shop.next_id("dispatch")
            shop.publish(key, "dispatch", task_id, {"status": "queued"})
            stats.task_queued("dispatch", task_id)
            courier = shop.courier_left.wait()
            done = yield env.any_of([courier, env.timeout(40)])
            shop.publish(key, "dispatch", task_id, {"status": "started"})
            stats.task_started("dispatch", task_id)
            shop.publish(key, "dispatch", task_id, {"event_type": "dispatched"})
            stats.task_finished("dispatch", task_id)
            task = "by_courier" if courier in done else "by_post"
            yield from send(shop, key, arrival, task)


        def send(shop, key, arrival, task):
            task_id = shop.next_id(task)
            event = "sent_by_courier" if task == "by_courier" else "sent_by_post"
            shop.publish(key, task, task_id, {"event_type": event})
            shop.env.stats.task_finished(task, task_id)
            shop.env.stats.flow_finished(arrival)
            yield shop.env.timeout(0)


        def courier(shop, key):
            """Fires courier_left; every order waiting for it resumes."""
            task_id = shop.next_id("courier")
            shop.env.stats.flow_started("couriers")
            payload = {"event_type": "courier_left"}
            shop.publish(key, "courier", task_id, payload)
            shop.env.stats.task_finished("courier", task_id)
            shop.courier_left.fire(payload)
            shop.env.stats.flow_finished("couriers")
            yield shop.env.timeout(0)


        def generator(shop, arrival):
            """Starts a pack, or a courier, for every arrival, keyed orders-1 and so on."""
            env = shop.env
            gap = env.registry.get_config(f"Shop.arrival.{arrival}")
            for number in itertools.count(1):
                yield env.timeout(shop.sampler.sample(gap))
                key = f"{arrival}-{number}"
                if arrival == "couriers":
                    env.process(courier(shop, key))
                else:
                    env.process(pack(shop, key, arrival))


        def build(env, sampler):
            """Builds the packers and the signal."""
            return Shop(env, sampler)


        def processes(env, sampler, shop):
            """The three arrivals, in the builder's order."""
            return [generator(shop, a) for a in ("orders", "gifts", "couriers")]


        def run():
            env = DynamicRealtimeEnvironment(factor=0)
            env.registry.register_sim_parameter(PARAMS)
            env.setup_egress([ConsoleEgress()])
            # Every 60 seconds, finished and failed counts so far
            env.setup_stats("Shop", "basic", interval=60.0)
            sampler = Sampler(seed=42)
            shop = build(env, sampler)
            for process in processes(env, sampler, shop):
                env.process(process)
            try:
                env.run(until=300)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
