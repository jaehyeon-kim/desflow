# YAML or Python

You can write the same shop in three ways: as a YAML file, with the builder in Python, or with the low-level API. All three give the same simulation. This page helps you choose.

---

## Which to Choose

| | YAML Blueprint | Builder API | Low-level API |
|---|---|---|---|
| **You write** | a file that describes the shop | Python that describes the shop | every step yourself, as in SimPy |
| **You run it with** | `desflow run shop.yaml` | `app.run()` in your script | `env.run()` in your script |
| **It is best when** | you change numbers between runs, or others read the model | most of the model is logic of your own, or a loop builds it | the builder cannot do what you need |
| **You give up** | loops and functions, but the file can call Python | the short file | everything that is done for you: queueing, records, statistics |

**You have a SimPy program?** Keep it, and [change one line](../../simpy/coming-from-simpy.md#start-with-one-line): it then runs on the low-level API with the same numbers. For a new model, or for the statistics that desflow keeps for you, start with YAML like everybody else, and take the builder when much of it is Python logic.

The packing of one order looks like this in each:

=== "YAML"

    ```yaml title="docs/snippets/yaml/first_shop.yaml:order"
    tasks:
      pack_order:
        service: packing
        resource: packers
        # The value of the finished event
        payload: {event_type: order_packed}
    ```

    `spawn: pack_order` on the arrival starts the task for every order. `payload` is what the last record says. Every task needs one, and you choose what is in it.

=== "Builder"

    ```python title="docs/snippets/tutorials/first_shop.py:order"
    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id: int):
        # Requests a packer, waits the packing time, releases the packer.
        # The returned dictionary is the value of the finished event.
        return {"event_type": "order_packed"}
    ```

    `@app.task` publishes the three events and handles the packer for you. `spawn="pack_order"` on the arrival starts the task for every order.

=== "Low-level"

    ```python title="docs/snippets/tutorials/first_shop_low_level.py:order"
    def pack_order(env, sampler, packers, key, task_id):
        """One order: wait for a packer, pack it, release the packer."""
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
            service = env.registry.get_config(path_id)
            yield env.timeout(sampler.sample(service))
            publish({"event_type": "order_packed"})


    def order_generator(env, sampler, packers):
        """Starts one pack_order for every arrival, keyed orders-1, orders-2, ..."""
        arrival = env.registry.get_config("Shop.arrival.orders")
        task_id = 0
        while True:
            yield env.timeout(sampler.sample(arrival))
            key = f"orders-{task_id + 1}"
            env.process(pack_order(env, sampler, packers, key, task_id))
            task_id += 1
    ```

**Start with YAML.** It is the shortest, `desflow check` finds your mistakes before a run, and [it can call Python](../../how-to/tools/yaml-advanced.md) where you need a function. Is your file getting hard to read? [When to Use Which Form](which-form.md) shows, with examples, when to stay in YAML and when to move to Python.

---

## Why You Can Change Your Mind

The three are layers. A YAML file makes the calls that a builder script would make, and the builder writes what you would write by hand with the low-level API:

![A YAML blueprint makes the builder calls a script would make; the builder's run() compiles a SimParameter, builds the DynamicRealtimeEnvironment and starts the SimPy processes, which is what a low-level script writes by hand](../../assets/diagrams/ways-to-write.png)

So you can mix them. A YAML file can use a Python function, and a builder model can run a process written with SimPy. [First Simulation](../../learn/first-model/first-simulation.md) shows one model in all three, side by side.

---

## Read Next

- [YAML Blueprints](blueprints.md), [Builder API](builder-api.md) or [Low-level API](low-level-api.md), for the way you chose.
- [Best Practices](best-practices.md), to keep the model easy to read, repeat and test.
- [Drive a Run from Python](../time-and-pacing/drive-a-run.md#what-run-does), for what happens during a run.
