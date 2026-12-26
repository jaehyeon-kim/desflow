# Start with Open Work

It is ten in the morning, and four orders are in the shop. When will they be done? A normal run starts with an empty shop and cannot tell you. With `start_state`, it starts with the orders that are there now.

---

## List the Open Orders

=== "YAML"

    ```yaml title="docs/snippets/yaml/start_state.yaml:state"
    start_state:
      entities:
        # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
        - {key: order-16, task: approve, in_service: 4 min, unit: ben}
        - {key: order-17, task: approve, in_service: 2 min, unit: ana}
        # Waiting for a clerk; the longest wait is served first
        - key: order-18
          task: approve
          waiting: 20 min
          attributes: {amount: 300}
        # Waiting for two child flows, one of which has ended
        - key: order-19
          task: checks
          branches:
            stock: done
            credit: {task: check_credit, in_service: 1 min}
    ```

    The entities can also be in a JSON Lines file, which a program can write each morning:

    ```yaml title="docs/snippets/yaml/start_state_file.yaml:state"
    start_state:
      entities: start_state_orders.jsonl  # one entity on each line, relative to this file
    ```

    A child flow can wait for child flows of its own, so `branches` nest. `args` gives the names that a task reads as `arg.<name>`, which the parent or an earlier task would have passed:

    ```yaml title="docs/snippets/yaml/start_state_nested.yaml:state"
    start_state:
      entities:
        # Its invoice is written, and its two boxes are at different places
        - key: order-7
          arrival: orders
          task: prepare
          branches:
            invoice: done
            parcel:
              task: collect
              branches:
                large:
                  task: fill
                  args: {box: large}
                  in_service: 2 min
                  unit: cy
                small:
                  task: fill
                  args: {box: small}
                  waiting: 6 min
        # A return whose reason was noted before it came to this task
        - key: return-3
          arrival: returns
          task: inspect
          args: {reason: broken}
          waiting: 3 min
    ```

=== "Builder"

    ```python title="docs/snippets/pages/start_state.py:state"
    app.add_start_state(
        [
            # Ben has worked on order-16 for 4 of its 5 minutes, and Ana on order-17 for 2
            {"key": "order-16", "task": "approve", "in_service": "4 min", "unit": "ben"},
            {"key": "order-17", "task": "approve", "in_service": "2 min", "unit": "ana"},
            # Waiting for a clerk; the longest wait is served first
            {
                "key": "order-18",
                "task": "approve",
                "waiting": "20 min",
                "attributes": {"amount": 300},
            },
            # Waiting for two child flows, one of which has ended
            {
                "key": "order-19",
                "task": "checks",
                "branches": {
                    "stock": "done",
                    "credit": {"task": "check_credit", "in_service": "1 min"},
                },
            },
        ]
    )
    ```

=== "Low-level"

    Start a process for each open order before `env.run()`, those in service first, because SimPy starts processes in the order in which they are made.

Ben finishes order-16 after one more minute, and then takes order-18, which has waited longest.

| Say | For an order that |
|---|---|
| `waiting: 20 min` | has waited so long at this task. The longest wait is served first |
| `in_service: 4 min` | has been worked on for so long. `unit` says by whom, if they have [names](../resources/named-units.md) |
| `branches` | waits for several things. Each is `done`, or has a place of its own. Those of an [`each`](../tasks-and-processes/advanced-waiting.md#wait-for-a-computed-number-of-branches) are a list |
| nothing of these | is just coming to this task |

`attributes` are the data of the order. What you leave out is drawn as for a new order. If your model has several arrivals, `arrival` says from which one it came.

**How long will it still take?** The rest is drawn from the service times that are longer than what has already passed. If a job normally takes 5 to 10 minutes and has taken 7, the model draws from 7 to 10.

You have an event log? Then you need not write the list. `desflow discover --open-at` [writes it from the log](../model-parts/event-logs.md#start-from-the-open-cases).

---

## Ask More Than Once

One run gives one possible end. Run the model several times and look at the range, as [Replications: Number of Runs and Warm-up](../results/replications.md) shows. Leave out the `warmup`, because it would drop exactly the start that you have described.

---

## What Is Not Possible

The state must be one that the shop can really be in, so these are refused:

- more orders in service than people on duty, a person who is off duty, or a line longer than its `queue_limit`;
- `waiting` at a task that waits for a `timeout`. The order begins that wait again;
- `in_service` at a task with a `batch`, with several resources, or with `wait` or `get`. Say `waiting` for a batch or several resources;
- `in_service` at a resource of a family, when the run chooses which one;
- any of the three at a task with `open`, `listen`, `cancel`, `seize`, `subscribe` or `release`. The order can only begin such a task.

An order holds only the person who serves it, and nothing else. If its task has a [`decide`](../tasks-and-processes/decisions.md) and is in service, give the answer as an attribute, because the program is not asked again. `desflow explain` cannot estimate such a model.

A complete example is [Open Orders](../resources/named-units.md#example-open-orders).
