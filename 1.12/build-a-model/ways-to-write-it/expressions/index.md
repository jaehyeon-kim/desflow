# Expressions

An expression is a short piece of text that desflow works out during the run, such as `payload.total > 100` in a `when`, or `2 * radius_cm + 2` in an `expr`. This page lists everything that one can use. [Task Flow, Routing, Rework](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/index.md) shows them at work.

______________________________________________________________________

## Names

Each name says where its value comes from, so a payload field and an attribute with the same name cannot be mixed up. Which names have a value depends on the place: `item` only after a `get`, `cause` only after an interrupt.

| Name                                                                                                                                                                          | Value                                                                                                                                                                                                                                                       |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `payload.<field>`, `attr.<name>`, `attr["<name>"]`                                                                                                                            | a field of the payload of the task that just finished, an attribute of the entity, and an attribute whose name Python reads as a word                                                                                                                       |
| `level.<name>`                                                                                                                                                                | the level of a store or container                                                                                                                                                                                                                           |
| `users.<name>`, `queue.<name>`                                                                                                                                                | how many units of a resource are held, and how many requests wait for it ([Units and Queues](https://jaehyeon.me/desflow/latest/build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users))                                             |
| `queue.<family>[<key>]`, `members(<family>)`                                                                                                                                  | the same for one member of a family, such as `queue.bench[2]`, and the list of the members made so far ([Advanced Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/advanced-waiting/index.md))                                 |
| `putters.<name>`, `getters.<name>`                                                                                                                                            | how many puts and gets wait at a store or container                                                                                                                                                                                                         |
| `count(<store>)`, `items(<store>)`                                                                                                                                            | how many items a store holds, and the list of them ([Advanced Stores](https://jaehyeon.me/desflow/latest/build-a-model/stock/advanced-stores/#read-the-content))                                                                                            |
| `item`, `item.<field>`, `item_priority`                                                                                                                                       | the item the task's store `get` took, a field of it at any depth, and the priority a priority store gave it ([Stock: Stores and Containers](https://jaehyeon.me/desflow/latest/build-a-model/stock/stores-and-containers/#pick-an-item-or-give-up-waiting)) |
| `arg.<name>`, `cause.<name>`, `upstream.<field>`                                                                                                                              | a name `set_args` wrote or a parent passed, why the task was interrupted, and a field of the payload of the task that routed here                                                                                                                           |
| `unit.name`, `unit.speed`                                                                                                                                                     | the named unit that serves the task, or served it                                                                                                                                                                                                           |
| `held(<resource>)`, `waiting(<resource>)`                                                                                                                                     | the holders in grant order and the waiting requests in queue order, as mappings with `entity`, `rank`, `time`, `preempt` and `key`, and for a holder `since` and, where units have names, `unit`                                                            |
| `putting(<store>)`, `getting(<store>)`                                                                                                                                        | the puts and gets waiting at a store or container, with `entity` and, for a put, `item` or `amount`                                                                                                                                                         |
| `running(<task>)`, `running(<task>, <condition>)`                                                                                                                             | how many instances of a task run, or meet the condition                                                                                                                                                                                                     |
| `wait.<branch>.done`, `.ok`, `.value`, `signal.<name>.count`, `.ok`, `.value`, `.processed`, `handle.<name>.triggered`, `.processed`, `.ok`, `.value`, `.alive`, `done_count` | the task's wait, the signals, the names the task opened, and in the `when` of a wait group how many branches are done ([Signals and Waiting](https://jaehyeon.me/desflow/latest/build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions))    |
| `process.name`, `.instance`, `.target`, `.key`, `.flow_name`                                                                                                                  | the running process ([Processes](https://jaehyeon.me/desflow/latest/build-a-model/custom-logic-in-code/processes/#what-a-process-can-do))                                                                                                                   |
| `registry["<path>"]`                                                                                                                                                          | a live parameter, written whole because its path contains dots                                                                                                                                                                                              |
| `t`, `peek()`                                                                                                                                                                 | the simulation time in seconds, and the time of the next scheduled event                                                                                                                                                                                    |
| a var name                                                                                                                                                                    | a var of the task, read bare in `put`, `fail`, `next.when`, `next.weights`, `expr` and `format`                                                                                                                                                             |
| `upstream.status`, `upstream.reason`                                                                                                                                          | in a task that `on_fail`, `on_renege` or `on_balk` reaches: what happened to the task before, and why                                                                                                                                                       |
| `wait.suspend.value`                                                                                                                                                          | in a task that was suspended: the value that it was resumed with                                                                                                                                                                                            |

`payload` alone is not a name: write `payload.total`, not `payload['total']`. A name that is missing when the expression is worked out, such as a payload field, stops the run with an error that shows the expression.

______________________________________________________________________

## Functions and Operators

| Kind           | What you can use                                                                                                 |
| -------------- | ---------------------------------------------------------------------------------------------------------------- |
| Arithmetic     | `+` `-` `*` `/` `//` `%` `**`                                                                                    |
| Comparison     | `<` `<=` `>` `>=` `==` `!=` `in` `not in` `is None`                                                              |
| Logic          | `and` `or` `not`, and `a if c else b`                                                                            |
| Rounding       | `round` `floor` `ceil` `int`                                                                                     |
| Mathematics    | `abs` `sqrt` `exp` `log` `log10` `sin` `cos` `tan`, and the constants `pi` and `e`                               |
| Limits         | `min` `max`, and `clamp(x, low, high)`, which keeps `x` between `low` and `high`                                 |
| Lists          | `len` `sum` `prod` `sumprod(a, b)` `sorted` `range` `any` `all`, slices, and a list comprehension with one `for` |
| Mappings       | `get_key(mapping, key, default)` `set_key` `drop_key`                                                            |
| Text and kinds | `str` `float` `bool`, and `+` to join text                                                                       |
| Attributes     | `has(attr.x)`: does the entity have it?                                                                          |

`prod` multiplies the numbers of a list. `sumprod(a, b)` adds up the products of two lists of the same length, such as weights and features. [Change One Entry of a Mapping](https://jaehyeon.me/desflow/latest/run-live/change-values-live/#change-one-entry-of-a-mapping) uses it to score products.

In this blueprint, `pi` gives the area of a round mirror, and `clamp` keeps its box within the widths that the supplier has:

```yaml
# Expressions: the constants pi and e, and clamp to keep a value inside a range.
#
# A shop sells round mirrors of three sizes. Each order's area follows from its radius,
# and its box is 2 cm wider than the mirror, in the widths the supplier has.
#
# Run it with: desflow run expression_functions.yaml

simulation: {sim_id: Shop, factor: 0, random_seed: 7}

egress:
  - {type: Console}

arrivals:
  orders: {gap: 10 min, max_events: 3, spawn: place_order}

tasks:
  place_order:
    vars:
      radius_cm: {gen: one_of, choices: [10, 15, 20]}
    payload:
      radius_cm: {gen: var, name: radius_cm}
      # The area of a circle, to a whole square centimetre
      area_cm2: {gen: expr, expr: "pi * radius_cm ** 2", decimals: 0}
      # The supplier's boxes are 25 to 40 cm wide
      box_cm: {gen: expr, expr: "clamp(2 * radius_cm + 2, 25, 40)"}
```

The box of a 10 cm radius would be 22 cm wide, below the narrowest box, so it is 25 cm:

```text
[EVT] {'sim_ts': 600.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'place_order', 'instance': 0, 'value': {'radius_cm': 10, 'area_cm2': 314, 'box_cm': 25}}
[EVT] {'sim_ts': 1200.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'place_order', 'instance': 1, 'value': {'radius_cm': 20, 'area_cm2': 1257, 'box_cm': 40}}
[EVT] {'sim_ts': 1800.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'place_order', 'instance': 2, 'value': {'radius_cm': 10, 'area_cm2': 314, 'box_cm': 25}}
```

For a value that follows the time of day, use the generator [`wave`](https://jaehyeon.me/desflow/latest/generators/time/wave/index.md), and to keep a random number within limits the `clip` of [`sample`](https://jaehyeon.me/desflow/latest/generators/random-numbers/sample/index.md). They are easier to read.

______________________________________________________________________

## Refused Expressions

desflow does not run your text as Python. It allows what is on this page and nothing else, so a blueprint from somebody else cannot open a file through an expression. A mistake is found when the blueprint loads:

**YAML:**

A blueprint condition that uses anything else is refused when the blueprint is built, with the same message.

**Builder:**

```python
for text in ("payload.total @ 2", "x > 1", "open('orders.csv')"):
    try:
        Expression(text)
    except ValueError as error:
        print(error)
```

**Low-level:**

A low-level `Router` takes these conditions, as in [Route by a Condition](https://jaehyeon.me/desflow/latest/build-a-model/tasks-and-routes/task-flow-routing-rework/#route-by-a-condition), and a process can also decide in plain Python.

```text
'payload.total @ 2' uses the operator MatMult, which an expression cannot
'x > 1' uses the name 'x' (write payload.<field>, attr.<name>, level.<name>, users.<name>, queue.<name>, putters.<name>, getters.<name>, item.<field>, item, item_priority, arg.<name>, cause.<name>, unit.name, unit.speed, upstream.<field>, count(<store>), items(<store>), held(<resource>), waiting(<resource>), putting(<store>), getting(<store>), running(<task>), peek(), wait.<branch>.<part>, signal.<name>.<part>, process.<name>, registry["<path>"] or t), which an expression cannot
'open('orders.csv')' uses a Call other than count(<store>), items(<store>), has(attr.<name>), held, waiting, putting, getting, peek, running, members or abs, min, max, len, sum, sorted, range, any, all, str, int, float, bool, get_key, set_key, drop_key, round, floor, ceil, sqrt, exp, log, log10, sin, cos, tan, clamp, sumprod, prod, which an expression cannot
```

A few limits keep an expression from running for ever:

- One expression that makes more than 1,000,000 items in all stops the run.
- `%` on text and `**` with an integer power above 10000 are refused, and so is `**` with a negative base and a fractional exponent, `round(x, -n)` with a very large `n`, `clamp` with `low` above `high`, and an expression nested more than 200 levels.
- Text is allowed in the comparisons `==`, `!=`, `in` and `not in`, not in `<` or `>=`, and in indexes, list and mapping entries, `+` and the key functions.
- A var or a loop name cannot take a name that an expression already uses, such as `sum`.

______________________________________________________________________

## Full Files

Full files

```python
"""Three expressions that desflow refuses, with the message of each.

Run it with: python refused_expressions.py
"""

from desflow import Expression

for text in ("payload.total @ 2", "x > 1", "open('orders.csv')"):
    try:
        Expression(text)
    except ValueError as error:
        print(error)
```

```yaml
# Expressions: the constants pi and e, and clamp to keep a value inside a range.
#
# A shop sells round mirrors of three sizes. Each order's area follows from its radius,
# and its box is 2 cm wider than the mirror, in the widths the supplier has.
#
# Run it with: desflow run expression_functions.yaml

simulation: {sim_id: Shop, factor: 0, random_seed: 7}

egress:
  - {type: Console}

arrivals:
  orders: {gap: 10 min, max_events: 3, spawn: place_order}

tasks:
  place_order:
    vars:
      radius_cm: {gen: one_of, choices: [10, 15, 20]}
    payload:
      radius_cm: {gen: var, name: radius_cm}
      # The area of a circle, to a whole square centimetre
      area_cm2: {gen: expr, expr: "pi * radius_cm ** 2", decimals: 0}
      # The supplier's boxes are 25 to 40 cm wide
      box_cm: {gen: expr, expr: "clamp(2 * radius_cm + 2, 25, 40)"}
```
