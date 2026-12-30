# When to Use Which Form

**Use YAML whenever you can. Move to the builder when the file gets too complicated. Take the Low-level API last.**

[YAML or Python](../../get-started/yaml-or-python.md) introduces the three forms.

---

## Write It in YAML

### Data Without a Process

A table of customers has no queue and no packer. In YAML it is one line for each column:

```yaml title="docs/snippets/full/which-form/form_yaml_fits.yaml:data"
tasks:
  customer:
    payload:
      customer_id: {gen: sequence, start: 1}
      name: {gen: fake, method: name}
      town:
        gen: weighted
        options: {Sydney: 5, Perth: 2, Hobart: 1}
      email: {gen: fake, method: email}
      orders: {gen: integer, bounds: [0, 40]}
```

[Generators](../../generators/index.md) lists what a line can make.

### One YAML File for the Whole Model

This is a whole shop, with no Python:

```yaml title="docs/snippets/yaml/form_one_file.yaml"
# When to Use Which Form: a whole shop in one file, with no Python.
# Run it with: desflow run form_one_file.yaml
simulation: {sim_id: Shop, factor: 0, random_seed: 42}

resources:
  packers: {current_cap: 2, max_cap: 10}

services:
  packing: {dist: exponential, mean: 90 s}

arrivals:
  orders: {dist: exponential, mean: 1 min, spawn: pack_order}

tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

egress:
  - {type: Console}

run: {until: 1 h}
```

One command runs it on any machine:

```bash
desflow run form_one_file.yaml
```

It can be changed without programming. For a misspelt key such as `curent_cap`, `desflow check` names the line and the right word:

```text
Error: form_one_file.yaml:6: resources.packers.curent_cap: unknown key 'curent_cap'; did you mean 'current_cap'?
```

[Your editor](set-up-your-editor.md) marks it while you type.

**You can still use Python for a rule that is too hard for YAML.** The shipping fee depends on the town, the weight and the member level. Write it as a function in a file beside the YAML:

```python title="docs/snippets/full/which-form/form_rules.py:fee"
def shipping_fee(context, town, weight, member):
    """What an order pays for its delivery, in dollars."""
    if member == "gold":
        return 0
    if weight > 10:  # goes by truck
        return 25
    return 12 if town == "Perth" else 6
```

Then call it for that one field:

```yaml title="docs/snippets/full/which-form/form_yaml_fits.yaml:call"
payload:
  event_type: order_packed
  weight: {gen: attr, name: weight}
  # form_rules.shipping_fee(context, town, weight, member)
  fee:
    gen: call
    function: !python form_rules.shipping_fee
    kwargs:
      town: {gen: attr, name: town}
      weight: {gen: attr, name: weight}
      member: {gen: attr, name: member}
```

[Call Python from YAML](../custom-logic-in-code/call-python-from-yaml.md) has the details.

### A Model from an Event Log

`desflow discover` writes a model from the log of a process:

```bash
desflow discover orders.csv --case order_id --out shop.yaml
```

The command writes the model as a YAML file. Change it there. If you need Python later, `SimulationContext.from_yaml("shop.yaml")` loads the file, and you go on with the builder. [Example: Packing Line](../build-from-your-data/packing-line.md) has a full example.

---

## Write It with the Builder

Each example below gives the same values in both forms. With one such part in your file, [call a function for it](#one-yaml-file-for-the-whole-model). With two or more, move to the builder.

`desflow check` warns about an expression with more than 5 operations. It warns about three in the YAML below.

Every [command](../../cli/index.md#commands-and-model-forms) and the server work with both.

### Ranking and Scoring

The shop shows each visitor three products. It scores every product with a matrix.

In YAML:

```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml:ranking"
recommend:
  vars:
    x: {gen: attr, name: x}
    models: {gen: expr, expr: "registry['Shop.variables.models']"}
    names: {gen: expr, expr: "[name for name in models]"}
    expected: {gen: expr, expr: "[sumprod(models[p]['theta'], x) for p in models]"}
    uncertainty:
      gen: expr
      expr: "[sqrt(sumprod([sumprod(row, x) for row in models[p]['a_inv']], x)) for p
        in models]"
    ranked:
      gen: expr
      expr: "sorted([[-expected[n] - 0.5 * uncertainty[n], names[n]] for n in
        range(len(names))])"
  payload:
    shown: {gen: expr, expr: "[pair[1] for pair in ranked[:3]]"}
```

In Python:

```python title="docs/snippets/full/which-form/form_builder_fits.py:ranking"
def dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def score(model, x):
    """How much a visitor with the features x may like a product."""
    expected = dot(model["theta"], x)
    uncertainty = math.sqrt(dot([dot(row, x) for row in model["a_inv"]], x))
    return expected + 0.5 * uncertainty


def top_products(x):
    """The three products with the highest score."""
    return sorted(MODELS, key=lambda name: -score(MODELS[name], x))[:3]
```

```python title="docs/snippets/full/which-form/form_builder_fits.py:recommend"
@app.task()
def recommend(task_id, entity):
    return {"shown": top_products(entity.attributes["x"])}
```

You can test `score` with one product and a number that you worked out by hand. You cannot test one line of the YAML alone.

### Loops with a Calculated End

Each morning the shop plans the next three days, but nothing after day 7.

In YAML:

```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml:loop"
plan_week:
  wait:
    all:
      days:
        # The next three days, but none after day 7
        each: "range(min(8, int(t // 86400) + 1), min(8, int(t // 86400) + 4))"
        branch:
          task: plan_day
          args:
            day: {gen: expr, expr: each.value}
  payload: {event_type: week_planned}
plan_day:
  payload:
    plan_for_day: {gen: expr, expr: arg.day}
```

In Python:

```python title="docs/snippets/full/which-form/form_builder_fits.py:loop"
@app.task()
def plan_week(task_id, entity):
    tomorrow = int(app.env.now // DAY) + 1
    for day in range(tomorrow, tomorrow + 3):
        if day <= 7:
            app.env.publish_event(entity.key, {"plan_for_day": day})
    return {"event_type": "week_planned"}
```

### More Than the Last Value

The fridge sends its temperature each hour. An alarm rings once when the mean of the last five readings goes above 5 degrees.

In YAML, `gen: previous` reads only the last record of a task. So each record must carry the five readings, and whether it was too warm:

```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml:memory"
read_fridge:
  vars:
    temperature: {gen: attr, name: temperature}
    before: {gen: previous, path: last_five, default: []}
    was_too_warm: {gen: previous, path: too_warm, default: false}
    last_five: {gen: expr, expr: "(before + [temperature])[-5:]"}
    too_warm: {gen: expr, expr: len(last_five) == 5 and sum(last_five) / 5 > 5}
  payload:
    temperature: {gen: var, name: temperature}
    alarm: {gen: expr, expr: too_warm and not was_too_warm}
    # Only here so that the next reading can find them
    last_five: {gen: var, name: last_five}
    too_warm: {gen: var, name: too_warm}
```

In Python, an object remembers them, and the record holds only what you want to send:

```python title="docs/snippets/full/which-form/form_builder_fits.py:memory"
class FridgeAlarm:
    """Rings when the mean of the last five readings goes above 5 degrees."""

    def __init__(self):
        self.last_five = deque(maxlen=5)
        self.too_warm = False

    def rings(self, temperature):
        was_too_warm = self.too_warm
        self.last_five.append(temperature)
        self.too_warm = len(self.last_five) == 5 and sum(self.last_five) / 5 > 5
        return self.too_warm and not was_too_warm
```

```python title="docs/snippets/full/which-form/form_builder_fits.py:fridge"
alarm = FridgeAlarm()

@app.task()
def read_fridge(task_id, entity):
    temperature = entity.attributes["temperature"]
    return {"temperature": temperature, "alarm": alarm.rings(temperature)}
```

**If you need only the last value, stay in YAML.** `gen: previous` reads it in one line, as [Build on the Last Value](../../generate-and-send-data/fields-and-values/build-on-the-last-value.md) shows.

### Rules That Grow in Number

In this example, gold members get a light parcel sooner, free and with more points. The mug is recalled from day 2, and the lamp on day 4.

In YAML, the same condition stands in three fields, and each new recall makes a line longer:

```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml:orders"
order:
  payload:
    product: {gen: attr, name: product}
    # The mug is recalled from day 2, and the lamp on day 4 only
    recalled:
      gen: expr
      expr: "(attr.product == 'mug' and t >= 172800) or (attr.product == 'lamp' and
        345600 <= t < 432000)"
    fee: {gen: expr, expr: "0 if attr.member == 'gold' and attr.weight < 5 else 9"}
    days: {gen: expr, expr: "1 if attr.member == 'gold' and attr.weight < 5 else 3"}
    points:
      gen: expr
      expr: "20 if attr.member == 'gold' and attr.weight < 5 else 5"
```

In Python, each rule stands once, and a new recall is one more entry in the table:

```python title="docs/snippets/full/which-form/form_builder_fits.py:rules"
# The first and the last day on which each product may not be sold
RECALLS = {"mug": (2, 999), "lamp": (4, 4)}


def is_recalled(product, day):
    first, last = RECALLS.get(product, (0, -1))
    return first <= day <= last


def delivery(member, weight):
    """The fee and the days of a delivery, and the points the customer gets."""
    if member == "gold" and weight < 5:
        return {"fee": 0, "days": 1, "points": 20}
    return {"fee": 9, "days": 3, "points": 5}
```

### Most Fields Call Python

One field that calls a function can stay in YAML. Here all three do, and the YAML only passes values to Python:

```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml:calls"
send_parcel:
  payload:
    box:
      gen: call
      function: !python form_rules.box_for
      kwargs:
        weight: {gen: attr, name: weight}
    carrier:
      gen: call
      function: !python form_rules.carrier_for
      kwargs:
        town: {gen: attr, name: town}
        weight: {gen: attr, name: weight}
    arrives_in:
      gen: call
      function: !python form_rules.days_for
      kwargs:
        town: {gen: attr, name: town}
        weight: {gen: attr, name: weight}
```

In Python, the same task calls them directly:

```python title="docs/snippets/full/which-form/form_builder_fits.py:calls"
@app.task()
def send_parcel(task_id, entity):
    town, weight = entity.attributes["town"], entity.attributes["weight"]
    return {
        "box": box_for(weight),
        "carrier": carrier_for(town, weight),
        "arrives_in": days_for(town, weight),
    }
```

---

## Write It with the Low-level API

Two cases need it.

**An existing SimPy program.** Change the line that makes the environment, and keep the rest:

```python title="docs/snippets/full/which-form/simpy_shop.py:port"
def __init__(self, run_number):
    self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
    self.random = random.Random(run_number)
    self.packers = simpy.Resource(self.env, capacity=G.packers)
    self.waits = []
```

It gives the same numbers as before. [Coming from SimPy](../../reference/simpy/coming-from-simpy.md) goes on from here.

**Full control of every step**, such as which records are written and when. You then write the queueing, the records and the statistics yourself.

**One unusual wait is not a reason.** The builder runs [a SimPy process of your own](../custom-logic-in-code/processes.md) beside its tasks.

---

## Full Files

??? example "Data Without a Process"

    ```yaml title="docs/snippets/full/which-form/form_yaml_fits.yaml"
    # A shop that is easy to read as a file. Needs form_rules.py
    # beside it. Run it with: desflow run form_yaml_fits.yaml
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: 2, max_cap: 10}

    services:
      packing: {dist: exponential, mean: 1 min}

    arrivals:
      orders:
        dist: exponential
        mean: 1 min
        spawn: pack_order
        attributes:
          town: {gen: one_of, choices: [Perth, Sydney]}
          weight: {gen: uniform, low: 0.5, high: 12, decimals: 1}
          member: {gen: one_of, choices: [basic, gold]}
      customers: {gap: 0, max_events: 3, spawn: customer}

    tasks:
      customer:
        payload:
          customer_id: {gen: sequence, start: 1}
          name: {gen: fake, method: name}
          town:
            gen: weighted
            options: {Sydney: 5, Perth: 2, Hobart: 1}
          email: {gen: fake, method: email}
          orders: {gen: integer, bounds: [0, 40]}
      pack_order:
        service: packing
        resource: packers
        payload:
          event_type: order_packed
          weight: {gen: attr, name: weight}
          # form_rules.shipping_fee(context, town, weight, member)
          fee:
            gen: call
            function: !python form_rules.shipping_fee
            kwargs:
              town: {gen: attr, name: town}
              weight: {gen: attr, name: weight}
              member: {gen: attr, name: member}

    egress:
      - {type: Console}

    run: {until: 10 min}
    ```

    ```python title="docs/snippets/full/which-form/form_rules.py"
    """The rules that form_yaml_fits.yaml and form_builder_fits.yaml call."""


    def shipping_fee(context, town, weight, member):
        """What an order pays for its delivery, in dollars."""
        if member == "gold":
            return 0
        if weight > 10:  # goes by truck
            return 25
        return 12 if town == "Perth" else 6


    def box_for(context, weight):
        """The box of a parcel."""
        return "small" if weight < 2 else "large"


    def carrier_for(context, town, weight):
        """Who takes the parcel."""
        if weight > 10:
            return "truck"
        return "plane" if town == "Perth" else "van"


    def days_for(context, town, weight):
        """The days until the parcel arrives."""
        return {"truck": 6, "plane": 2, "van": 1}[carrier_for(context, town, weight)]
    ```

??? example "One YAML File for the Whole Model"

    ```yaml title="docs/snippets/yaml/form_one_file.yaml"
    # When to Use Which Form: a whole shop in one file, with no Python.
    # Run it with: desflow run form_one_file.yaml
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: 2, max_cap: 10}

    services:
      packing: {dist: exponential, mean: 90 s}

    arrivals:
      orders: {dist: exponential, mean: 1 min, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    egress:
      - {type: Console}

    run: {until: 1 h}
    ```

??? example "A Model from an Event Log"

    ```text title="docs/snippets/full/which-form/orders.csv"
    order_id,activity,start_time,end_time,resource
    A1001,check,2026-10-05T09:00:00+00:00,2026-10-05T09:02:00+00:00,ana
    A1001,pack,2026-10-05T09:03:00+00:00,2026-10-05T09:08:00+00:00,ben
    A1001,ship,2026-10-05T09:11:00+00:00,2026-10-05T09:12:00+00:00,ana
    A1002,check,2026-10-05T09:06:00+00:00,2026-10-05T09:08:00+00:00,ana
    A1002,pack,2026-10-05T09:09:00+00:00,2026-10-05T09:15:00+00:00,ben
    A1002,ship,2026-10-05T09:17:00+00:00,2026-10-05T09:18:00+00:00,ana
    A1003,check,2026-10-05T09:15:00+00:00,2026-10-05T09:17:00+00:00,ana
    A1003,pack,2026-10-05T09:18:00+00:00,2026-10-05T09:22:00+00:00,ben
    A1003,ship,2026-10-05T09:26:00+00:00,2026-10-05T09:27:00+00:00,ana
    A1004,check,2026-10-05T09:21:00+00:00,2026-10-05T09:23:00+00:00,ana
    A1004,pack,2026-10-05T09:24:00+00:00,2026-10-05T09:29:00+00:00,ben
    A1004,ship,2026-10-05T09:32:00+00:00,2026-10-05T09:33:00+00:00,ana
    A1005,check,2026-10-05T09:32:00+00:00,2026-10-05T09:34:00+00:00,ana
    A1005,pack,2026-10-05T09:35:00+00:00,2026-10-05T09:41:00+00:00,ben
    A1005,ship,2026-10-05T09:43:00+00:00,2026-10-05T09:44:00+00:00,ana
    A1006,check,2026-10-05T09:38:00+00:00,2026-10-05T09:40:00+00:00,ana
    A1006,pack,2026-10-05T09:41:00+00:00,2026-10-05T09:45:00+00:00,ben
    A1006,ship,2026-10-05T09:49:00+00:00,2026-10-05T09:50:00+00:00,ana
    A1007,check,2026-10-05T09:50:00+00:00,2026-10-05T09:52:00+00:00,ana
    A1007,pack,2026-10-05T09:53:00+00:00,2026-10-05T09:58:00+00:00,ben
    A1007,ship,2026-10-05T10:01:00+00:00,2026-10-05T10:02:00+00:00,ana
    A1008,check,2026-10-05T09:57:00+00:00,2026-10-05T09:59:00+00:00,ana
    A1008,pack,2026-10-05T10:00:00+00:00,2026-10-05T10:06:00+00:00,ben
    A1008,ship,2026-10-05T10:08:00+00:00,2026-10-05T10:09:00+00:00,ana
    ```

??? example "Write It with the Builder"

    ```yaml title="docs/snippets/full/which-form/form_builder_fits.yaml"
    # Five things that make a file hard to read. form_builder_fits.py is the same shop in
    # Python, with the same values. Needs form_rules.py beside it.
    # Run it with: desflow run form_builder_fits.yaml
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    variables:
      # What the shop has learned of each product: its weights and an uncertainty matrix
      models:
        mug: {theta: [0.2, 0.1, 0.4], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 1]]}
        lamp: {theta: [0.5, 0.0, 0.1], a_inv: [[1, 0, 0], [0, 2, 0], [0, 0, 1]]}
        rug: {theta: [0.1, 0.3, 0.3], a_inv: [[3, 0, 0], [0, 1, 0], [0, 0, 1]]}
        vase: {theta: [0.0, 0.6, 0.2], a_inv: [[1, 0, 0], [0, 1, 0], [0, 0, 2]]}

    arrivals:
      visits:
        gap: 6 h
        max_events: 4
        spawn: recommend
        attributes:
          x:
            gen: repeat
            times: 3
            value: {gen: uniform, low: 0, high: 1, decimals: 3}
      mornings: {gap: 1 day, max_events: 6, spawn: plan_week}
      readings:
        gap: 1 h
        max_events: 24
        spawn: read_fridge
        attributes:
          temperature: {gen: uniform, low: 2, high: 8, decimals: 1}
      parcels:
        gap: 8 h
        max_events: 6
        spawn: send_parcel
        attributes:
          town: {gen: one_of, choices: [Perth, Sydney]}
          weight: {gen: uniform, low: 0.5, high: 12, decimals: 1}
      orders:
        gap: 10 h
        max_events: 12
        spawn: order
        attributes:
          product: {gen: one_of, choices: [mug, lamp]}
          member: {gen: one_of, choices: [basic, gold]}
          weight: {gen: uniform, low: 0.5, high: 9, decimals: 1}

    tasks:
      recommend:
        vars:
          x: {gen: attr, name: x}
          models: {gen: expr, expr: "registry['Shop.variables.models']"}
          names: {gen: expr, expr: "[name for name in models]"}
          expected: {gen: expr, expr: "[sumprod(models[p]['theta'], x) for p in models]"}
          uncertainty:
            gen: expr
            expr: "[sqrt(sumprod([sumprod(row, x) for row in models[p]['a_inv']], x)) for p
              in models]"
          ranked:
            gen: expr
            expr: "sorted([[-expected[n] - 0.5 * uncertainty[n], names[n]] for n in
              range(len(names))])"
        payload:
          shown: {gen: expr, expr: "[pair[1] for pair in ranked[:3]]"}
      plan_week:
        wait:
          all:
            days:
              # The next three days, but none after day 7
              each: "range(min(8, int(t // 86400) + 1), min(8, int(t // 86400) + 4))"
              branch:
                task: plan_day
                args:
                  day: {gen: expr, expr: each.value}
        payload: {event_type: week_planned}
      plan_day:
        payload:
          plan_for_day: {gen: expr, expr: arg.day}
      read_fridge:
        vars:
          temperature: {gen: attr, name: temperature}
          before: {gen: previous, path: last_five, default: []}
          was_too_warm: {gen: previous, path: too_warm, default: false}
          last_five: {gen: expr, expr: "(before + [temperature])[-5:]"}
          too_warm: {gen: expr, expr: len(last_five) == 5 and sum(last_five) / 5 > 5}
        payload:
          temperature: {gen: var, name: temperature}
          alarm: {gen: expr, expr: too_warm and not was_too_warm}
          # Only here so that the next reading can find them
          last_five: {gen: var, name: last_five}
          too_warm: {gen: var, name: too_warm}
      order:
        payload:
          product: {gen: attr, name: product}
          # The mug is recalled from day 2, and the lamp on day 4 only
          recalled:
            gen: expr
            expr: "(attr.product == 'mug' and t >= 172800) or (attr.product == 'lamp' and
              345600 <= t < 432000)"
          fee: {gen: expr, expr: "0 if attr.member == 'gold' and attr.weight < 5 else 9"}
          days: {gen: expr, expr: "1 if attr.member == 'gold' and attr.weight < 5 else 3"}
          points:
            gen: expr
            expr: "20 if attr.member == 'gold' and attr.weight < 5 else 5"
      send_parcel:
        payload:
          box:
            gen: call
            function: !python form_rules.box_for
            kwargs:
              weight: {gen: attr, name: weight}
          carrier:
            gen: call
            function: !python form_rules.carrier_for
            kwargs:
              town: {gen: attr, name: town}
              weight: {gen: attr, name: weight}
          arrives_in:
            gen: call
            function: !python form_rules.days_for
            kwargs:
              town: {gen: attr, name: town}
              weight: {gen: attr, name: weight}

    egress:
      - {type: Console}

    run: {until: 6 days}
    ```

    ```python title="docs/snippets/full/which-form/form_rules.py"
    """The rules that form_yaml_fits.yaml and form_builder_fits.yaml call."""


    def shipping_fee(context, town, weight, member):
        """What an order pays for its delivery, in dollars."""
        if member == "gold":
            return 0
        if weight > 10:  # goes by truck
            return 25
        return 12 if town == "Perth" else 6


    def box_for(context, weight):
        """The box of a parcel."""
        return "small" if weight < 2 else "large"


    def carrier_for(context, town, weight):
        """Who takes the parcel."""
        if weight > 10:
            return "truck"
        return "plane" if town == "Perth" else "van"


    def days_for(context, town, weight):
        """The days until the parcel arrives."""
        return {"truck": 6, "plane": 2, "van": 1}[carrier_for(context, town, weight)]
    ```

    ```python title="docs/snippets/full/which-form/form_builder_fits.py"
    """The shop of form_builder_fits.yaml in Python.

    Each rule that made the file hard to read is a function here. The records have the same
    values as those of the file. Run it with: python form_builder_fits.py
    """

    import logging
    import math
    from collections import deque

    from desflow import ConsoleEgress, SimulationContext
    from desflow.values import generator

    HOUR, DAY = 3600, 86400

    # What the shop has learned of each product: its weights and an uncertainty matrix
    MODELS = {
        "mug": {"theta": [0.2, 0.1, 0.4], "a_inv": [[1, 0, 0], [0, 1, 0], [0, 0, 1]]},
        "lamp": {"theta": [0.5, 0.0, 0.1], "a_inv": [[1, 0, 0], [0, 2, 0], [0, 0, 1]]},
        "rug": {"theta": [0.1, 0.3, 0.3], "a_inv": [[3, 0, 0], [0, 1, 0], [0, 0, 1]]},
        "vase": {"theta": [0.0, 0.6, 0.2], "a_inv": [[1, 0, 0], [0, 1, 0], [0, 0, 2]]},
    }


    def dot(a, b):
        return sum(x * y for x, y in zip(a, b))


    def score(model, x):
        """How much a visitor with the features x may like a product."""
        expected = dot(model["theta"], x)
        uncertainty = math.sqrt(dot([dot(row, x) for row in model["a_inv"]], x))
        return expected + 0.5 * uncertainty


    def top_products(x):
        """The three products with the highest score."""
        return sorted(MODELS, key=lambda name: -score(MODELS[name], x))[:3]


    # The first and the last day on which each product may not be sold
    RECALLS = {"mug": (2, 999), "lamp": (4, 4)}


    def is_recalled(product, day):
        first, last = RECALLS.get(product, (0, -1))
        return first <= day <= last


    def delivery(member, weight):
        """The fee and the days of a delivery, and the points the customer gets."""
        if member == "gold" and weight < 5:
            return {"fee": 0, "days": 1, "points": 20}
        return {"fee": 9, "days": 3, "points": 5}


    def box_for(weight):
        """The box of a parcel."""
        return "small" if weight < 2 else "large"


    def carrier_for(town, weight):
        """Who takes the parcel."""
        if weight > 10:
            return "truck"
        return "plane" if town == "Perth" else "van"


    def days_for(town, weight):
        """The days until the parcel arrives."""
        return {"truck": 6, "plane": 2, "van": 1}[carrier_for(town, weight)]


    class FridgeAlarm:
        """Rings when the mean of the last five readings goes above 5 degrees."""

        def __init__(self):
            self.last_five = deque(maxlen=5)
            self.too_warm = False

        def rings(self, temperature):
            was_too_warm = self.too_warm
            self.last_five.append(temperature)
            self.too_warm = len(self.last_five) == 5 and sum(self.last_five) / 5 > 5
            return self.too_warm and not was_too_warm


    def build_shop(sink=None):
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_egress(sink or ConsoleEgress())
        number = {"gen": "uniform", "low": 0, "high": 1, "decimals": 3}
        app.add_arrival(
            "visits",
            gap=6 * HOUR,
            max_events=4,
            spawn="recommend",
            attributes={"x": generator({"gen": "repeat", "times": 3, "value": number})},
        )
        app.add_arrival("mornings", gap=DAY, max_events=6, spawn="plan_week")
        app.add_arrival(
            "orders",
            gap=10 * HOUR,
            max_events=12,
            spawn="order",
            attributes={
                "product": generator({"gen": "one_of", "choices": ["mug", "lamp"]}),
                "member": generator({"gen": "one_of", "choices": ["basic", "gold"]}),
                "weight": generator(
                    {"gen": "uniform", "low": 0.5, "high": 9, "decimals": 1}
                ),
            },
        )
        app.add_arrival(
            "readings",
            gap=HOUR,
            max_events=24,
            spawn="read_fridge",
            attributes={
                "temperature": generator(
                    {"gen": "uniform", "low": 2, "high": 8, "decimals": 1}
                )
            },
        )
        app.add_arrival(
            "parcels",
            gap=8 * HOUR,
            max_events=6,
            spawn="send_parcel",
            attributes={
                "town": generator({"gen": "one_of", "choices": ["Perth", "Sydney"]}),
                "weight": generator(
                    {"gen": "uniform", "low": 0.5, "high": 12, "decimals": 1}
                ),
            },
        )

        @app.task()
        def recommend(task_id, entity):
            return {"shown": top_products(entity.attributes["x"])}


        @app.task()
        def plan_week(task_id, entity):
            tomorrow = int(app.env.now // DAY) + 1
            for day in range(tomorrow, tomorrow + 3):
                if day <= 7:
                    app.env.publish_event(entity.key, {"plan_for_day": day})
            return {"event_type": "week_planned"}


        @app.task()
        def order(task_id, entity):
            product, member, weight = (
                entity.attributes[name] for name in ("product", "member", "weight")
            )
            return {
                "product": product,
                "recalled": is_recalled(product, app.env.now // DAY),
                **delivery(member, weight),
            }


        alarm = FridgeAlarm()

        @app.task()
        def read_fridge(task_id, entity):
            temperature = entity.attributes["temperature"]
            return {"temperature": temperature, "alarm": alarm.rings(temperature)}


        @app.task()
        def send_parcel(task_id, entity):
            town, weight = entity.attributes["town"], entity.attributes["weight"]
            return {
                "box": box_for(weight),
                "carrier": carrier_for(town, weight),
                "arrives_in": days_for(town, weight),
            }

        return app


    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        build_shop().run(until=6 * DAY)
    ```

??? example "Write It with the Low-level API"

    ```python title="docs/snippets/full/which-form/simpy_shop.py"
    """A SimPy program that runs on desflow's environment: only one line has changed.

    One packer, an order every 2 seconds on average, and 1.5 seconds of packing. It prints
    the mean wait of an order in each of 3 runs.
    Run it with: python simpy_shop.py
    """

    import random
    import statistics

    import simpy

    from desflow import DynamicRealtimeEnvironment


    class G:
        """Global parameters: read as G.packers, never instantiated."""

        arrival_mean = 2.0  # seconds between orders
        pack_time = 1.5  # seconds to pack an order
        packers = 1
        run_length = 3600  # seconds


    class Model:
        """One run of the shop."""

        def __init__(self, run_number):
            self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
            self.random = random.Random(run_number)
            self.packers = simpy.Resource(self.env, capacity=G.packers)
            self.waits = []


        def generate_orders(self):
            while True:
                self.env.process(self.pack_order())
                yield self.env.timeout(self.random.expovariate(1 / G.arrival_mean))

        def pack_order(self):
            arrived = self.env.now
            with self.packers.request() as request:
                yield request
                self.waits.append(self.env.now - arrived)
                yield self.env.timeout(G.pack_time)

        def run(self):
            self.env.process(self.generate_orders())
            self.env.run(until=G.run_length)
            return statistics.mean(self.waits)


    if __name__ == "__main__":
        for run_number in range(3):
            print(f"run {run_number}: mean wait {Model(run_number).run():.2f} s")
    ```
