# When to Use Which Form

**Use YAML whenever you can. Move to the builder when the file gets too complicated. Take the Low-level API last.**

[YAML or Python](index.md) introduces the three forms.

---

## Write It in YAML

### You Need Data, Not a Process

A table of customers has no queue and no packer. In YAML it is one line for each column:

```yaml title="docs/snippets/yaml/form_yaml_fits.yaml:data"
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

### You Want One YAML File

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

Run it with one command, and send the file to a colleague, who runs it the same way:

```bash
desflow run form_one_file.yaml
```

People who do not program can change it too. Somebody types `curent_cap`, and `desflow check` names the line and the right word:

```text
Error: form_one_file.yaml:6: resources.packers.curent_cap: unknown key 'curent_cap'; did you mean 'current_cap'?
```

[Your editor](../../how-to/tools/set-up-your-editor.md) marks it while they type.

**You can still use Python for a rule that is too hard for YAML.** The shipping fee depends on the town, the weight and the member level. Write it as a function in a file beside the YAML:

```python title="docs/snippets/yaml/form_rules.py:fee"
def shipping_fee(context, town, weight, member):
    """What an order pays for its delivery, in dollars."""
    if member == "gold":
        return 0
    if weight > 10:  # goes by truck
        return 25
    return 12 if town == "Perth" else 6
```

Then call it for that one field:

```yaml title="docs/snippets/yaml/form_yaml_fits.yaml:call"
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

[Call Python from YAML](../../how-to/tools/yaml-advanced.md) has the details.

### You Start from an Event Log

You have a log of what happened to each order, and want a model of it:

```bash
desflow discover orders.csv --case order_id --out shop.yaml
```

The command writes the model as a YAML file. Change it there. If you need Python later, `SimulationContext.from_yaml("shop.yaml")` loads the file, and you go on with the builder. [Build a Model from a Log](../../how-to/analysis/build-from-a-log.md) has a full example.

---

## Write It with the Builder

Each example below gives the same values in both forms. With one such part in your file, [call a function for it](#you-want-one-yaml-file). With two or more, move to the builder.

`desflow check` helps you see it: it warns about an expression with more than 5 operations. It warns about three in the YAML below.

You give up `--var` and `--watch` of `desflow run`. `desflow check`, `desflow test`, `desflow explain`, experiments and the server work with both.

### You Rank or Score Things

The shop shows each visitor three products. It scores every product with a matrix.

In YAML:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:ranking"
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

```python title="docs/snippets/pages/form_builder_fits.py:ranking"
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

```python title="docs/snippets/pages/form_builder_fits.py:recommend"
@app.task()
def recommend(task_id, entity):
    return {"shown": top_products(entity.attributes["x"])}
```

You can test `score` with one product and a number that you worked out by hand. You cannot test one line of the YAML alone.

### You Need a Loop and Work Out Where It Ends

Each morning the shop plans the next three days, but nothing after day 7.

In YAML:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:loop"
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

```python title="docs/snippets/pages/form_builder_fits.py:loop"
@app.task()
def plan_week(task_id, entity):
    tomorrow = int(app.env.now // DAY) + 1
    for day in range(tomorrow, tomorrow + 3):
        if day <= 7:
            app.env.publish_event(entity.key, {"plan_for_day": day})
    return {"event_type": "week_planned"}
```

### You Need More Than the Last Value

The fridge sends its temperature each hour. An alarm rings once when the mean of the last five readings goes above 5 degrees.

In YAML, `gen: previous` reads only the last record of a task. So each record must carry the five readings, and whether it was too warm:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:memory"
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

```python title="docs/snippets/pages/form_builder_fits.py:memory"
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

```python title="docs/snippets/pages/form_builder_fits.py:fridge"
alarm = FridgeAlarm()

@app.task()
def read_fridge(task_id, entity):
    temperature = entity.attributes["temperature"]
    return {"temperature": temperature, "alarm": alarm.rings(temperature)}
```

**If you need only the last value, stay in YAML.** `gen: previous` reads it in one line, as [Build on the Last Value](../../how-to/generate-data/build-on-the-last-value.md) shows.

### Your Rules Keep Growing

Gold members get a light parcel sooner, free and with more points. The mug is recalled from day 2, and the lamp on day 4.

In YAML, the same condition stands in three fields, and each new recall makes a line longer:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:orders"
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

```python title="docs/snippets/pages/form_builder_fits.py:rules"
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

One field that calls a function is fine. Here all three do, and the YAML only passes values to Python:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:calls"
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

```python title="docs/snippets/pages/form_builder_fits.py:calls"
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

Take it for one of these two reasons.

**You already have a SimPy program.** Change the line that makes the environment, and keep the rest:

```python title="docs/snippets/pages/coming_from_simpy.py:port"
def __init__(self, run_number):
    self.env = DynamicRealtimeEnvironment(factor=0)  # was simpy.Environment()
    self.random = random.Random(run_number)
    self.packers = simpy.Resource(self.env, capacity=G.packers)
    self.waits = []
```

It gives the same numbers as before. [Coming from SimPy](../../simpy/coming-from-simpy.md) goes on from here.

**You control every step yourself**, such as which records are written and when. You then write the queueing, the records and the statistics yourself.

**One unusual wait is not a reason.** The builder runs [a SimPy process of your own](../tasks-and-processes/processes.md) beside its tasks.
