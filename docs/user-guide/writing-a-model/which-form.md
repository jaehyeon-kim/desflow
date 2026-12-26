# When to Use Which Form

**Use YAML whenever you can. Move to the builder when the file gets too complicated. Take the Low-level API last.** This page shows what "too complicated" looks like, in files that you can run.

[YAML or Python](index.md) introduces the three forms.

---

## Write It in YAML

Each of these is easier in a file than in a program.

### You Change a Number and Run Again

How long do orders wait with two packers, and with three? Give the number a name in the file:

```yaml title="docs/snippets/yaml/form_yaml_fits.yaml:number"
resources:
  packers: {current_cap: "${PACKERS:-2}", max_cap: 10}
```

Then change it without opening the file:

```bash
desflow run form_yaml_fits.yaml --var PACKERS=3
```

`--var` does not work with a Python file. On the server, an assistant can also [save a copy with other numbers](../../server/ai-agents.md#let-an-agent-add-simulations), and only of a YAML file.

### You Need Data, Not a Process

A table of customers has no queue and no packer. In a file it is one line for each column:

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

[Generators](../../generators/index.md) lists what a line can make. The builder takes the same generators, but each one must be wrapped in `generator(...)` or a `Template`.

### One File Runs on Your Laptop and in Production

The address of the broker comes from the environment. Without one, the file uses your laptop's:

```yaml title="docs/snippets/yaml_build/form_broker.yaml:broker"
egress:
  - type: Kafka
    config:
      telemetry_topic: shop-telemetry
      event_topic: shop-orders
      bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
```

You deploy the file and the desflow image, and there is no Python project to build.

### People Who Do Not Program Change It

Somebody types `curent_cap`. `desflow check shop.yaml` finds it before a run, with the line and the right name:

```text
Error: shop.yaml:7: resources.packers.curent_cap: unknown key 'curent_cap'; did you mean 'current_cap'?
```

[Your editor](../../how-to/tools/set-up-your-editor.md) marks it while they type.

### A Tool or an Assistant Writes It

[`desflow discover`](../../cli/discover.md) turns an event log into a YAML file, and [`desflow fit`](../../cli/fit.md) writes a distribution that your file can include. An assistant can [write the whole file](../../ai/draft-a-model.md).

You can also run a file that somebody sent you with less risk. A YAML file without `!python` cannot run code of its own. A Python file runs its code as soon as it is loaded. Read a YAML file too before you run it: with `${NAME}` it can read a variable of your computer, such as a password, and send it to the address of a sink.

### One Field Needs Python

The shipping fee depends on the town, the weight and the member level. Write that one rule as a function:

```python title="docs/snippets/yaml/form_rules.py:fee"
def shipping_fee(context, town, weight, member):
    """What an order pays for its delivery, in dollars."""
    if member == "gold":
        return 0
    if weight > 10:  # goes by truck
        return 25
    return 12 if town == "Perth" else 6
```

Everything else stays in the file:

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

[Call Python from YAML](../../how-to/tools/yaml-advanced.md) has the details. When most fields look like `fee`, the file only passes values to Python, and the builder is shorter.

---

## Write It with the Builder

Each part below runs, and gives the same values in both forms. A good file can have one such part: call a function for it, as above. With two or more, move to the builder.

`desflow check` helps you see it. It warns about an expression with more than 5 operations, and it warns about two in this file.

You give up `--var` and `--watch` of `desflow run`. `desflow check`, `desflow test`, `desflow explain`, experiments and the server work with both.

### An Expression Ranks or Multiplies Lists

The shop shows each visitor three products. It scores every product with a matrix:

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

You can test `score` with one product and a number that you worked out by hand. You cannot test one line of the file alone.

### An Expression Works Out Where a Loop Starts and Ends

Each morning the shop plans the next three days, but nothing after day 7:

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

### Attributes Only Remember the Last Value

Each reading of the fridge follows from the one before. The file must carry three attributes, read each of them and write each of them back:

In YAML:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:memory"
read_fridge:
  service_time: 3600
  vars:
    temperature: {gen: expr, expr: attr.last_temperature + 0.2 * attr.last_power}
    humidity: {gen: expr, expr: attr.last_humidity - 0.5 * attr.last_temperature}
    power: {gen: expr, expr: attr.last_power + 0.01 * attr.last_humidity}
  payload:
    temperature: {gen: expr, expr: temperature, decimals: 2}
    humidity: {gen: expr, expr: humidity, decimals: 2}
    power: {gen: expr, expr: power, decimals: 2}
  set:
    last_temperature: {gen: var, name: temperature}
    last_humidity: {gen: var, name: humidity}
    last_power: {gen: var, name: power}
  next:
    when:
      - {condition: t < 14400, task: read_fridge}
```

In Python:

```python title="docs/snippets/pages/form_builder_fits.py:memory"
def watch_fridge(context):
    """Reads the fridge each hour. Every reading follows from the one before."""
    temperature, humidity, power = 4, 60, 1.5
    for hour in range(1, 5):
        yield context.env.timeout(HOUR)
        temperature, humidity, power = (
            temperature + 0.2 * power,
            humidity - 0.5 * temperature,
            power + 0.01 * humidity,
        )
        reading = {"temperature": temperature, "humidity": humidity, "power": power}
        value = {name: round(number, 2) for name, number in reading.items()}
        context.env.publish_event("fridge", value, task="read_fridge", instance=hour)
```

Here they are three variables.

### Names and Dates Are Inside an Expression

The mug is recalled from day 2, and the lamp on day 4. The file counts in seconds, and each new recall makes the line longer:

In YAML:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:orders"
order:
  payload:
    product: {gen: attr, name: product}
    # The mug is recalled from day 2, and the lamp on day 4 only
    recalled:
      gen: expr
      expr: "(attr.product == 'mug' and t >= 172800) or (attr.product == 'lamp' and
        345600 <= t < 432000)"
```

In Python:

```python title="docs/snippets/pages/form_builder_fits.py:recalls"
# The first and the last day on which each product may not be sold
RECALLS = {"mug": (2, 999), "lamp": (4, 4)}


def is_recalled(product, day):
    first, last = RECALLS.get(product, (0, -1))
    return first <= day <= last
```

A new recall is one more entry in the table.

### One Condition Stands in Several Fields

Gold members get a light parcel sooner, free and with more points:

In YAML:

```yaml title="docs/snippets/yaml/form_builder_fits.yaml:repeated"
fee: {gen: expr, expr: "0 if attr.member == 'gold' and attr.weight < 5 else 9"}
days: {gen: expr, expr: "1 if attr.member == 'gold' and attr.weight < 5 else 3"}
points:
  gen: expr
  expr: "20 if attr.member == 'gold' and attr.weight < 5 else 5"
```

In Python:

```python title="docs/snippets/pages/form_builder_fits.py:delivery"
def delivery(member, weight):
    """The fee and the days of a delivery, and the points the customer gets."""
    if member == "gold" and weight < 5:
        return {"fee": 0, "days": 1, "points": 20}
    return {"fee": 9, "days": 3, "points": 5}
```

In YAML, a var can hold the condition once, but every field keeps its own `if`. A second rule, such as one for heavy parcels, doubles them all. In Python it is two more lines.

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

**You need every step under your own control**, such as which records are written and when. You then write the queueing, the records and the statistics yourself.

**One unusual wait is not a reason.** The builder runs a SimPy process of your own beside its tasks, as `watch_fridge` above does.
