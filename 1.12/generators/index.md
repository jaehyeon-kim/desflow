# Generators

A record needs values: an id, a name, a price, a time. A generator makes a new one each time. There are about 40 kinds, from a random number to a row of your own file. Find the one you need in the table below; each has a page with an example that you can run.

## What a Generator Is

Write a mapping with the key `gen` in place of a value:

```text
payload:
  channel: web                               # always the same
  quantity: {gen: integer, bounds: [1, 6]}   # a new number for each order
```

You can do this in a task's `payload`, in an arrival's `attributes`, and inside another generator.

**In the Builder,** a task returns the same mapping in a [`Template`](https://jaehyeon.me/desflow/latest/reference/api/values/#desflow.values.Template), and a gap, a key or an attribute takes it in [`generator(...)`](https://jaehyeon.me/desflow/latest/reference/api/values/#desflow.values.generator). A Builder task that `lookup`, `previous` or `aggregate` reads needs `history=`, the number of records to keep.

**The low-level API has no generators.** You draw each value in Python, with the random numbers of a [`Sampler`](https://jaehyeon.me/desflow/latest/reference/api/environment/#desflow.Sampler). Each page shows how, and gets the same values.

**The same seed gives the same values.** Each generator has random numbers of its own, so a new field changes no other field. Only in a list, a new item changes the items after it.

## Choose a Kind

| Group            | Kind                                                                                            | Use it for                                                                                                                   |
| ---------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| Random Numbers   | [`integer`](https://jaehyeon.me/desflow/latest/generators/random-numbers/integer/index.md)      | A count or a quantity in which every whole number in the range is as likely as any other.                                    |
| Random Numbers   | [`uniform`](https://jaehyeon.me/desflow/latest/generators/random-numbers/uniform/index.md)      | A price or a size in which every value in the range is as likely as any other.                                               |
| Random Numbers   | [`normal`](https://jaehyeon.me/desflow/latest/generators/random-numbers/normal/index.md)        | A measurement that clusters around a mean, such as a weight.                                                                 |
| Random Numbers   | [`sample`](https://jaehyeon.me/desflow/latest/generators/random-numbers/sample/index.md)        | A duration or a size whose shape you know, such as exponential gaps, or one that follows the live distribution of a service. |
| Random Numbers   | [`boolean`](https://jaehyeon.me/desflow/latest/generators/random-numbers/boolean/index.md)      | A flag that is true for a share of the orders, such as a gift.                                                               |
| Choices          | [`one_of`](https://jaehyeon.me/desflow/latest/generators/choices/one-of/index.md)               | One value out of a list, each equally likely, such as a colour.                                                              |
| Choices          | [`weighted`](https://jaehyeon.me/desflow/latest/generators/choices/weighted/index.md)           | One value out of a list in which some values are more likely, such as a region.                                              |
| Choices          | [`pick`](https://jaehyeon.me/desflow/latest/generators/choices/pick/index.md)                   | Several different values out of a list, such as optional extras.                                                             |
| Text and IDs     | [`fake`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/fake/index.md)              | Names, addresses and other realistic text, when invented values are enough.                                                  |
| Text and IDs     | [`uuid`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/uuid/index.md)              | A unique identifier, such as an order id.                                                                                    |
| Text and IDs     | [`sequence`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/sequence/index.md)      | An order number or a label that counts up.                                                                                   |
| Text and IDs     | [`format`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/format/index.md)          | Text built from parts, such as a label made of a region and a number.                                                        |
| Text and IDs     | [`lower`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/lower/index.md)            | Text that must be in lower case, whatever case it was drawn in, such as an email address.                                    |
| Text and IDs     | [`upper`](https://jaehyeon.me/desflow/latest/generators/text-and-ids/upper/index.md)            | Text that must be in upper case, whatever case it was drawn in, such as a country code.                                      |
| Time             | [`now`](https://jaehyeon.me/desflow/latest/generators/time/now/index.md)                        | A time field of a record, with an offset when it is dated before or after the clock.                                         |
| Time             | [`format_time`](https://jaehyeon.me/desflow/latest/generators/time/format-time/index.md)        | A time in the form another system expects, such as epoch milliseconds or a local time zone.                                  |
| Time             | [`wave`](https://jaehyeon.me/desflow/latest/generators/time/wave/index.md)                      | A value that follows the time of day or another cycle, such as demand or temperature.                                        |
| Calculations     | [`expr`](https://jaehyeon.me/desflow/latest/generators/calculations/expr/index.md)              | Any value that you can write as a formula: arithmetic, rounding, a choice with `if` and `else`, text or a list.              |
| Calculations     | [`add`](https://jaehyeon.me/desflow/latest/generators/calculations/add/index.md)                | A total, or a time that falls some seconds after another time.                                                               |
| Calculations     | [`subtract`](https://jaehyeon.me/desflow/latest/generators/calculations/subtract/index.md)      | A difference, or a time that falls some seconds before another time.                                                         |
| Calculations     | [`multiply`](https://jaehyeon.me/desflow/latest/generators/calculations/multiply/index.md)      | A cost, such as a quantity times a price.                                                                                    |
| Calculations     | [`divide`](https://jaehyeon.me/desflow/latest/generators/calculations/divide/index.md)          | A ratio, such as a total divided by a count.                                                                                 |
| Calculations     | [`min`](https://jaehyeon.me/desflow/latest/generators/calculations/min/index.md)                | A cap: the smaller of a drawn value and a limit.                                                                             |
| Calculations     | [`max`](https://jaehyeon.me/desflow/latest/generators/calculations/max/index.md)                | A floor: the larger of a drawn value and a minimum.                                                                          |
| Conditions       | [`when`](https://jaehyeon.me/desflow/latest/generators/conditions/when/index.md)                | A value that changes with one condition, such as a discount for a large order.                                               |
| Conditions       | [`switch`](https://jaehyeon.me/desflow/latest/generators/conditions/switch/index.md)            | One value out of several, chosen by an exact match or by a range.                                                            |
| Structure        | [`object`](https://jaehyeon.me/desflow/latest/generators/structure/object/index.md)             | A nested record that is sometimes null or left out as a whole.                                                               |
| Structure        | [`repeat`](https://jaehyeon.me/desflow/latest/generators/structure/repeat/index.md)             | The items of an order: a list in which each item is drawn on its own.                                                        |
| Structure        | [`literal`](https://jaehyeon.me/desflow/latest/generators/structure/literal/index.md)           | A value that must be kept as written, even when it looks like a generator.                                                   |
| Model State      | [`attr`](https://jaehyeon.me/desflow/latest/generators/model-state/attr/index.md)               | A value the entity has carried since it started, such as a size the arrival gave it.                                         |
| Model State      | [`var`](https://jaehyeon.me/desflow/latest/generators/model-state/var/index.md)                 | A value drawn once for the task and used in several places.                                                                  |
| Model State      | [`param`](https://jaehyeon.me/desflow/latest/generators/model-state/param/index.md)             | A live setting of the simulation, which a scenario step or an ingress update can change.                                     |
| Model State      | [`entity`](https://jaehyeon.me/desflow/latest/generators/model-state/entity/index.md)           | A payload field that names the entity the record belongs to.                                                                 |
| Related Records  | [`lookup`](https://jaehyeon.me/desflow/latest/generators/related-records/lookup/index.md)       | A value from a record that another task already published, such as an existing customer.                                     |
| Related Records  | [`previous`](https://jaehyeon.me/desflow/latest/generators/related-records/previous/index.md)   | A value from the last finished record of the same task, such as the previous reading.                                        |
| Related Records  | [`upstream`](https://jaehyeon.me/desflow/latest/generators/related-records/upstream/index.md)   | A value from the record of the task that routed to this one.                                                                 |
| Related Records  | [`aggregate`](https://jaehyeon.me/desflow/latest/generators/related-records/aggregate/index.md) | A mean, sum, minimum, maximum or count over earlier records of another task.                                                 |
| Files and Python | [`row`](https://jaehyeon.me/desflow/latest/generators/files-and-python/row/index.md)            | A whole row of a CSV or Parquet file, such as a product from a price list.                                                   |
| Files and Python | [`call`](https://jaehyeon.me/desflow/latest/generators/files-and-python/call/index.md)          | A value that your own Python function computes.                                                                              |

## Keys Every Kind Accepts

Real data has gaps. These four keys work on any kind:

| Key         | Type    | Default | What it does                                                                                                                                                  |
| ----------- | ------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `null_rate` | number  | none    | The chance, from 0 to 1, that the value is `null` instead of a draw.                                                                                          |
| `unique`    | boolean | `false` | When true, a draw that repeats an earlier value of this generator is drawn again, up to 1000 times, and the run stops with an error if no new value is found. |
| `omit_rate` | number  | none    | The chance, from 0 to 1, that the field of a mapping is left out.                                                                                             |
| `omit_when` | text    | none    | An expression. The field of a mapping is left out when it holds.                                                                                              |

`omit_rate` and `omit_when` apply to a field of a mapping, such as a field of a `payload`. A blueprint that writes them on any other value is refused when it loads.

```yaml
coupon: {gen: uuid, null_rate: 0.3}
gift_card: {gen: integer, bounds: [1000, 9999], omit_rate: 0.5}
rush_fee: {gen: integer, bounds: [1, 9], omit_when: "quantity < 4"}
ticket: {gen: integer, bounds: [1, 1000000], unique: true}
```

## Run the Examples

Copy the whole file of an example and run it. It needs no other service and ends at once:

**YAML:**

```bash
desflow run integer.yaml
```

**Builder:**

```bash
python integer_builder.py
```

**Low-level:**

```bash
python integer_low_level.py
```

Three need a little more. `fake` needs `pip install "desflow[fake]"`. `row` reads [`products.csv`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/products.csv), and `call` uses [`call_helpers.py`](https://github.com/jaehyeon-kim/desflow/blob/v1.12.0/examples/generators/call_helpers.py). Save these beside the example.
