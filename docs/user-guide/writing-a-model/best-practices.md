# Best Practices

desflow stops a model that cannot run. It cannot know that you wrote `t / 3600` where you meant `t / 86400`. Seven habits help you and others find such a mistake, in YAML and in Python.

---

## Start Small

Do not write the whole shop at once. Let it run after each step, and look at the records:

1. One arrival and one task: orders appear.
2. One service and one resource: orders wait for a packer.
3. One more rule, such as a second task, a priority or a breakdown.

When a number looks wrong, you know which step brought it. [First Simulation](../../learn/first-model/first-simulation.md) starts this way.

---

## Choose Names You Can Keep

`packers` is part of the path `Shop.resources.packers.current_cap`. A new name breaks every dashboard, scenario and test that uses it. So name a part after what it is, such as `packers`, and not after its number or its place, such as `resource_2`.

---

## Keep Formulas Short

Nobody can check a long formula by looking at it. Give each step a name, and say in a comment what it means and in which unit:

=== "YAML"

    ```yaml title="docs/snippets/yaml/readable_formulas.yaml:formulas"
    # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
    size_weight: {gen: expr, expr: "length * width * height / 5000"}
    # The courier charges for the larger of the two weights
    charged: {gen: expr, expr: "max(weight, size_weight)"}
    # 1.20 for each kg, but at least 4 and at most 15
    fee: {gen: expr, expr: "clamp(1.2 * charged, 4, 15)"}
    ```

=== "Builder"

    Write the steps in a function, and call it from the task:

    ```python title="docs/snippets/pages/readable_formulas.py:formulas"
    def courier_fee(length, width, height, weight):
        """The fee in dollars, for sizes in cm and a weight in kg."""
        # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
        size_weight = length * width * height / 5000
        # The courier charges for the larger of the two weights
        charged = max(weight, size_weight)
        # 1.20 for each kg, but at least 4 and at most 15
        return min(max(1.2 * charged, 4), 15)
    ```

=== "Low-level"

    Write the steps in a function, and call it from the process:

    ```python title="docs/snippets/pages/readable_formulas.py:formulas"
    def courier_fee(length, width, height, weight):
        """The fee in dollars, for sizes in cm and a weight in kg."""
        # The size as a weight: the courier counts 5,000 cubic cm as 1 kg
        size_weight = length * width * height / 5000
        # The courier charges for the larger of the two weights
        charged = max(weight, size_weight)
        # 1.20 for each kg, but at least 4 and at most 15
        return min(max(1.2 * charged, 4), 15)
    ```

Now each line can be checked with a pocket calculator.

A [generator](../../generators/index.md) can say more than a formula: [`wave`](../../generators/time/wave.md) is clearer than a sine. For a loop or many branches, write a Python function. [When to Use Which Form](which-form.md) shows where YAML ends.

---

## Check the File Before a Run

Run [`desflow check`](../../cli/check.md) after each change:

=== "YAML"

    ```bash
    desflow check shop.yaml
    ```

=== "Builder"

    ```bash
    desflow check shop.py
    ```

=== "Low-level"

    `desflow check` cannot read a low-level script. Run it for a short time with `factor=0`, or test it with pytest.

It takes a moment. It finds mistakes that a run would find only after hours, such as text added to a number in a branch that is rarely taken. It also warns when a formula has more than 5 operations.

It cannot find a formula that fails only sometimes, such as a division by a number that is zero once in a thousand orders. So also run the model for a short time.

---

## Keep the Draws Repeatable

- **Set a `random_seed`.** Otherwise nobody can repeat your result, not even you.
- **Do not use Python's `random` in your functions.** It does not follow the seed. Let desflow draw.
- **Give each kind of time its own distribution.** Each has its own random numbers, so a change to packing leaves the arrivals as they were. Then you compare two shops with the same customers.
- **Add new items at the end of a list.** One in the middle changes the random numbers of those after it.

[Randomness and Seeds](../../learn/first-model/randomness-and-seeds.md) shows why.

---

## Put Numbers That Change under Variables

Only a number with a [path](../live-runs-and-connectors/live-parameters.md#find-the-path) can change while the shop runs. A number inside a formula has none. So give a delivery fee a name: `variables: {delivery_fee: 5}` in YAML, or `app.add_variable("delivery_fee", 5)` in the builder. Its path is `Shop.variables.delivery_fee`. [Change Values During a Run](../live-runs-and-connectors/live-parameters.md) shows how to read and change it.

---

## Write a Test

Write down what the model must give:

=== "YAML"

    ```yaml title="docs/snippets/yaml/first_shop.yaml:tests"
    tests:
      # Run with: desflow test first_shop.yaml
      - name: seven_orders_in_20_seconds
        expect: {tasks.pack_order.finished: 7}
    ```

    ```bash
    desflow test first_shop.yaml
    ```

=== "Builder"

    The tests stand in a `tests.yaml` beside the file:

    ```yaml title="docs/snippets/learn/tests.yaml"
    # The tests of first_shop.py, which desflow test reads beside it
    tests:
      - name: seven_orders_in_20_seconds
        until: 20
        expect: {tasks.pack_order.finished: 7}
    ```

    ```bash
    desflow test first_shop.py
    ```

=== "Low-level"

    ```python title="docs/snippets/learn/questions_low_level.py:test"
    from first_shop_low_level import SINKS, run

    from desflow import InMemoryEgress

    def test_seven_orders_in_20_seconds():
        memory = InMemoryEgress()
        SINKS[:] = [memory]
        run(factor=0)
        types = [row["event_type"] for row in memory.table("events").to_pylist()]
        assert types.count("order_packed") == 7
    ```

    ```bash
    pytest test_first_shop.py
    ```

The test fails when a change moves a result. [`desflow test`](../../cli/test.md) lists what it can expect. [Test a Model](../../how-to/analysis/test-a-model.md) shows more, and how to test [your own Python functions](../../how-to/analysis/test-a-model.md#write-a-unit-test).

Is the result itself right? [Common Mistakes](../../learn/concepts/common-mistakes.md) covers studies, such as trusting a single run.
