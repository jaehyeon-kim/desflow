# desflow test

Runs the tests that a file holds, and reports each statistic that differs. A test names a seed, an end time and the statistics that the run must give. It needs no service, because the model runs with no sinks and no ingress.

=== "YAML"

    The `shop.yaml` of [desflow check](check.md) holds one test:

    ```bash
    desflow test shop.yaml
    desflow test shop.yaml --fix --var PACKERS=2
    ```

    It prints `ok shop.yaml: two packers`.

=== "Builder"

    The tests of a builder file stand beside it, in a file named `tests.yaml`. This one is for the [`shop.py`](index.md#shop-of-these-pages):

    ```yaml title="docs/snippets/cli/tests.yaml"
    tests:
      # A builder file has no run.until, so each test names its end
      - name: two packers
        until: 10 min
        expect:
          tasks.pack.finished: 224
          tasks.pack.wait_mean: {value: 2.299, within: 0.001}
    ```

    ```bash
    desflow test shop.py
    ```

    It prints `ok tests.yaml: two packers`.

=== "Low-level"

    `desflow test` does not read a low-level script. Write the test for pytest, with the [`shop_low_level.py`](index.md#shop-of-these-pages) beside it:

    ```python title="docs/snippets/cli/studies_low_level.py:test"
    from shop_low_level import shop

    from desflow import replicate

    result = replicate(shop, 2, seed=42, until=600, measures=["tasks.pack.finished"])
    assert result.values["tasks.pack.finished"] == [223, 225]
    ```

The command exits with 1 when a test fails.

`--fix` writes the measured statistics into the file, for a new test or after a change that you meant. Read what it wrote before you keep it.

[Test a Model](../how-to/analysis/test-a-model.md) writes tests step by step.

## Help

<!-- help: desflow test -->
