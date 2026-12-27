# desflow warmup

Says how long a model takes to settle, so that you can leave the empty start out of the statistics. The examples use the [shop in three forms](index.md#shop-of-these-pages): two packers, an order every 2.5 seconds on average, and 4 seconds of packing on average.

=== "YAML"

    ```bash
    desflow warmup experiment/yaml/experiment_shop.yaml --measure tasks.pack.wait_mean --until 8h --replications 10 --windows 100 --seed 42 --workers 2 --plot warmup.png
    ```

    `--var NAME=VALUE` fills `${NAME}` in a blueprint. This uses the `shop.yaml` of [desflow check](check.md):

    ```bash
    desflow warmup shop.yaml --var PACKERS=2 --measure tasks.pack.wait_mean --until 8h
    ```

=== "Builder"

    ```python title="docs/snippets/cli/studies.py:warmup"
    from shop import shop

    from desflow.analysis import find_warmup

    found = find_warmup(shop, ["tasks.pack.wait_mean"], seed=42, until="8 h")
    print(found.text())
    ```

    `found.plot("warmup.png")` draws the curve.

=== "Low-level"

    ```python title="docs/snippets/cli/studies_low_level.py:warmup"
    from shop_low_level import shop

    from desflow.analysis import find_warmup

    found = find_warmup(shop, ["tasks.pack.wait_mean"], seed=42, until=28800)
    print(found.text())
    ```

    `found.plot("warmup.png")` draws the curve.

<!-- records: cli-warmup -->
```text
10 replications of 28800 s, in windows of 288 s
measure                    level  settled from
tasks.pack.wait_mean       4.399         288 s
Suggested warm-up: 288 s
Seed 42
Wrote warmup.png
```

It ran the shop from empty with ten seeds and cut each run into 100 windows. `--plot` draws the curve. [Number of Runs and Warm-up](../user-guide/results/replications.md#find-the-warm-up) explains the rule, and when a model needs no warm-up.

## Help

<!-- help: desflow warmup -->
