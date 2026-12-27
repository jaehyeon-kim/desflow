# Test a Model

Tests show whether a change of a model had an unintended effect. This page writes four kinds, from one that checks the direction of an effect to one that compares the results with an earlier run.

---

## Before You Start

- [Checking a Model](../../learn/studies/checking-a-model.md) checks the shop by hand.
- Install pytest: `pip install pytest`.
- To test a program that reads the records of a model, see [Test a Data Pipeline](test-on-faulty-records.md).

---

## Steps

### Build a Model to Test

A test changes an input and runs the model again. So put the model into a function that takes its inputs and returns the numbers. This shop takes the number of packers, the order rate and the seed, and `results` runs ten minutes of it:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_model.yaml:shop"
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: ${SEED:-42}

    resources:
      packers: {current_cap: "${PACKERS:-2}", max_cap: 10}

    arrivals:
      orders: {dist: exponential, rate: "${RATE:-0.5}", spawn: pack_order}

    services:
      packing: {dist: constant, value: 1.5}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    stats: {level: typical, interval: 600}

    run: {until: 600}
    ```

    The blueprint reads its inputs from variables. `shop` sets them and loads the file, and `results` runs it:

    ```python title="docs/snippets/guides/test_a_model_yaml.py:shop"
    def shop(packers=2, rate=0.5, seed=42) -> SimulationContext:
        """The blueprint, with its inputs set through the variables it reads."""
        inputs = {"PACKERS": str(packers), "RATE": str(rate), "SEED": str(seed)}
        with patch.dict(os.environ, inputs):  # restored when the blueprint is loaded
            return SimulationContext.from_yaml(BLUEPRINT)


    def results(**inputs) -> dict:
        """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
        app = shop(**inputs)
        app.run()  # until 600, from the blueprint
        readings = app.env.stats.readings()
        name = "Shop.stats.tasks.pack_order.{}".format
        return {
            "finished": readings[name("finished")],
            "wait_mean": round(readings[name("wait_mean")], 6),
        }
    ```

=== "Builder"

    ```python title="docs/snippets/guides/test_a_model.py:shop"
    def shop(packers: int = 2, rate: float = 0.5, seed: int = 42) -> SimulationContext:
        """The shop with `packers` packers and orders at `rate` a second."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=seed)
            .add_resource("packers", current_cap=packers, max_cap=10)
            .add_arrival("orders", dist="exponential", rate=rate)
            .add_service("packing", dist="constant", value=1.5)
            .with_stats("typical", interval=600)
        )

        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id: int) -> dict[str, Any]:
            return {"event_type": "order_packed"}

        @app.arrival_loop("orders")
        def order_generator(context: SimulationContext) -> Generator[Any, Any, None]:
            task_id = 0
            while True:
                order = yield context.wait_for_arrival("orders")
                context.spawn(pack_order(task_id, entity=order))
                task_id += 1

        return app


    def results(**inputs: Any) -> dict[str, float]:
        """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
        app = shop(**inputs)
        app.run(until=600)
        readings = app.env.stats.readings()
        name = "Shop.stats.tasks.pack_order.{}".format
        return {
            "finished": readings[name("finished")],
            "wait_mean": round(readings[name("wait_mean")], 6),
        }
    ```

=== "Low-level"

    ```python title="docs/snippets/guides/test_a_model_low_level.py:shop"
    def pack_order(env, packers, task_id):
        key, stats = f"orders-{task_id + 1}", env.stats
        stats.task_queued("pack_order", task_id)
        with packers.request() as unit:
            yield unit
            stats.task_started("pack_order", task_id)
            yield env.timeout(1.5)
            env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)
            stats.task_finished("pack_order", task_id)


    def orders(env, packers, sampler):
        gap = env.registry.get_config("Shop.arrival.orders")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, packers, task_id))


    def model(env, sampler, packers=2, rate=0.5):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                arrival={"orders": DistributionConfig(dist="exponential", rate=rate)},
                resources={"packers": CapacityConfig(current_cap=packers, max_cap=10)},
            )
        )
        unit = DynamicResource(env, "Shop", "packers")
        return [env.process(orders(env, unit, sampler))]


    def results(packers=2, rate=0.5, seed=42) -> dict:
        """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_stats("Shop", "typical", interval=600)
        model(env, Sampler(seed=seed), packers, rate)
        env.run(until=600)
        readings = env.stats.readings()
        env.teardown()
        name = "Shop.stats.tasks.pack_order.{}".format
        return {
            "finished": readings[name("finished")],
            "wait_mean": round(readings[name("wait_mean")], 6),
        }
    ```

### Write a Functional Test

The direction of an effect is often known when its size is not: more packers must give shorter waits. So run one, two and three packers and compare:

```python title="docs/snippets/guides/test_a_model.py:functional"
def test_more_packers_shorten_the_wait() -> None:
    """A functional test: change one input and check the output moves the right way."""
    waits = [results(packers=packers)["wait_mean"] for packers in (1, 2, 3)]
    assert waits[0] > waits[1] > waits[2]
```

The waits are **2.142**, **0.158** and **0.016** seconds in this run. The test does not mention them, so it still passes when you change the model a little.

### Write a Unit Test

Test one part alone. A distribution must refuse a rate of 0, with which no order arrives, and a negative packing time:

```python title="docs/snippets/guides/test_a_model.py:unit"
@pytest.mark.parametrize(
    "settings",
    [
        {"dist": "exponential", "rate": 0},  # no orders ever
        {"dist": "constant", "value": -1},  # a negative time to pack
    ],
)
def test_a_distribution_that_cannot_happen_is_refused(settings: dict[str, Any]) -> None:
    """A unit test: one component, alone, refuses an input that means nothing."""
    with pytest.raises(ValueError):
        DistributionConfig(**settings)
```

**Your own functions need no run.** A function that a blueprint calls is plain Python, so give it a request and look at its answer. This one tests the reviewer of [Compare a Model with a Rule](../../user-guide/tasks-and-processes/decisions.md#compare-a-model-with-a-rule):

```python title="docs/snippets/guides/test_review.py:function"
@pytest.mark.parametrize(
    "policy, amount, expected",
    [("rule", 400, "accept"), ("rule", 401, "reject"), ("model", 401, "accept")],
)
def test_the_answer_for_an_order(policy, amount, expected):
    order = {"policy": policy, "amount": amount, "new_customer": 0}
    assert review({"send": order}) == expected
```

### Write Tests in the Blueprint

A blueprint can hold its expected numbers under `tests`, with no Python. Each test has a `name` and an `expect`, and may have its own `seed` and `until`. A number must match exactly, and `{value, within}` allows a difference:

=== "YAML"

    ```yaml title="docs/snippets/yaml/test_a_model.yaml:tests"
    tests:
      # The statistics of one run of the file at its seed: 284 orders packed, 0.1576 s of
      # wait
      - name: two packers
        expect:
          tasks.pack_order.finished: 284
          tasks.pack_order.wait_mean: {value: 0.1576, within: 0.001}
      # The same shop at another seed
      - name: another seed
        seed: 7
        expect: {tasks.pack_order.finished: 306}
    ```

=== "Builder"

    The tests of a builder file are in a file of their own, **`tests.yaml`**, in the same folder. Each test says its `until`. Save this one under that name:

    ```yaml title="docs/snippets/yaml/test_a_model_tests.yaml:tests"
    tests:
      # A Python file has no run.until, so each test names its end
      - name: two packers
        until: 600
        expect:
          tasks.pack_order.finished: 284
          tasks.pack_order.wait_mean: {value: 0.1576, within: 0.001}
      # The same shop at another seed
      - name: another seed
        seed: 7
        until: 600
        expect: {tasks.pack_order.finished: 306}
    ```

    The builder file also needs a model that `desflow test` can find:

    ```python title="docs/snippets/guides/test_a_model.py:app"
    # `desflow test test_a_model.py` builds this context and runs the tests of tests.yaml
    app = shop()
    ```

=== "Low-level"

    The low-level file uses the same `tests.yaml` as the Builder tab, saved beside it. It also needs a model that `desflow test` can find. `add_low_level` gives a context the function that builds the shop:

    ```python title="docs/snippets/guides/test_a_model_low_level.py:app"
    # `desflow test test_a_model_low_level.py` runs the tests of tests.yaml on this context
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42).add_low_level(model)
    ```

Run them with `desflow test test_a_model.yaml`, or give the command your Python file, `test_a_model.py` or `test_a_model_low_level.py`. It runs each test once, as fast as it can, and connects to no other service:

```text
ok test_a_model.yaml: two packers
ok test_a_model.yaml: another seed
```

For a Python file, the lines say `ok tests.yaml:`. If a number is wrong, you see both, and the command exits with 1. This is the first test with `finished: 300` in place of 284:

```text
FAILED test_a_model.yaml: two packers
  tasks.pack_order.finished: expected 300, measured 284
ok test_a_model.yaml: another seed
```

If the change was intended, `desflow test test_a_model.yaml --fix` writes the new numbers into the file, and the same option with a Python file writes them into `tests.yaml`. Read them before you keep them.

**After an upgrade of desflow, expect new numbers.** A new release may draw its random numbers in another way. Run the test with `--fix` and read what changed.

### Write a Back Test

Save the results once, and compare every later run with the file. This works for all three forms. It notices each change that moves one of the saved numbers, here the orders packed and the mean wait:

```python title="docs/snippets/guides/test_a_model.py:back"
def test_results_match_the_saved_run() -> None:
    """A back test: the code reproduces what an earlier version of it produced."""
    assert results() == json.loads(SAVED.read_text())
```

`save_results` writes the file. For two packers it holds **284** packed orders and a mean wait of **0.157602** seconds:

```python title="docs/snippets/guides/test_a_model.py:save"
def save_results() -> None:
    """Saves the results the back test compares with."""
    SAVED.write_text(json.dumps(results(), indent=2) + "\n")
```

Pin the versions of desflow and NumPy in the project, such as `desflow==1.12.0`, because [a new release may change the numbers](../../about/compatibility.md#parts-without-a-guarantee).

When it fails, something changed. If you intended it, run `save_results` again and commit the new file with your change. A change that moves neither number, such as another weight in the records, passes. To notice that too, compare the records themselves, as [Test Records without Kafka](../../testing/run-in-ci.md#test-records-without-kafka) does. For a builder model, call your `shop()` there in place of `from_yaml`, give its `SimulationContext` a `logical_start_time`, or every timestamp is that of the run, and end it with `app.run(until=600)`. That page also lists why [two runs differ](../../testing/run-in-ci.md#differences-between-runs).

### Run the Tests on Every Change

This job for GitHub Actions checks and tests the builder file on each change. For the YAML form, put `desflow check test_a_model.yaml`, `desflow test test_a_model.yaml` and `pytest test_a_model_yaml.py` in the last three steps. For the low-level form, name `test_a_model_low_level.py` in the last three. Commit the saved results first, and name desflow, numpy, pytest and mypy with their versions in `requirements.txt`:

```yaml title="docs/snippets/ci/model-tests.yml"
name: Model
on: [push, pull_request]

permissions:
  contents: read

jobs:
  model:
    runs-on: ubuntu-latest
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@v7
      - uses: actions/setup-python@v7
        with: {python-version: "3.12"}
      # desflow, numpy, pytest and mypy, each with its version
      - run: pip install -r requirements.txt

      # Builds the model without running it. The file needs an `app` at its top level
      - run: desflow check test_a_model.py

      - run: mypy --strict test_a_model.py
      - run: pytest test_a_model.py
```

---

## Check the Result

Save the files of your form from [Full Files](#full-files) in one folder. Write the results once, and run pytest. All forms pass the same four tests:

=== "YAML"

    The files are `test_a_model_yaml.py` and `test_a_model.yaml`:

    ```bash
    python -c "import test_a_model_yaml; test_a_model_yaml.save_results()"
    pytest test_a_model_yaml.py
    ```

    ```text
    test_a_model_yaml.py ....                                                [100%]

    ============================== 4 passed in 0.32s ===============================
    ```

=== "Builder"

    The file is `test_a_model.py`, with `tests.yaml` beside it for `desflow test`:

    ```bash
    python -c "import test_a_model; test_a_model.save_results()"
    pytest test_a_model.py
    ```

    ```text
    test_a_model.py ....                                                     [100%]

    ============================== 4 passed in 0.14s ===============================
    ```

=== "Low-level"

    The file is `test_a_model_low_level.py`:

    ```bash
    python -c "import test_a_model_low_level; test_a_model_low_level.save_results()"
    pytest test_a_model_low_level.py
    ```

    ```text
    test_a_model_low_level.py ....                                           [100%]

    ============================== 4 passed in 0.27s ===============================
    ```

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/test_a_model.yaml"
        # The Test a Model guide: the shop that test_a_model_yaml.py tests. Its inputs are
        # variables, so a test sets PACKERS, RATE and SEED and loads it again; each has the
        # value the tests use by default. `desflow test test_a_model.yaml` runs its `tests`.
        simulation:
          sim_id: Shop
          factor: 0
          random_seed: ${SEED:-42}

        resources:
          packers: {current_cap: "${PACKERS:-2}", max_cap: 10}

        arrivals:
          orders: {dist: exponential, rate: "${RATE:-0.5}", spawn: pack_order}

        services:
          packing: {dist: constant, value: 1.5}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload: {event_type: order_packed}

        stats: {level: typical, interval: 600}

        run: {until: 600}

        tests:
          # The statistics of one run of the file at its seed: 284 orders packed, 0.1576 s of
          # wait
          - name: two packers
            expect:
              tasks.pack_order.finished: 284
              tasks.pack_order.wait_mean: {value: 0.1576, within: 0.001}
          # The same shop at another seed
          - name: another seed
            seed: 7
            expect: {tasks.pack_order.finished: 306}
        ```

        ```python title="docs/snippets/guides/test_a_model_yaml.py"
        """Test a Model, YAML: the tests of test_a_model.py, run against the blueprint.

        test_a_model.yaml reads its inputs from the variables PACKERS, RATE and SEED, so
        `shop` sets them and loads the blueprint again. The tests and the saved results are
        those of test_a_model.py, so all three forms give the same numbers. Run them with:
        pytest test_a_model_yaml.py
        """

        import json
        import logging
        import os
        from pathlib import Path
        from unittest.mock import patch

        import pytest

        from desflow import DistributionConfig, SimulationContext

        logging.getLogger("desflow").setLevel(logging.WARNING)

        HERE = Path(__file__).resolve().parent
        SAVED = HERE / "test_a_model_saved.json"
        BLUEPRINT = HERE / "test_a_model.yaml"


        def shop(packers=2, rate=0.5, seed=42) -> SimulationContext:
            """The blueprint, with its inputs set through the variables it reads."""
            inputs = {"PACKERS": str(packers), "RATE": str(rate), "SEED": str(seed)}
            with patch.dict(os.environ, inputs):  # restored when the blueprint is loaded
                return SimulationContext.from_yaml(BLUEPRINT)


        def results(**inputs) -> dict:
            """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
            app = shop(**inputs)
            app.run()  # until 600, from the blueprint
            readings = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": readings[name("finished")],
                "wait_mean": round(readings[name("wait_mean")], 6),
            }


        def test_more_packers_shorten_the_wait():
            """A functional test: change one input and check the output moves the right way."""
            waits = [results(packers=packers)["wait_mean"] for packers in (1, 2, 3)]
            assert waits[0] > waits[1] > waits[2]


        @pytest.mark.parametrize(
            "settings",
            [
                {"dist": "exponential", "rate": 0},  # no orders ever
                {"dist": "constant", "value": -1},  # a negative time to pack
            ],
        )
        def test_a_distribution_that_cannot_happen_is_refused(settings):
            """A unit test: one component, alone, refuses an input that means nothing."""
            with pytest.raises(ValueError):
                DistributionConfig(**settings)


        def test_results_match_the_saved_run():
            """A back test: the code reproduces what an earlier version of it produced."""
            assert results() == json.loads(SAVED.read_text())


        def save_results():
            """Saves the results the back test compares with."""
            SAVED.write_text(json.dumps(results(), indent=2) + "\n")
        ```

        ```json title="docs/snippets/guides/test_a_model_saved.json"
        {
          "finished": 284,
          "wait_mean": 0.157602
        }
        ```

        ```yaml title="docs/snippets/ci/model-tests.yml"
        name: Model
        on: [push, pull_request]

        permissions:
          contents: read

        jobs:
          model:
            runs-on: ubuntu-latest
            timeout-minutes: 10
            steps:
              - uses: actions/checkout@v7
              - uses: actions/setup-python@v7
                with: {python-version: "3.12"}
              # desflow, numpy, pytest and mypy, each with its version
              - run: pip install -r requirements.txt

              # Builds the model without running it. The file needs an `app` at its top level
              - run: desflow check test_a_model.py

              - run: mypy --strict test_a_model.py
              - run: pytest test_a_model.py
        ```

    === "Builder"

        ```python title="docs/snippets/guides/test_a_model.py"
        """Test a Model: functional, unit and back tests of the shop, with pytest.

        The shop has packers, an order every 2 seconds on average (exponential, rate 0.5)
        and 1.5 seconds of packing.
        Write the saved results once with `save_results()`, then run the tests with:
        pytest test_a_model.py
        `save_results()` writes test_a_model_saved.json, the results the back test compares
        with. Run it again only when a change to the results is intended.
        """

        import json
        import logging
        from collections.abc import Generator
        from pathlib import Path
        from typing import Any

        import pytest

        from desflow import DistributionConfig, SimulationContext

        logging.getLogger("desflow").setLevel(logging.WARNING)

        SAVED = Path(__file__).resolve().parent / "test_a_model_saved.json"


        def shop(packers: int = 2, rate: float = 0.5, seed: int = 42) -> SimulationContext:
            """The shop with `packers` packers and orders at `rate` a second."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=seed)
                .add_resource("packers", current_cap=packers, max_cap=10)
                .add_arrival("orders", dist="exponential", rate=rate)
                .add_service("packing", dist="constant", value=1.5)
                .with_stats("typical", interval=600)
            )

            @app.task(service_id="packing", resource_id="packers")
            def pack_order(task_id: int) -> dict[str, Any]:
                return {"event_type": "order_packed"}

            @app.arrival_loop("orders")
            def order_generator(context: SimulationContext) -> Generator[Any, Any, None]:
                task_id = 0
                while True:
                    order = yield context.wait_for_arrival("orders")
                    context.spawn(pack_order(task_id, entity=order))
                    task_id += 1

            return app


        def results(**inputs: Any) -> dict[str, float]:
            """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
            app = shop(**inputs)
            app.run(until=600)
            readings = app.env.stats.readings()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": readings[name("finished")],
                "wait_mean": round(readings[name("wait_mean")], 6),
            }


        # `desflow test test_a_model.py` builds this context and runs the tests of tests.yaml
        app = shop()


        def test_more_packers_shorten_the_wait() -> None:
            """A functional test: change one input and check the output moves the right way."""
            waits = [results(packers=packers)["wait_mean"] for packers in (1, 2, 3)]
            assert waits[0] > waits[1] > waits[2]


        @pytest.mark.parametrize(
            "settings",
            [
                {"dist": "exponential", "rate": 0},  # no orders ever
                {"dist": "constant", "value": -1},  # a negative time to pack
            ],
        )
        def test_a_distribution_that_cannot_happen_is_refused(settings: dict[str, Any]) -> None:
            """A unit test: one component, alone, refuses an input that means nothing."""
            with pytest.raises(ValueError):
                DistributionConfig(**settings)


        def test_results_match_the_saved_run() -> None:
            """A back test: the code reproduces what an earlier version of it produced."""
            assert results() == json.loads(SAVED.read_text())


        def save_results() -> None:
            """Saves the results the back test compares with."""
            SAVED.write_text(json.dumps(results(), indent=2) + "\n")


        ```

        Save this file as `tests.yaml` in the same folder:

        ```yaml title="docs/snippets/yaml/test_a_model_tests.yaml"
        # The Test a Model guide: the tests of test_a_model.py and test_a_model_low_level.py.
        # Save this file as tests.yaml beside them, and run: desflow test test_a_model.py
        tests:
          # A Python file has no run.until, so each test names its end
          - name: two packers
            until: 600
            expect:
              tasks.pack_order.finished: 284
              tasks.pack_order.wait_mean: {value: 0.1576, within: 0.001}
          # The same shop at another seed
          - name: another seed
            seed: 7
            until: 600
            expect: {tasks.pack_order.finished: 306}
        ```

        ```json title="docs/snippets/guides/test_a_model_saved.json"
        {
          "finished": 284,
          "wait_mean": 0.157602
        }
        ```

        ```yaml title="docs/snippets/ci/model-tests.yml"
        name: Model
        on: [push, pull_request]

        permissions:
          contents: read

        jobs:
          model:
            runs-on: ubuntu-latest
            timeout-minutes: 10
            steps:
              - uses: actions/checkout@v7
              - uses: actions/setup-python@v7
                with: {python-version: "3.12"}
              # desflow, numpy, pytest and mypy, each with its version
              - run: pip install -r requirements.txt

              # Builds the model without running it. The file needs an `app` at its top level
              - run: desflow check test_a_model.py

              - run: mypy --strict test_a_model.py
              - run: pytest test_a_model.py
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/test_a_model_low_level.py"
        """Test a Model, low-level API: the tests of test_a_model.py, run against the
        shop written with the environment and the resource.

        The tests and the saved results are those of test_a_model.py, so all three forms
        give the same numbers. Run them with:
        pytest test_a_model_low_level.py
        """

        import itertools
        import json
        import logging
        from pathlib import Path

        import pytest

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        logging.getLogger("desflow").setLevel(logging.WARNING)

        SAVED = Path(__file__).resolve().parent / "test_a_model_saved.json"


        def pack_order(env, packers, task_id):
            key, stats = f"orders-{task_id + 1}", env.stats
            stats.task_queued("pack_order", task_id)
            with packers.request() as unit:
                yield unit
                stats.task_started("pack_order", task_id)
                yield env.timeout(1.5)
                env.publish_event(key, {"event_type": "order_packed"}, "pack_order", task_id)
                stats.task_finished("pack_order", task_id)


        def orders(env, packers, sampler):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, packers, task_id))


        def model(env, sampler, packers=2, rate=0.5):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(
                SimParameter(
                    sim_id="Shop",
                    arrival={"orders": DistributionConfig(dist="exponential", rate=rate)},
                    resources={"packers": CapacityConfig(current_cap=packers, max_cap=10)},
                )
            )
            unit = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, unit, sampler))]


        def results(packers=2, rate=0.5, seed=42) -> dict:
            """Runs ten minutes of the shop and returns the orders packed and the mean wait."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_stats("Shop", "typical", interval=600)
            model(env, Sampler(seed=seed), packers, rate)
            env.run(until=600)
            readings = env.stats.readings()
            env.teardown()
            name = "Shop.stats.tasks.pack_order.{}".format
            return {
                "finished": readings[name("finished")],
                "wait_mean": round(readings[name("wait_mean")], 6),
            }


        # `desflow test test_a_model_low_level.py` runs the tests of tests.yaml on this context
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42).add_low_level(model)


        def test_more_packers_shorten_the_wait():
            """A functional test: change one input and check the output moves the right way."""
            waits = [results(packers=packers)["wait_mean"] for packers in (1, 2, 3)]
            assert waits[0] > waits[1] > waits[2]


        @pytest.mark.parametrize(
            "settings",
            [
                {"dist": "exponential", "rate": 0},  # no orders ever
                {"dist": "constant", "value": -1},  # a negative time to pack
            ],
        )
        def test_a_distribution_that_cannot_happen_is_refused(settings):
            """A unit test: one component, alone, refuses an input that means nothing."""
            with pytest.raises(ValueError):
                DistributionConfig(**settings)


        def test_results_match_the_saved_run():
            """A back test: the code reproduces what an earlier version of it produced."""
            assert results() == json.loads(SAVED.read_text())


        def save_results():
            """Saves the results the back test compares with."""
            SAVED.write_text(json.dumps(results(), indent=2) + "\n")
        ```

        ```yaml title="docs/snippets/yaml/test_a_model_tests.yaml"
        # The Test a Model guide: the tests of test_a_model.py and test_a_model_low_level.py.
        # Save this file as tests.yaml beside them, and run: desflow test test_a_model.py
        tests:
          # A Python file has no run.until, so each test names its end
          - name: two packers
            until: 600
            expect:
              tasks.pack_order.finished: 284
              tasks.pack_order.wait_mean: {value: 0.1576, within: 0.001}
          # The same shop at another seed
          - name: another seed
            seed: 7
            until: 600
            expect: {tasks.pack_order.finished: 306}
        ```

        ```json title="docs/snippets/guides/test_a_model_saved.json"
        {
          "finished": 284,
          "wait_mean": 0.157602
        }
        ```

        ```yaml title="docs/snippets/ci/model-tests.yml"
        name: Model
        on: [push, pull_request]

        permissions:
          contents: read

        jobs:
          model:
            runs-on: ubuntu-latest
            timeout-minutes: 10
            steps:
              - uses: actions/checkout@v7
              - uses: actions/setup-python@v7
                with: {python-version: "3.12"}
              # desflow, numpy, pytest and mypy, each with its version
              - run: pip install -r requirements.txt

              # Builds the model without running it. The file needs an `app` at its top level
              - run: desflow check test_a_model.py

              - run: mypy --strict test_a_model.py
              - run: pytest test_a_model.py
        ```

??? example "Test a function of your own"

    ```python title="docs/snippets/guides/test_review.py"
    """Test a Model: tests of a Python function that a blueprint calls, without a run.

    Needs review_policy_logic.py beside it. Run it with: pytest test_review.py
    """

    import pytest
    from review_policy_logic import review


    @pytest.mark.parametrize(
        "policy, amount, expected",
        [("rule", 400, "accept"), ("rule", 401, "reject"), ("model", 401, "accept")],
    )
    def test_the_answer_for_an_order(policy, amount, expected):
        order = {"policy": policy, "amount": amount, "new_customer": 0}
        assert review({"send": order}) == expected


    ```
