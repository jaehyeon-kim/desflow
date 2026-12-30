# Call Python from YAML

A blueprint can use Python objects: write `!python module.name` in place of a value, and the blueprint uses that object. It can be a function that is called for each record, or a class of your own.

Three uses need it:

- **Data from outside, during the run**, such as a machine learning model that another program keeps in a store.
- **A class of your own**, such as a connector.
- **Logic that is not a formula**, such as a ranking, or a rule with many branches.

This suits one or two values. When most values need a function, [write the model with the builder](../ways-to-write-it/when-to-use-which-form.md#write-it-with-the-builder).

A blueprint with [`!python`](../ways-to-write-it/yaml-blueprints.md#python-functions) can run any code, so trust it only as you would trust a script. **A wrong name stops the blueprint before it runs**, with the line. [`python_error.yaml`](#full-files) names a function that does not exist:

<!-- records: python-error -->
```text
Error: python_error.yaml:15: !python shop_logic.missing: 'shop_logic' has no attribute 'missing'
```

---

## Call a Function

Write the function in a Python file beside the blueprint. This one adds a check digit to the number of an order, so that a mistyped number is noticed:

```python title="docs/snippets/full/yaml-advanced/order_logic.py"
"""Python for check_digit.yaml."""


def with_check_digit(context, number):
    """The number with the last digit of the sum of its digits behind it."""
    total = sum(int(digit) for digit in str(number))
    return f"{number}-{total % 10}"
```

In the blueprint, `gen: call` calls it for each record. The function gets the context first, and then the values in `kwargs`:

```yaml title="docs/snippets/full/yaml-advanced/check_digit.yaml:task"
take_order:
  payload:
    order_number:
      gen: call
      function: !python order_logic.with_check_digit
      kwargs:
        number: {gen: sequence, start: 1001}
```

<!-- records: check-digit -->
```text
[EVT] {'sim_ts': 10.0, 'timestamp': '...', 'key': 'orders-1', 'task': 'take_order', 'instance': 0, 'value': {'order_number': '1001-2'}}
[EVT] {'sim_ts': 20.0, 'timestamp': '...', 'key': 'orders-2', 'task': 'take_order', 'instance': 1, 'value': {'order_number': '1002-3'}}
[EVT] {'sim_ts': 30.0, 'timestamp': '...', 'key': 'orders-3', 'task': 'take_order', 'instance': 2, 'value': {'order_number': '1003-4'}}
```

---

## How a Name Is Found

`!python module.attribute` imports `module` and returns its `attribute`: a function, a class, a dictionary or a constant. The longest prefix that is a module is imported, and the rest is read as attributes. The folder of the YAML file is added to the front of `sys.path`, so a module beside the blueprint is found from any working directory, and two blueprints in different folders that each have a `logic.py` use their own, also when one command loads both. The exception is a module that the process imported before it loaded its first blueprint, such as `random` or another standard library module: every blueprint uses that module, not a file of the same name beside it. Give a module beside a blueprint a name that no standard library module or installed package has. `${VAR}` is replaced inside a reference too. Every reference is resolved when the file is loaded, so a wrong one fails before the run starts, with the file and line:

![A !python value such as call_python_ranking.top_products imports the longest prefix that is a module and returns the rest, which the blueprint uses as a gen: call function or a class built from type; a missing module or attribute raises BlueprintError](../../assets/diagrams/python-reference.png)

---

## Check for a YAML Key

Much of what needs Python in other tools is a key here, and a key is checked before the run:

| You want | There is a key |
|---|---|
| a random field, or one that depends on other fields | a [generator](../../generators/index.md) |
| a time or a route computed for each order | an expression in `service_time` or `next`, as in [Task Flow, Routing, Rework](../tasks-and-routes/task-flow-routing-rework.md) |
| a gap between arrivals that changes with the time | an expression in `gap`, as in [Start Entities](../when-things-happen/start-entities.md) |
| a wait with a limit or a rule | `wait`, as in [Signals and Waiting](../waiting-and-signals/signals-and-waiting.md) |
| a packer kept over several steps | `seize` and `release`, as in [Hold Several Resources](../resources-and-queues/hold-several-resources.md) |
| topics, serializers or files | the keys of a [sink](../../generate-and-send-data/write-records-out/choose-a-sink.md) |

[YAML Keys](../../reference/yaml-keys.md) lists them all.

---

## Call Outside Code During a Run

The function of a `gen: call` can also ask another system. This one chooses the products that the online shop shows to a visitor. Another program learns the preferences of the visitors, and keeps a small model for each of five products in Valkey, a store. For each visitor, the function reads the five, gives each a score, and returns the best three. A product that is new gets a bonus, so that it is shown at all:

```python title="docs/snippets/guides/call_python_ranking.py:rank"
def top_products(context, x):
    """The three products with the highest LinUCB score for the features x."""
    scores = {}
    for pid, stored in zip(PRODUCTS, CLIENT.mget([f"linucb:{p}" for p in PRODUCTS])):
        if stored:
            model = json.loads(stored)
        else:  # A product with no model yet gets the identity matrix and a zero vector
            identity = [
                [float(i == j) for j in range(FEATURES)] for i in range(FEATURES)
            ]
            model = {"A_inv": identity, "b": [0.0] * FEATURES}
        ax = [sum(a * v for a, v in zip(row, x)) for row in model["A_inv"]]
        expected = sum(a * b for a, b in zip(ax, model["b"]))
        uncertainty = math.sqrt(sum(a * v for a, v in zip(ax, x)))
        scores[pid] = expected + ALPHA * uncertainty
    return sorted(scores, key=scores.get, reverse=True)[:3]
```

A visitor comes every 0.1 seconds. The features are a var, so the record shows the same values that the function gets:

=== "YAML"

    ```yaml title="docs/snippets/yaml/call_python.yaml:task"
    tasks:
      recommend:
        vars:
          # The visitor's three features, each between 0 and 1
          x:
            gen: repeat
            times: 3
            value: {gen: uniform, low: 0, high: 1, decimals: 3}
        payload:
          features: {gen: var, name: x}
          # call_python_ranking.top_products(context, x=...) gives the three products
          shown:
            gen: call
            function: !python call_python_ranking.top_products
            kwargs:
              x: {gen: var, name: x}
    ```

=== "Builder"

    The field takes the function itself:

    ```python title="docs/snippets/guides/call_python.py:shop"
    def build_shop() -> SimulationContext:
        """The shop: each visit calls the ranking function with the visitor's features."""
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_egress(ConsoleEgress(format="json"))
        app.add_arrival("visits", dist="constant", value=0.1, spawn="recommend")
        x = {"gen": "var", "name": "x"}
        visit = Template(
            {
                "features": x,
                # top_products(context, x=...) gives the three products
                "shown": {"gen": "call", "function": top_products, "kwargs": {"x": x}},
            },
            name="tasks.recommend",
            # The visitor's three features, each between 0 and 1
            vars={
                "x": {
                    "gen": "repeat",
                    "times": 3,
                    "value": {"gen": "uniform", "low": 0, "high": 1, "decimals": 3},
                }
            },
        )

        @app.task(name="recommend")
        def recommend(task_id):
            """Gives one visit record."""
            return visit

        return app


    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        build_shop().run(until=1)
    ```

=== "Low-level"

    There is no `gen` here. The process draws the features and calls the function:

    ```python title="docs/snippets/guides/call_python_low_level.py:shop"
    def visits(env, sampler):
        """A visit every 0.1 seconds, shown the products the ranking function picks."""
        features = sampler.generator("tasks.recommend.vars.x.value")
        for number in itertools.count(1):
            yield env.timeout(0.1)
            # The visitor's three features, each between 0 and 1
            x = [round(float(features.uniform(0, 1)), 3) for _ in range(3)]
            # top_products(context, x) gives the three products
            record = {"features": x, "shown": top_products(env, x)}
            env.publish_event(f"visits-{number}", record, "recommend", number - 1)


    def shop() -> DynamicRealtimeEnvironment:
        """The shop, with its visits started."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.setup_egress([ConsoleEgress(format="json")])
        env.process(visits(env, Sampler(seed=42)))
        return env


    if __name__ == "__main__":
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        env = shop()
        try:
            env.run(until=1)
        finally:
            env.teardown()
    ```

**The run waits for your function.** That is why it reads all five models with one request. A function that calls a slow service at each visit slows the whole run down.

To run it, install `pip install "desflow[redis]"` and start Valkey with `odctl up valkey`. [External Services and Simulation Server](../../get-started/local-services.md) shows how to get odctl. Save `call_python_ranking.py`, `call_python_seed.py` and the files of your form in one folder. First put the models into Valkey:

```bash
python call_python_seed.py
```

Three products get a model and two do not. Then run your form: `desflow run call_python.yaml`, `python call_python.py` or `python call_python_low_level.py`.

Ten visitors come, and each gets a record. All forms print the same `features` and `shown`:

```text
{"stream_type":"event","sim_ts":0.1,"timestamp":"2026-11-08T22:36:15.282+00:00","key":"visits-1","task":"recommend","instance":0,"value":{"features":[0.6,0.288,0.277],"shown":["p1","p2","p4"]}}
{"stream_type":"event","sim_ts":0.2,"timestamp":"2026-11-08T22:36:15.382+00:00","key":"visits-2","task":"recommend","instance":1,"value":{"features":[0.107,0.018,0.831],"shown":["p3","p4","p5"]}}
{"stream_type":"event","sim_ts":0.30000000000000004,"timestamp":"2026-11-08T22:36:15.482+00:00","key":"visits-3","task":"recommend","instance":2,"value":{"features":[0.722,0.727,0.319],"shown":["p2","p1","p4"]}}
```

For the first visitor, `p4` is third although it has no model yet, because of the bonus for new products. If the models in Valkey change, the next visitor gets other products.

---

## Use Your Own Class

Give your class as the `type`. The keys of `config` become its arguments. This works for sources, sinks, resources, stores and containers:

```yaml title="docs/snippets/yaml/write_a_connector.yaml:connectors"
ingress:
  - type: !python write_a_connector_logic.JsonlIngress
    config: {path: changes.jsonl}

egress:
  - type: !python write_a_connector_logic.CsvEgress
    when: events  # events only; the readings of telemetry stay out of the file
    config: {path: events.csv, columns: [status, event_type]}
```

[Custom Connectors](../../generate-and-send-data/write-records-out/custom-connectors.md) writes these two classes. [Custom Resource Types](custom-resource-types.md) shows a resource. In Python you pass the object itself: `app.add_egress(CsvEgress(path="events.csv"))`.

---

## Use Your Own Environment

`simulation.environment` runs the model on your own subclass of `DynamicRealtimeEnvironment`, named with `!python`, as `SimulationContext(environment=...)` does in Python, for example `environment: !python my_model.TracingEnvironment`.

A subclass that overrides `__init__` takes `**kwargs` and passes them on, because desflow builds it with the arguments it builds its own environment with. One that overrides `schedule` or `step` calls `super()`. When a script steps outside `run()`, `step` runs once per model event. Inside `run()`, it runs once per event, desflow's own events included.

`CountingEnvironment` in `endings_logic.py` counts the events the run processes:

```yaml title="docs/snippets/yaml/task_endings.yaml:environment"
# Run on a subclass of DynamicRealtimeEnvironment, from endings_logic.py beside the
# file
environment: !python endings_logic.CountingEnvironment
```

---

## Full Files

??? example "Call Outside Code During a Run"

    === "YAML"

        ```python title="docs/snippets/guides/call_python_ranking.py"
        """The ranking function of the Call Python from YAML page.

        It reads the LinUCB model of each product from Valkey, scores the products for one
        visitor and returns the best three. Every form of the shop calls it. It needs the redis
        package (`pip install "desflow[redis]"`) and the Valkey of `odctl up valkey`.
        """

        import json
        import math
        import os

        import redis

        PRODUCTS = ["p1", "p2", "p3", "p4", "p5"]
        FEATURES = 3
        ALPHA = 1.0

        # The Valkey of `odctl up valkey`; VALKEY_URL points the function at another one
        CLIENT = redis.Redis.from_url(
            os.getenv("VALKEY_URL", "redis://user:password@127.0.0.1:6379/0"),
            decode_responses=True,
        )


        def top_products(context, x):
            """The three products with the highest LinUCB score for the features x."""
            scores = {}
            for pid, stored in zip(PRODUCTS, CLIENT.mget([f"linucb:{p}" for p in PRODUCTS])):
                if stored:
                    model = json.loads(stored)
                else:  # A product with no model yet gets the identity matrix and a zero vector
                    identity = [
                        [float(i == j) for j in range(FEATURES)] for i in range(FEATURES)
                    ]
                    model = {"A_inv": identity, "b": [0.0] * FEATURES}
                ax = [sum(a * v for a, v in zip(row, x)) for row in model["A_inv"]]
                expected = sum(a * b for a, b in zip(ax, model["b"]))
                uncertainty = math.sqrt(sum(a * v for a, v in zip(ax, x)))
                scores[pid] = expected + ALPHA * uncertainty
            return sorted(scores, key=scores.get, reverse=True)[:3]


        ```

        ```python title="docs/snippets/guides/call_python_seed.py"
        """Writes the models the Call Python from YAML page ranks with into Valkey.

        Three products have a model and two have none yet. Run it once before the shop with
        `python call_python_seed.py`, beside call_python_ranking.py.
        """

        import json

        from call_python_ranking import CLIENT

        MODELS = {
            "p1": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [2.0, 0.0, 0.0]},
            "p2": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [0.0, 2.0, 0.0]},
            "p3": {"A_inv": [[0.25, 0, 0], [0, 0.25, 0], [0, 0, 0.25]], "b": [0.0, 0.0, 3.0]},
        }


        def seed(client) -> None:
            """Stores the models of p1, p2 and p3; p4 and p5 keep none."""
            for pid, model in MODELS.items():
                client.set(f"linucb:{pid}", json.dumps(model))


        if __name__ == "__main__":
            seed(CLIENT)
        ```

        ```yaml title="docs/snippets/yaml/call_python.yaml"
        # The Call Python from YAML guide: a visit every 0.1 seconds, each shown the three
        # products with the highest score from the models in Valkey. Needs
        # call_python_ranking.py beside it. Run it with: desflow run call_python.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        arrivals:
          visits: {dist: constant, value: 0.1, spawn: recommend}

        tasks:
          recommend:
            vars:
              # The visitor's three features, each between 0 and 1
              x:
                gen: repeat
                times: 3
                value: {gen: uniform, low: 0, high: 1, decimals: 3}
            payload:
              features: {gen: var, name: x}
              # call_python_ranking.top_products(context, x=...) gives the three products
              shown:
                gen: call
                function: !python call_python_ranking.top_products
                kwargs:
                  x: {gen: var, name: x}

        egress:
          - type: Console
            config: {format: json}

        run: {until: 1 s}
        ```

    === "Builder"

        ```python title="docs/snippets/guides/call_python_ranking.py"
        """The ranking function of the Call Python from YAML page.

        It reads the LinUCB model of each product from Valkey, scores the products for one
        visitor and returns the best three. Every form of the shop calls it. It needs the redis
        package (`pip install "desflow[redis]"`) and the Valkey of `odctl up valkey`.
        """

        import json
        import math
        import os

        import redis

        PRODUCTS = ["p1", "p2", "p3", "p4", "p5"]
        FEATURES = 3
        ALPHA = 1.0

        # The Valkey of `odctl up valkey`; VALKEY_URL points the function at another one
        CLIENT = redis.Redis.from_url(
            os.getenv("VALKEY_URL", "redis://user:password@127.0.0.1:6379/0"),
            decode_responses=True,
        )


        def top_products(context, x):
            """The three products with the highest LinUCB score for the features x."""
            scores = {}
            for pid, stored in zip(PRODUCTS, CLIENT.mget([f"linucb:{p}" for p in PRODUCTS])):
                if stored:
                    model = json.loads(stored)
                else:  # A product with no model yet gets the identity matrix and a zero vector
                    identity = [
                        [float(i == j) for j in range(FEATURES)] for i in range(FEATURES)
                    ]
                    model = {"A_inv": identity, "b": [0.0] * FEATURES}
                ax = [sum(a * v for a, v in zip(row, x)) for row in model["A_inv"]]
                expected = sum(a * b for a, b in zip(ax, model["b"]))
                uncertainty = math.sqrt(sum(a * v for a, v in zip(ax, x)))
                scores[pid] = expected + ALPHA * uncertainty
            return sorted(scores, key=scores.get, reverse=True)[:3]


        ```

        ```python title="docs/snippets/guides/call_python_seed.py"
        """Writes the models the Call Python from YAML page ranks with into Valkey.

        Three products have a model and two have none yet. Run it once before the shop with
        `python call_python_seed.py`, beside call_python_ranking.py.
        """

        import json

        from call_python_ranking import CLIENT

        MODELS = {
            "p1": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [2.0, 0.0, 0.0]},
            "p2": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [0.0, 2.0, 0.0]},
            "p3": {"A_inv": [[0.25, 0, 0], [0, 0.25, 0], [0, 0, 0.25]], "b": [0.0, 0.0, 3.0]},
        }


        def seed(client) -> None:
            """Stores the models of p1, p2 and p3; p4 and p5 keep none."""
            for pid, model in MODELS.items():
                client.set(f"linucb:{pid}", json.dumps(model))


        if __name__ == "__main__":
            seed(CLIENT)
        ```

        ```python title="docs/snippets/guides/call_python.py"
        """The Call Python from YAML guide, built with the builder API.

        A visit every 0.1 seconds, each shown the three products with the highest score from the
        models in Valkey. call_python.yaml and call_python_low_level.py are the same shop in YAML
        and the low-level API. Needs call_python_ranking.py beside it. Run it with:
        python call_python.py
        """

        import logging

        from call_python_ranking import top_products

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template


        def build_shop() -> SimulationContext:
            """The shop: each visit calls the ranking function with the visitor's features."""
            app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            app.add_egress(ConsoleEgress(format="json"))
            app.add_arrival("visits", dist="constant", value=0.1, spawn="recommend")
            x = {"gen": "var", "name": "x"}
            visit = Template(
                {
                    "features": x,
                    # top_products(context, x=...) gives the three products
                    "shown": {"gen": "call", "function": top_products, "kwargs": {"x": x}},
                },
                name="tasks.recommend",
                # The visitor's three features, each between 0 and 1
                vars={
                    "x": {
                        "gen": "repeat",
                        "times": 3,
                        "value": {"gen": "uniform", "low": 0, "high": 1, "decimals": 3},
                    }
                },
            )

            @app.task(name="recommend")
            def recommend(task_id):
                """Gives one visit record."""
                return visit

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build_shop().run(until=1)
        ```

    === "Low-level"

        ```python title="docs/snippets/guides/call_python_ranking.py"
        """The ranking function of the Call Python from YAML page.

        It reads the LinUCB model of each product from Valkey, scores the products for one
        visitor and returns the best three. Every form of the shop calls it. It needs the redis
        package (`pip install "desflow[redis]"`) and the Valkey of `odctl up valkey`.
        """

        import json
        import math
        import os

        import redis

        PRODUCTS = ["p1", "p2", "p3", "p4", "p5"]
        FEATURES = 3
        ALPHA = 1.0

        # The Valkey of `odctl up valkey`; VALKEY_URL points the function at another one
        CLIENT = redis.Redis.from_url(
            os.getenv("VALKEY_URL", "redis://user:password@127.0.0.1:6379/0"),
            decode_responses=True,
        )


        def top_products(context, x):
            """The three products with the highest LinUCB score for the features x."""
            scores = {}
            for pid, stored in zip(PRODUCTS, CLIENT.mget([f"linucb:{p}" for p in PRODUCTS])):
                if stored:
                    model = json.loads(stored)
                else:  # A product with no model yet gets the identity matrix and a zero vector
                    identity = [
                        [float(i == j) for j in range(FEATURES)] for i in range(FEATURES)
                    ]
                    model = {"A_inv": identity, "b": [0.0] * FEATURES}
                ax = [sum(a * v for a, v in zip(row, x)) for row in model["A_inv"]]
                expected = sum(a * b for a, b in zip(ax, model["b"]))
                uncertainty = math.sqrt(sum(a * v for a, v in zip(ax, x)))
                scores[pid] = expected + ALPHA * uncertainty
            return sorted(scores, key=scores.get, reverse=True)[:3]


        ```

        ```python title="docs/snippets/guides/call_python_seed.py"
        """Writes the models the Call Python from YAML page ranks with into Valkey.

        Three products have a model and two have none yet. Run it once before the shop with
        `python call_python_seed.py`, beside call_python_ranking.py.
        """

        import json

        from call_python_ranking import CLIENT

        MODELS = {
            "p1": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [2.0, 0.0, 0.0]},
            "p2": {"A_inv": [[0.5, 0, 0], [0, 0.5, 0], [0, 0, 0.5]], "b": [0.0, 2.0, 0.0]},
            "p3": {"A_inv": [[0.25, 0, 0], [0, 0.25, 0], [0, 0, 0.25]], "b": [0.0, 0.0, 3.0]},
        }


        def seed(client) -> None:
            """Stores the models of p1, p2 and p3; p4 and p5 keep none."""
            for pid, model in MODELS.items():
                client.set(f"linucb:{pid}", json.dumps(model))


        if __name__ == "__main__":
            seed(CLIENT)
        ```

        ```python title="docs/snippets/guides/call_python_low_level.py"
        """The Call Python from YAML guide, low-level API.

        A visit every 0.1 seconds, each shown the three products with the highest score from the
        models in Valkey. The features come from `Sampler`, from the random sequence the
        blueprint's generator at that place uses, so the draws are the blueprint's. Needs
        call_python_ranking.py beside it. Run it with: python call_python_low_level.py
        """

        import itertools
        import logging

        from call_python_ranking import top_products

        from desflow import ConsoleEgress, DynamicRealtimeEnvironment, Sampler


        def visits(env, sampler):
            """A visit every 0.1 seconds, shown the products the ranking function picks."""
            features = sampler.generator("tasks.recommend.vars.x.value")
            for number in itertools.count(1):
                yield env.timeout(0.1)
                # The visitor's three features, each between 0 and 1
                x = [round(float(features.uniform(0, 1)), 3) for _ in range(3)]
                # top_products(context, x) gives the three products
                record = {"features": x, "shown": top_products(env, x)}
                env.publish_event(f"visits-{number}", record, "recommend", number - 1)


        def shop() -> DynamicRealtimeEnvironment:
            """The shop, with its visits started."""
            env = DynamicRealtimeEnvironment(factor=0)
            env.setup_egress([ConsoleEgress(format="json")])
            env.process(visits(env, Sampler(seed=42)))
            return env


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            env = shop()
            try:
                env.run(until=1)
            finally:
                env.teardown()
        ```

??? example "Use Your Own Class"

    ```yaml title="docs/snippets/yaml/write_a_connector.yaml"
    # The connector guide: a shop whose packers follow a file of changes and
    # whose events go to a CSV file, through two connectors of its own.
    # Write changes.jsonl first (the line is in the Check the Result section of the page),
    # then run it with: desflow run write_a_connector.yaml
    # In a folder with no changes.jsonl, it keeps one packer.
    simulation:
      sim_id: Shop
      factor: 0.05  # 20 simulation seconds a second, so the file is read during the run
      random_seed: 42

    resources:
      packers: {current_cap: 1, max_cap: 3}

    services:
      packing: {dist: constant, value: 1.5 s}

    arrivals:
      orders: {dist: constant, value: 1 s, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    ingress:
      - type: !python write_a_connector_logic.JsonlIngress
        config: {path: changes.jsonl}

    egress:
      - type: !python write_a_connector_logic.CsvEgress
        when: events  # events only; the readings of telemetry stay out of the file
        config: {path: events.csv, columns: [status, event_type]}

    run: {until: 20 s}
    ```

    ```python title="docs/snippets/yaml/write_a_connector_logic.py"
    """Python for write_a_connector.yaml: an egress that writes events to a CSV file and
    an ingress that follows a JSON Lines file of changes, as the connector guide
    builds them."""

    import asyncio
    import csv
    import json
    import logging
    import queue
    from pathlib import Path
    from typing import IO, Any

    from desflow.connectors.egress.base import BaseEgress
    from desflow.connectors.ingress.base import BaseIngress, parse_change

    logger = logging.getLogger(__name__)


    class CsvEgress(BaseEgress):
        """Writes one CSV row per record it is given: its time, key and task, then the
        payload fields that `columns` names. The sink's `when` keeps telemetry out."""

        def __init__(self, path: str, columns: list[str]) -> None:
            self.path = Path(path)
            self.columns = list(columns)
            self.active_tasks = 0  # teardown waits while a write is in progress

        async def run(self, egress_queue: queue.Queue[list[dict[str, Any]]]) -> None:
            with self.path.open("w", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(["sim_ts", "key", "task", *self.columns])
                while True:
                    try:
                        batch = egress_queue.get_nowait()
                    except queue.Empty:
                        await asyncio.sleep(0.1)  # let the other connectors run
                        continue
                    self.active_tasks += 1
                    try:
                        rows = [self._row(record) for record in batch]
                        # A file write blocks, so it runs on a worker thread
                        await asyncio.to_thread(self._write, file, writer, rows)
                    finally:
                        self.active_tasks -= 1

        def _row(self, record: dict[str, Any]) -> list[Any]:
            value = record["value"] if isinstance(record.get("value"), dict) else {}
            fields = [value.get(column) for column in self.columns]
            return [record["sim_ts"], record.get("key"), record.get("task"), *fields]

        @staticmethod
        def _write(file: IO[str], writer: Any, rows: list[list[Any]]) -> None:
            writer.writerows(rows)
            file.flush()


    class JsonlIngress(BaseIngress):
        """Follows a JSON Lines file and applies each line it adds, such as
        `{"path": "Shop.resources.packers.current_cap", "value": 2}`."""

        def __init__(self, path: str, poll: float = 0.1) -> None:
            self.path = Path(path)
            self.poll = poll

        async def run(self, ingress_queue: queue.Queue[Any]) -> None:
            read = 0  # the lines already applied
            while True:
                if self.path.exists():
                    # A file read blocks, so it runs on a worker thread
                    text = await asyncio.to_thread(self.path.read_text)
                    # Only whole lines: a writer may be partway through the last one
                    lines = text[: text.rfind("\n") + 1].splitlines()
                    for line in lines[read:]:
                        try:
                            ingress_queue.put(parse_change(json.loads(line)))
                        except ValueError as error:  # also a line that is not JSON
                            logger.warning("Skipped a line of %s: %s", self.path, error)
                    read = len(lines)
                await asyncio.sleep(self.poll)


    ```

??? example "Use Your Own Environment"

    ```yaml title="docs/snippets/yaml/task_endings.yaml"
    # How a run and its tasks end: an environment of your own, a failure nobody handles,
    # an interrupted order that goes to another task, a signal fired first at its time,
    # and the actions a task runs when it ends. The pages that describe each
    # show its part.
    # Run it with: desflow run task_endings.yaml
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      # Run on a subclass of DynamicRealtimeEnvironment, from endings_logic.py beside the
      # file
      environment: !python endings_logic.CountingEnvironment

    resources:
      packers: {current_cap: 1, max_cap: 1, queue: priority, preempt: true}

    services:
      checking: {dist: constant, value: 1 s}
      packing: {dist: constant, value: 4 s}

    arrivals:
      orders: {dist: constant, value: 3 s, spawn: check}
      rush: {dist: constant, value: 10 s, spawn: rush_pack}
      closer: {dist: constant, value: 50 s, spawn: close}

    signals:
      closing:
        once: true
        on:
          # Tell the couriers before anything else that happens at closing time
          - fire: {signal: last_call, urgent: true}
      last_call: {once: true}
      reminder: {once: true}

    tasks:
      check:
        service: checking
        # An order checked after 30 seconds fails, and no on_fail handles it
        fail: t > 30
        fail_reason: after the cut-off
        payload: {event_type: checked}
        next: pack
      pack:
        service: packing
        resource: packers
        priority: 1
        # An order that loses its packer to a rush order is packed by hand instead
        on_interrupt: abandon
        on_interrupt_next: pack_by_hand
        payload: {event_type: packed}
      pack_by_hand:
        service: packing
        payload: {event_type: packed_by_hand}
      rush_pack:
        service: packing
        resource: packers
        priority: 0
        payload: {event_type: rush_packed}
      close:
        signal: closing
        # When the shop closes: stop each order still being checked, and start a sweep
        # 2 seconds later
        interrupt: {task: check, where: "process.target == 'service'", cause: closing}
        spawn: {task: sweep, after: 2 s}
        # However the task ends: stop the packing by hand, make the orders come every
        # 6 seconds, and remind the couriers 5 seconds later
        on:
          - interrupt: {task: pack_by_hand, cause: closing}
          - {path: Shop.arrival.orders.value, value: 6}
          - fire: {signal: reminder, value: last parcels, after: 5 s}
        payload: {event_type: closed}
      sweep:
        payload: {event_type: swept}

    egress:
      - {type: Console}

    run:
      until: 1 min
      # stop, the default, raises a failure nobody handles to the caller of run();
      # continue defuses it and the run goes on
      on_unhandled_failure: continue
    ```

    ```python title="docs/snippets/yaml/endings_logic.py"
    """Python for task_endings.yaml: an environment of your own."""

    from desflow import DynamicRealtimeEnvironment


    class CountingEnvironment(DynamicRealtimeEnvironment):
        """An environment that counts the events the run processes."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.steps = 0

        def step(self):
            self.steps += 1
            super().step()
    ```

??? example "Check the Result"

    ```yaml title="docs/snippets/yaml/python_error.yaml"
    # Call Python from YAML: a reference to a name that shop_logic.py does not define.
    # desflow run python_error.yaml stops while loading, with the file and the line.
    simulation: {sim_id: Shop, factor: 0}

    resources:
      packers: {current_cap: 1}

    services:
      packing: {dist: constant, value: 1.5 s}

    arrivals:
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order: {service: packing, resource: packers, payload: !python shop_logic.missing}
    ```

    ```python title="docs/snippets/yaml/shop_logic.py"
    """Python for the blueprints beside it: a payload, a process with arguments, a
    predicate, a custom reading, a resource type and a container type."""

    from desflow import ContainerBase, ResourceBase


    def choose_delivery(task_id: int, context):
        """Picks each order's delivery from the shared generator, so a seed repeats it."""
        delivery = "standard" if context.sampler.rng.random() < 0.9 else "express"
        return {"status": "finished", "order_id": task_id, "delivery": delivery}


    def breaks(context, resource: str, every: float, duration: float):
        """Waits `every` seconds, then takes every packer off for a break of `duration`."""
        path = f"{context.sim_id}.resources.{resource}.current_cap"
        registry = context.env.registry
        while True:
            yield context.env.timeout(every)
            normal = registry.get(path).value
            registry.update(path, 0)
            context.env.publish_event(f"{resource}-break", {"status": "down"})
            yield context.env.timeout(duration)
            registry.update(path, normal)
            context.env.publish_event(f"{resource}-break", {"status": "up"})


    def events_only(record: dict) -> bool:
        """Egress predicate: keeps events and drops telemetry."""
        return record["stream_type"] == "event"


    def packers_report(context):
        """A custom reading: orders waiting per packer, and the live arrival rate."""
        packers = context.get_resource("packers")
        waiting = len(packers.queue)
        context.publish("waiting_per_packer", waiting / max(packers.capacity, 1))
        rate = context.env.registry.get(f"{context.sim_id}.arrival.orders.rate").value
        context.publish("arrival_rate", rate)  # as Shop.arrival_rate


    class LoggedPackers(ResourceBase):
        """A resource that keeps how long each request waited before it was granted."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.waits = []

        def _do_put(self, request):
            super()._do_put(request)
            if request.triggered:  # the request was granted just now
                self.waits.append(self.env.now - request.time)


    class CountedBin(ContainerBase):
        """A container that counts the puts it grants."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.restocks = 0

        def _do_put(self, event):
            granted = super()._do_put(event)
            if event.triggered:
                self.restocks += 1
            return granted


    ```

??? example "Call a Function"

    ```yaml title="docs/snippets/full/yaml-advanced/check_digit.yaml"
    # Order numbers with a check digit, which a Python function makes. Its file,
    # order_logic.py, is in the same folder.
    # Run it with: desflow run check_digit.yaml
    simulation:
      sim_id: Shop
      factor: 0
      random_seed: 42
      logical_start_time: 2026-01-01T09:00:00

    egress:
      - {type: Console}

    arrivals:
      orders: {dist: constant, value: 10 s, spawn: take_order}

    tasks:
      take_order:
        payload:
          order_number:
            gen: call
            function: !python order_logic.with_check_digit
            kwargs:
              number: {gen: sequence, start: 1001}

    run: {until: 35 s}
    ```

    ```python title="docs/snippets/full/yaml-advanced/order_logic.py"
    """Python for check_digit.yaml."""


    def with_check_digit(context, number):
        """The number with the last digit of the sum of its digits behind it."""
        total = sum(int(digit) for digit in str(number))
        return f"{number}-{total % 10}"
    ```
