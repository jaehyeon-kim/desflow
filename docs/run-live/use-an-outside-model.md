# Use an Outside Model

A program outside the simulation, such as a Flink job or a machine learning model, can choose values that the simulation uses. In this example it chooses the three products that a shop shows each visitor. It sends each new choice over Kafka, and the simulation uses it from the next visitor on.

Three parts work together:

1. A **variable** holds the products for each group of customers.
2. An **ingress connector** reads new choices from a Kafka topic.
3. A **task** shows each visitor the products of their group.

## Write the Model

=== "YAML"

    ```yaml title="docs/snippets/yaml/outside_model.yaml:models"
    variables:
      # What the other program recommends to each group, the best product first
      recommended: {students: [backpack, lamp, mug], families: [board_game, lunch_box, mug]}
    ```

    ```yaml title="docs/snippets/yaml/outside_model.yaml:ingress"
    ingress:
      - type: Kafka
        config:
          topic: shop-models
          bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
    ```

    ```yaml title="docs/snippets/yaml/outside_model.yaml:task"
    tasks:
      show_products:
        vars:
          group: {gen: one_of, choices: [students, families]}
        payload:
          group: {gen: var, name: group}
          # The newest products for this visitor's group
          shown:
            gen: param
            path: Shop.variables.recommended
            field: {gen: var, name: group}
          clicked: {gen: boolean, p: 0.3}
    ```

=== "Builder"

    ```python title="docs/snippets/full/outside-models/outside_model.py:models"
    # What the other program recommends to each group, the best product first
    RECOMMENDED = {
        "students": ["backpack", "lamp", "mug"],
        "families": ["board_game", "lunch_box", "mug"],
    }
    ```

    ```python title="docs/snippets/full/outside-models/outside_model.py:model"
    app = (
        SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        .add_variable("recommended", RECOMMENDED)
        .add_arrival("visits", dist="constant", value=0.5, spawn="show_products")
        .add_egress(ConsoleEgress(format="json"))
        .add_ingress(KafkaIngress("shop-models", "127.0.0.1:9092"))
    )


    @app.task()
    def show_products(task_id, context):
        # One random sequence for the groups and one for the clicks, as in the blueprint
        groups = context.sampler.generator("tasks.show_products.vars.group")
        clicks = context.sampler.generator("tasks.show_products.payload.clicked")
        group = ["students", "families"][groups.integers(2)]
        # The newest products for this visitor's group
        recommended = context.env.registry.get("Shop.variables.recommended").value
        return {
            "group": group,
            "shown": recommended[group],
            "clicked": bool(clicks.random() < 0.3),
        }
    ```

=== "Low-level"

    ```python title="docs/snippets/full/outside-models/outside_model_low_level.py:models"
    # What the other program recommends to each group, the best product first
    RECOMMENDED = {
        "students": ["backpack", "lamp", "mug"],
        "families": ["board_game", "lunch_box", "mug"],
    }
    ```

    ```python title="docs/snippets/full/outside-models/outside_model_low_level.py:model"
    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"visits": DistributionConfig(dist="constant", value=0.5)},
        variables={"recommended": RECOMMENDED},
    )


    def visits(env, sampler):
        gap = env.registry.get_config("Shop.arrival.visits")
        # One random sequence for the groups and one for the clicks, as in the blueprint
        groups = sampler.generator("tasks.show_products.vars.group")
        clicks = sampler.generator("tasks.show_products.payload.clicked")
        for task_id in itertools.count():
            yield env.timeout(sampler.sample(gap))
            group = ["students", "families"][groups.integers(2)]
            # The newest products for this visitor's group
            recommended = env.registry.get("Shop.variables.recommended").value
            clicked = bool(clicks.random() < 0.3)
            value = {"group": group, "shown": recommended[group], "clicked": clicked}
            key = f"visits-{task_id + 1}"
            env.publish_event(key, value, task="show_products", instance=task_id)
            env.stats.task_finished("show_products", task_id)


    def model(env, sampler):
        """Builds the shop in the environment it is given, and returns its arrivals."""
        env.registry.register_sim_parameter(PARAMS)
        return [env.process(visits(env, sampler))]
    ```

    ```python title="docs/snippets/full/outside-models/outside_model_low_level.py:connectors"
    env = DynamicRealtimeEnvironment(factor=1)
    env.setup_egress([ConsoleEgress(format="json")])
    env.setup_ingress([KafkaIngress("shop-models", "127.0.0.1:9092")])
    model(env, Sampler(seed=42))
    ```

To run it, install `pip install "desflow[kafka]"`, start a broker with `odctl up kafka-lite`, and run the file of your form from [Full Files](#full-files): `desflow run outside_model.yaml`, `python outside_model.py` or `python outside_model_low_level.py`.

Each record has the visitor's group, the products shown and whether the visitor clicked. The other program can learn from these records: add a [Kafka sink](../generate-and-send-data/kafka/write-to-kafka.md) to send them to it.

## Send a New Choice

A message names the variable, the group as `key`, and the new products. The other groups keep theirs:

```json
{"path": "Shop.variables.recommended", "key": "students", "value": ["headphones", "backpack", "lamp"]}
```

- A `key` that is not there yet adds a group.
- A `value` of `null` removes the group.
- The next visitor of the group sees the new products.

[Receive Messages (Ingress)](receive-messages.md#kafka) has a Python program that sends such messages, and [Change One Entry of a Mapping](change-values-live.md#change-one-entry-of-a-mapping) explains `key`. The whole file is in [Full Files](#full-files).

## Calculate the Choice in the Simulation

The other program can also send the numbers of a trained model, and the simulation then calculates the choice itself. Write that calculation as a Python function, and call it in YAML with [`gen: call`](../generators/files-and-python/call.md).

## Request a Decision per Entity

Here the other program sends its choices when it has new ones. When it should answer a question about each visitor, use a task with `decide`: see [External Decisions](../build-a-model/custom-logic-in-code/external-decisions.md).

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/outside_model.yaml"
        # A shop shows each visitor the products that another program recommends for the
        # visitor's group. A message on the Kafka topic shop-models replaces the products of one
        # group while the shop runs. Run it with: desflow run outside_model.yaml
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        variables:
          # What the other program recommends to each group, the best product first
          recommended: {students: [backpack, lamp, mug], families: [board_game, lunch_box, mug]}

        ingress:
          - type: Kafka
            config:
              topic: shop-models
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}

        arrivals:
          visits: {dist: constant, value: 0.5, spawn: show_products}

        tasks:
          show_products:
            vars:
              group: {gen: one_of, choices: [students, families]}
            payload:
              group: {gen: var, name: group}
              # The newest products for this visitor's group
              shown:
                gen: param
                path: Shop.variables.recommended
                field: {gen: var, name: group}
              clicked: {gen: boolean, p: 0.3}

        egress:
          - type: Console
            config: {format: json}

        run: {until: 30 s}
        ```

    === "Builder"

        ```python title="docs/snippets/full/outside-models/outside_model.py"
        """A shop shows each visitor the products that another program recommends for the
        visitor's group, builder API. A message on the Kafka topic shop-models replaces the
        products of one group while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python outside_model.py
        """

        from desflow import ConsoleEgress, KafkaIngress, SimulationContext

        # What the other program recommends to each group, the best product first
        RECOMMENDED = {
            "students": ["backpack", "lamp", "mug"],
            "families": ["board_game", "lunch_box", "mug"],
        }

        app = (
            SimulationContext(sim_id="Shop", factor=1, random_seed=42)
            .add_variable("recommended", RECOMMENDED)
            .add_arrival("visits", dist="constant", value=0.5, spawn="show_products")
            .add_egress(ConsoleEgress(format="json"))
            .add_ingress(KafkaIngress("shop-models", "127.0.0.1:9092"))
        )


        @app.task()
        def show_products(task_id, context):
            # One random sequence for the groups and one for the clicks, as in the blueprint
            groups = context.sampler.generator("tasks.show_products.vars.group")
            clicks = context.sampler.generator("tasks.show_products.payload.clicked")
            group = ["students", "families"][groups.integers(2)]
            # The newest products for this visitor's group
            recommended = context.env.registry.get("Shop.variables.recommended").value
            return {
                "group": group,
                "shown": recommended[group],
                "clicked": bool(clicks.random() < 0.3),
            }


        if __name__ == "__main__":
            app.run(until=30)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/outside-models/outside_model_low_level.py"
        """A shop shows each visitor the products that another program recommends for the
        visitor's group, low-level API. A message on the Kafka topic shop-models replaces the
        products of one group while the shop runs.

        Needs the kafka extra and a broker: odctl up kafka-lite.
        Run it with: python outside_model_low_level.py
        """

        import itertools

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            KafkaIngress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        # What the other program recommends to each group, the best product first
        RECOMMENDED = {
            "students": ["backpack", "lamp", "mug"],
            "families": ["board_game", "lunch_box", "mug"],
        }

        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"visits": DistributionConfig(dist="constant", value=0.5)},
            variables={"recommended": RECOMMENDED},
        )


        def visits(env, sampler):
            gap = env.registry.get_config("Shop.arrival.visits")
            # One random sequence for the groups and one for the clicks, as in the blueprint
            groups = sampler.generator("tasks.show_products.vars.group")
            clicks = sampler.generator("tasks.show_products.payload.clicked")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                group = ["students", "families"][groups.integers(2)]
                # The newest products for this visitor's group
                recommended = env.registry.get("Shop.variables.recommended").value
                clicked = bool(clicks.random() < 0.3)
                value = {"group": group, "shown": recommended[group], "clicked": clicked}
                key = f"visits-{task_id + 1}"
                env.publish_event(key, value, task="show_products", instance=task_id)
                env.stats.task_finished("show_products", task_id)


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            return [env.process(visits(env, sampler))]


        # The desflow commands run this context, which has no connector of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            env.setup_egress([ConsoleEgress(format="json")])
            env.setup_ingress([KafkaIngress("shop-models", "127.0.0.1:9092")])
            model(env, Sampler(seed=42))
            try:
                env.run(until=30)
            finally:
                env.teardown()
        ```
