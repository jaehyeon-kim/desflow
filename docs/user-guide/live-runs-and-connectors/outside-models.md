# Use an Outside Model

A shop shows each visitor three products. Another program chooses them, such as a Flink job or a machine learning model that keeps learning from the clicks. Each time it has a better choice, it sends the choice over Kafka, and the simulation uses it from the next visitor on.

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

    ```python title="docs/snippets/pages/outside_model.py:models"
    # What the other program recommends to each group, the best product first
    RECOMMENDED = {
        "students": ["backpack", "lamp", "mug"],
        "families": ["board_game", "lunch_box", "mug"],
    }
    ```

    ```python title="docs/snippets/pages/outside_model.py:builder"
    app = (
        SimulationContext(sim_id="Shop", factor=factor, random_seed=42)
        .add_variable("recommended", RECOMMENDED)
        .add_arrival("visits", dist="constant", value=0.5, spawn="show_products")
        .add_egress(ConsoleEgress(format="json"))
    )
    if kafka:
        app.add_ingress(KafkaIngress("shop-models", "127.0.0.1:9092"))

    @app.task()
    def show_products(task_id, context):
        rng = context.sampler.rng
        group = str(rng.choice(["students", "families"]))
        # The newest products for this visitor's group
        recommended = context.env.registry.get("Shop.variables.recommended").value
        return {
            "group": group,
            "shown": recommended[group],
            "clicked": bool(rng.random() < 0.3),
        }
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/outside_model.py:models"
    # What the other program recommends to each group, the best product first
    RECOMMENDED = {
        "students": ["backpack", "lamp", "mug"],
        "families": ["board_game", "lunch_box", "mug"],
    }
    ```

    ```python title="docs/snippets/pages/outside_model.py:low-level"
    def visits(env, sampler):
        gap = env.registry.get_config("Shop.arrival.visits")
        number = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            number += 1
            group = str(sampler.rng.choice(["students", "families"]))
            # The newest products for this visitor's group
            recommended = env.registry.get("Shop.variables.recommended").value
            clicked = bool(sampler.rng.random() < 0.3)
            value = {"group": group, "shown": recommended[group], "clicked": clicked}
            env.publish_event(f"visits-{number}", value)


    def low_level(factor=1, kafka=True):
        env = DynamicRealtimeEnvironment(factor=factor)
        env.registry.register_sim_parameter(
            SimParameter(
                sim_id="Shop",
                arrival={"visits": DistributionConfig(dist="constant", value=0.5)},
                variables={"recommended": RECOMMENDED},
            )
        )
        env.setup_egress([ConsoleEgress(format="json")])
        if kafka:
            env.setup_ingress([KafkaIngress("shop-models", "127.0.0.1:9092")])
        env.process(visits(env, Sampler(seed=42)))
        return env
    ```

Each record has the visitor's group, the products shown and whether the visitor clicked. The other program can learn from these records: add a [Kafka sink](message-sinks.md#kafka) to send them to it.

## Send a New Choice

A message names the variable, the group as `key`, and the new products. The other groups keep theirs:

```json
{"path": "Shop.variables.recommended", "key": "students", "value": ["headphones", "backpack", "lamp"]}
```

- A `key` that is not there yet adds a group.
- A `value` of `null` removes the group.
- The next visitor of the group sees the new products.

[Ingress Connectors](ingress.md#kafka) has a Python program that sends such messages, and [Change One Entry of a Mapping](live-parameters.md#change-one-entry-of-a-mapping) explains `key`. The whole file is [`outside_model.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/outside_model.yaml).

## Calculate the Choice in the Simulation

The other program can also send the numbers of a trained model, and the simulation then calculates the choice itself. Write that calculation as a Python function, and call it in YAML with [`gen: call`](../../generators/files-and-python/call.md).

## Ask for Each Visitor

Here the other program sends its choices when it has new ones. When it should answer a question about each visitor, use a task with `decide`: see [Decisions by Other Programs](../tasks-and-processes/decisions.md).
