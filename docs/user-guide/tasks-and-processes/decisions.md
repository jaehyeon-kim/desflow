# Decisions by Other Programs

A fraud model accepts or rejects each order. An AI agent answers a customer. You want to know: what does it do to the queues when the agent needs 10 seconds, or when it rejects too many? Put the real program into the model. A task with `decide` asks it, waits for the answer and goes on with it.

---

## Ask a Function

In this shop a reviewer looks at each order before it is packed. The verdict comes from a function:

```python title="docs/snippets/yaml/review_orders_logic.py"
"""The reviewer of review_orders.yaml. A model or an agent takes its place."""


def review(request):
    """Rejects an order above 400."""
    return "reject" if request["send"]["amount"] > 400 else "accept"
```

The task sends the amount, and puts the answer into the attribute `verdict`:

=== "YAML"

    `decisions` names the source, and the task's `decide` asks it:

    ```yaml title="docs/snippets/yaml/review_orders.yaml:decisions"
    decisions:
      reviewer: {type: python, function: !python review_orders_logic.review}
    ```

    ```yaml title="docs/snippets/yaml/review_orders.yaml:decide"
    decide:
      from: reviewer
      send:
        amount: {gen: attr, name: amount}
      into: verdict
      timeout: 1 min
      default: accept
    ```

=== "Builder"

    `add_decision` names the source, here `PythonDecisions(review)`, and the task's `decide` asks it. A value of `send` that is read for each order is a `generator`:

    ```python title="docs/snippets/pages/decisions.py:builder"
    app.add_decision("reviewer", source)

    @app.task(
        resource_id="reviewers",
        service_time=5,
        decide=Decide(
            from_="reviewer",
            send={"amount": generator({"gen": "attr", "name": "amount"})},
            into="verdict",
            timeout="1 min",
            default="accept",
        ),
        next=Next(when=[Rule(condition="attr.verdict == 'accept'", task="pack")]),
    )
    def review_order(task_id, entity):
        return {"verdict": entity.attributes["verdict"]}
    ```

=== "Low-level"

    `setup_decisions` starts the sources, and a process yields `env.decide`, which gives the answer:

    ```python title="docs/snippets/pages/decisions.py:low-level"
    def order(env, key, amount):
        """Asks for a verdict, and goes on with it."""
        verdict = yield env.decide(
            "reviewer", {"amount": amount}, key=key, task="review", default="accept"
        )
        print(f"{key}: {verdict}")


    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_decisions({"reviewer": PythonDecisions(review)})
    for row in ORDERS:
        env.process(order(env, row["id"], row["amount"]))
    env.run()
    env.teardown()
    ```

| Key of `decide` | What it is |
|---|---|
| `from` | who is asked |
| `send` | what they are told |
| `into` | the attribute for the answer, read as `attr.verdict` |
| `timeout` | how long the task waits, in simulation time |
| `default` | the answer when none comes in time. Without it, the answer is `None` |

The reviewer is busy while the task waits for the answer. So a slow program makes the queue longer, as it would in the real shop.

---

## Ask a Program over Kafka

Is your program already a service that reads one Kafka topic and writes another? Then connect it as it is. The run writes each question to the first topic and reads the answer from the second:

=== "YAML"

    ```yaml title="docs/snippets/yaml/review_orders_kafka.yaml:decisions"
    decisions:
      reviewer:
        type: kafka
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        request_topic: review-requests
        answer_topic: review-answers
    ```

=== "Builder"

    `KafkaDecisions` takes the place of the function:

    ```python title="docs/snippets/pages/decisions.py:kafka"
    app.add_decision(
        "reviewer",
        KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers"),
    )
    ```

    It takes `ssl` and `security_protocol` as [Kafka](../live-runs-and-connectors/ingress.md#kafka) does.

=== "Low-level"

    ```python title="docs/snippets/pages/decisions.py:low-level-kafka"
    answers = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
    kafka_env = DynamicRealtimeEnvironment(factor=1)
    kafka_env.setup_decisions({"reviewer": answers})
    ```

A question looks like this:

```json
{"id": "5d0c1f7a92be-1", "key": "orders-1", "visit": 1, "task": "review_order", "sim_ts": 6.28, "send": {"amount": 230.85}}
```

The answer needs the same `id` and a `value`. This program answers all questions of the shop:

```python title="docs/snippets/yaml/review_orders_answers.py"
"""Answers the requests of review_orders_kafka.yaml. Start it before the simulation, and
stop it with Ctrl+C. Run it with: python review_orders_answers.py"""

import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from review_orders_logic import review

SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


async def main() -> None:
    requests = AIOKafkaConsumer("review-requests", bootstrap_servers=SERVERS)
    answers = AIOKafkaProducer(bootstrap_servers=SERVERS)
    await requests.start()
    await answers.start()
    print("Waiting for requests", flush=True)
    try:
        async for message in requests:
            request = json.loads(message.value)
            answer = {"id": request["id"], "value": review(request)}
            await answers.send_and_wait("review-answers", json.dumps(answer).encode())
    finally:
        await requests.stop()
        await answers.stop()


if __name__ == "__main__":
    asyncio.run(main())
```

Save it beside `review_orders_logic.py` and start it. It needs the `kafka` extra, as the simulation does:

```bash
python review_orders_answers.py
```

Start the simulation in a second terminal:

=== "YAML"

    Save [`review_orders_kafka.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/review_orders_kafka.yaml) in the same folder:

    ```bash
    desflow run review_orders_kafka.yaml
    ```

=== "Builder"

    Give the shop of the [example](#example-review-orders) the source above:

    ```python title="docs/snippets/pages/review_orders_sources.py:kafka"
    from review_orders import shop

    from desflow import KafkaDecisions

    source = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
    shop(source).run()
    ```

=== "Low-level"

    Give the shop of the [example](#example-review-orders) the source above:

    ```python title="docs/snippets/pages/review_orders_sources.py:low-level-kafka"
    from review_orders_low_level import run

    from desflow import KafkaDecisions

    source = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
    run(source)
    ```

---

## How Long Does the Run Wait?

That depends on the speed of the run:

- **At real speed**, the clock goes on while the program thinks. `timeout` counts, and an answer that comes later is thrown away with a warning.
- **As fast as possible (`factor: 0`)**, the clock stands still until the answer is there. So a slow program does not change the result, and a run with a seed gives the same result again. `timeout` cannot pass. Instead, `wait_limit` counts real seconds: 60, unless you set another number.

If your function calls a slow service, let it answer several questions at once with `max_in_flight`. The default is 1, so that two calls never change the same thing at once:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/decisions.yaml:settings"
    decisions:
      reviewer:
        type: python
        function: !python routing_logic.review
        # Up to 8 calls at the same time. At factor 0, 5 real seconds from each request
        # to its answer
        max_in_flight: 8
        wait_limit: 5
      planner:
        type: kafka
        bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
        request_topic: route-requests
        answer_topic: route-answers
        # The topics are there already, and the broker asks for TLS
        topic_policy: manual
        wait_limit: 20
        config: {security_protocol: SSL}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/decisions.py:settings"
    # Up to 8 calls at the same time. At factor 0, 5 real seconds from each request
    # to its answer
    app.add_decision("scorer", PythonDecisions(review, max_in_flight=8, wait_limit=5))
    # The topics are there already, and the broker asks for TLS
    app.add_decision(
        "planner",
        KafkaDecisions(
            "127.0.0.1:9092",
            "route-requests",
            "route-answers",
            topic_policy="manual",
            wait_limit=20,
            security_protocol="SSL",
        ),
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/decisions.py:low-level-settings"
    settings_env.setup_decisions(
        {
            # Up to 8 calls at the same time. At factor 0, 5 real seconds from each request
            # to its answer
            "reviewer": PythonDecisions(review, max_in_flight=8, wait_limit=5),
            # The topics are there already, and the broker asks for TLS
            "planner": KafkaDecisions(
                "127.0.0.1:9092",
                "route-requests",
                "route-answers",
                topic_policy="manual",
                wait_limit=20,
                security_protocol="SSL",
            ),
        }
    )
    ```

---

## Repeat the Decisions of a Run

You change the number of packers and want to compare, but the agent answers a little differently each time. Use the answers of the first run again. They are in its records:

<!-- records: decided-record -->
```text
{"stream_type": "event", "sim_ts": 152.73298030484568, "timestamp": "...", "key": "orders-7", "task": "review_order", "instance": 6, "value": {"status": "decided", "key": "orders-7", "visit": 1, "request": 1, "task": "review_order", "asked_at": 152.73298030484568, "answered_at": 152.73298030484568, "answer": "reject", "source": "answer"}}
```

Keep the records in a file, and name it as the source:

=== "YAML"

    ```bash
    desflow run review_orders.yaml > review_orders_log.jsonl
    ```

    ```yaml title="docs/snippets/yaml/review_orders_log.yaml:decisions"
    decisions:
      reviewer: {type: log, path: review_orders_log.jsonl}
    ```

    `path` is a JSONL or Parquet file, or a folder of them, such as a storage sink writes. Use JSONL when the answers differ in type or are mappings with different keys, because a Parquet column has one type for all of them.

=== "Builder"

    `DecisionLog` takes the same paths, or the records themselves:

    ```bash
    python review_orders.py > review_orders_log.jsonl
    ```

    ```python title="docs/snippets/pages/review_orders_sources.py:log"
    from review_orders import shop

    from desflow import DecisionLog

    shop(DecisionLog("review_orders_log.jsonl")).run()
    ```

=== "Low-level"

    ```bash
    python review_orders_low_level.py > review_orders_log.jsonl
    ```

    ```python title="docs/snippets/pages/review_orders_sources.py:low-level-log"
    from review_orders_low_level import run

    from desflow import DecisionLog

    run(DecisionLog("review_orders_log.jsonl"))
    ```

Each answer comes after the same delay as in the first run, and you do not need the program. An order that the first run did not have gets the `default`, with a warning. Keep one run in one file: desflow refuses a mix of two. Only the decisions are repeated, not other messages or changes of the first run.

---

## Compare a Model with a Rule

Is your model better for the shop than the simple rule it replaces? Let a variable choose who answers, and send it with each question:

=== "YAML"

    ```yaml title="docs/snippets/yaml/review_policy.yaml:policy"
    variables:
      policy: rule  # or model

    decisions:
      reviewer: {type: python, function: !python review_policy_logic.review}
    ```

    ```yaml title="docs/snippets/yaml/review_policy.yaml:review"
    review_order:
      resource: reviewers
      service_time: 5
      decide:
        from: reviewer
        send:
          amount: {gen: attr, name: amount}
          new_customer: {gen: attr, name: new_customer}
          policy: {gen: param, path: Shop.variables.policy}
        into: verdict
        default: accept
    ```

=== "Builder"

    ```python title="docs/snippets/pages/shop_forms.py:policy"
    app.add_variable("policy", "rule")  # or model
    app.add_decision("reviewer", PythonDecisions(review))

    @app.task(
        service_time=5,
        decide=Decide(
            from_="reviewer",
            send={
                "amount": generator({"gen": "attr", "name": "amount"}),
                "policy": generator({"gen": "param", "path": "Shop.variables.policy"}),
            },
            into="verdict",
            default="accept",
        ),
    )
    def review_order(task_id, entity):
        return {"verdict": entity.attributes["verdict"]}
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/decisions.py:low-level-policy"
    def order_with_policy(env, key, amount):
        """Sends who answers, rule or model, with the question."""
        policy = env.registry.get("Shop.variables.policy").value
        verdict = yield env.decide(
            "reviewer",
            {"amount": amount, "policy": policy},
            key=key,
            task="review",
            default="accept",
        )
        asked.append(verdict)
    ```

The function asks the one or the other:

```python title="docs/snippets/yaml/review_policy_logic.py"
"""The two reviewers of review_policy.yaml. The order says which one answers."""

import math


def review(request):
    """Asks the rule, or a small model in its place."""
    order = request["send"]
    if order["policy"] == "rule":
        return "reject" if order["amount"] > 400 else "accept"
    # A trained model takes the place of this score
    score = 0.006 * order["amount"] + 2.0 * order["new_customer"] - 3.5
    return "reject" if 1 / (1 + math.exp(-score)) > 0.5 else "accept"
```

Then an [experiment](../results/experiments.md) runs both on the same orders:

=== "YAML"

    ```yaml title="docs/snippets/yaml/review_policy_experiment.yaml:variants"
    measures: [tasks.pack_order.wait_mean, tasks.pack_order.finished,
               tasks.chargeback.finished]

    variants:
      rule: {}
      model: {Shop.variables.policy: model}

    compare:
      - {baseline: rule, variant: model}
    ```

=== "Builder"

    ```python title="docs/snippets/yaml/review_policy_study.py:study"
    EXPERIMENT = ExperimentSpec(
        experiment="review-policy",
        question="What does the model do to the packing queue, compared with the rule?",
        model=shop,
        until="4 h",
        replications=10,
        seed=42,
        measures=[
            "tasks.pack_order.wait_mean",
            "tasks.pack_order.finished",
            "tasks.chargeback.finished",
        ],
        variants={"rule": {}, "model": {"Shop.variables.policy": "model"}},
        compare=[Compare(baseline="rule", variant="model")],
        output="results/review-policy",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/yaml/review_policy_study_low_level.py:study"
    EXPERIMENT = ExperimentSpec(
        experiment="review-policy",
        question="What does the model do to the packing queue, compared with the rule?",
        model=LowLevelModel(model, sim_id="Shop"),
        until=4 * 3600,
        replications=10,
        seed=42,
        measures=[
            "tasks.pack_order.wait_mean",
            "tasks.pack_order.finished",
            "tasks.chargeback.finished",
        ],
        variants={"rule": {}, "model": {"Shop.variables.policy": "model"}},
        compare=[Compare(baseline="rule", variant="model")],
        output="results/review-policy",
    )
    ```

With the model, an order waits 9 seconds less before it is packed (between 3 and 15), because the model rejects more: 37 fewer orders are packed in four hours. Whether that is good depends on the bad orders, which are never paid. Your model knows them, because it makes the orders: here each has the attribute `bad`, which the reviewer cannot see, and a bad order that was packed goes to the task `chargeback`. With the rule 82 bad orders are packed, and with the model 16.

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/yaml/review_policy_experiment.yaml"
        # The Decisions by Other Programs page: the rule and the model review the same orders.
        # Run it with: desflow experiment review_policy_experiment.yaml
        experiment: review-policy

        question: What does the model do to the packing queue, compared with the rule?

        model: review_policy.yaml

        until: 4 h

        replications: 10

        seed: 42

        measures: [tasks.pack_order.wait_mean, tasks.pack_order.finished,
                   tasks.chargeback.finished]

        variants:
          rule: {}
          model: {Shop.variables.policy: model}

        compare:
          - {baseline: rule, variant: model}

        output: results/review-policy
        ```

        ```yaml title="docs/snippets/yaml/review_policy.yaml"
        # The Decisions by Other Programs page: the variable `policy` chooses who reviews an
        # order. Run it with: desflow run review_policy.yaml
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        variables:
          policy: rule  # or model

        decisions:
          reviewer: {type: python, function: !python review_policy_logic.review}

        resources:
          reviewers: {current_cap: 2, max_cap: 5}
          packers: {current_cap: 2, max_cap: 5}

        services:
          pack: {dist: lognormal, mean: 40, std: 10}

        arrivals:
          orders:
            dist: exponential
            rate: 0.05
            attributes:
              amount: {gen: uniform, low: 5, high: 500, decimals: 2}
              new_customer: {gen: integer, bounds: [0, 1]}
              # Large orders of new customers are often never paid. The reviewer cannot see it
              bad:
                gen: when
                condition: attr.new_customer == 1 and attr.amount > 250
                then: {gen: boolean, p: 0.6}
                else: {gen: boolean, p: 0.03}
            spawn: review_order

        tasks:
          review_order:
            resource: reviewers
            service_time: 5
            decide:
              from: reviewer
              send:
                amount: {gen: attr, name: amount}
                new_customer: {gen: attr, name: new_customer}
                policy: {gen: param, path: Shop.variables.policy}
              into: verdict
              default: accept
            payload:
              amount: {gen: attr, name: amount}
              verdict: {gen: attr, name: verdict}
            next:
              when:
                - {condition: attr.verdict == 'accept', task: pack_order}
          pack_order:
            service: pack
            resource: packers
            payload: {event_type: order_packed}
            next:
              when:
                - {condition: attr.bad, task: chargeback}
          # A bad order that was accepted
          chargeback:
            payload: {event_type: chargeback}

        egress:
          - {type: Console, when: events}

        run: {until: 4 h}
        ```

    === "Builder"

        ```python title="docs/snippets/yaml/review_policy_study.py"
        """What does the model do to the packing queue, compared with the rule?

        The Builder form of review_policy.yaml and review_policy_experiment.yaml. Keep it beside
        review_policy_logic.py. Run it with: python review_policy_study.py
        """

        from review_policy_logic import review

        from desflow import (
            Compare,
            Decide,
            ExperimentSpec,
            Next,
            PythonDecisions,
            Rule,
            SimulationContext,
            run_experiment,
        )
        from desflow.values import generator


        def shop() -> SimulationContext:
            """A new shop: the variable `policy` chooses who reviews an order."""
            app = (
                SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                .add_variable("policy", "rule")  # or model
                .add_decision("reviewer", PythonDecisions(review))
                .add_resource("reviewers", current_cap=2, max_cap=5)
                .add_resource("packers", current_cap=2, max_cap=5)
                .add_service("pack", dist="lognormal", mean=40, std=10)
                .add_arrival(
                    "orders",
                    dist="exponential",
                    rate=0.05,
                    attributes={
                        "amount": generator(
                            {"gen": "uniform", "low": 5, "high": 500, "decimals": 2}
                        ),
                        "new_customer": generator({"gen": "integer", "bounds": [0, 1]}),
                        # Large orders of new customers are often never paid. The reviewer
                        # cannot see it
                        "bad": generator(
                            {
                                "gen": "when",
                                "condition": "attr.new_customer == 1 and attr.amount > 250",
                                "then": {"gen": "boolean", "p": 0.6},
                                "else": {"gen": "boolean", "p": 0.03},
                            }
                        ),
                    },
                    spawn="review_order",
                )
            )

            @app.task(
                resource_id="reviewers",
                service_time=5,
                decide=Decide(
                    from_="reviewer",
                    send={
                        "amount": generator({"gen": "attr", "name": "amount"}),
                        "new_customer": generator({"gen": "attr", "name": "new_customer"}),
                        "policy": generator({"gen": "param", "path": "Shop.variables.policy"}),
                    },
                    into="verdict",
                    default="accept",
                ),
                next=Next(when=[Rule(condition="attr.verdict == 'accept'", task="pack_order")]),
            )
            def review_order(task_id, entity):
                return {"verdict": entity.attributes["verdict"]}

            @app.task(
                service_id="pack",
                resource_id="packers",
                next=Next(when=[Rule(condition="attr.bad", task="chargeback")]),
            )
            def pack_order(task_id):
                return {"event_type": "order_packed"}

            # A bad order that was accepted
            @app.task()
            def chargeback(task_id):
                return {"event_type": "chargeback"}

            return app


        EXPERIMENT = ExperimentSpec(
            experiment="review-policy",
            question="What does the model do to the packing queue, compared with the rule?",
            model=shop,
            until="4 h",
            replications=10,
            seed=42,
            measures=[
                "tasks.pack_order.wait_mean",
                "tasks.pack_order.finished",
                "tasks.chargeback.finished",
            ],
            variants={"rule": {}, "model": {"Shop.variables.policy": "model"}},
            compare=[Compare(baseline="rule", variant="model")],
            output="results/review-policy",
        )

        if __name__ == "__main__":
            for row in run_experiment(EXPERIMENT).comparisons:
                print(f"{row['measure']}: {row['difference']:.1f} ± {row['half_width']:.1f}")
        ```

    === "Low-level"

        ```python title="docs/snippets/yaml/review_policy_study_low_level.py"
        """What does the model do to the packing queue, compared with the rule?

        The Low-level form of review_policy.yaml and review_policy_experiment.yaml. Keep it
        beside review_policy_logic.py. Times are in seconds. Run it with:
        python review_policy_study_low_level.py
        """

        from review_policy_logic import review

        from desflow import (
            CapacityConfig,
            Compare,
            DistributionConfig,
            DynamicResource,
            ExperimentSpec,
            LowLevelModel,
            PythonDecisions,
            SimParameter,
            run_experiment,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            variables={"policy": "rule"},  # or model
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.05)},
            service={"pack": DistributionConfig(dist="lognormal", mean=40, std=10)},
            resources={
                "reviewers": CapacityConfig(current_cap=2, max_cap=5),
                "packers": CapacityConfig(current_cap=2, max_cap=5),
            },
        )


        def order(env, sampler, reviewers, packers, number, facts, bad):
            """One order: reviewed, and packed when it is accepted."""
            with reviewers.request() as request:
                yield request
                policy = env.registry.get("Shop.variables.policy").value
                verdict = yield env.decide(
                    "reviewer",
                    {**facts, "policy": policy},
                    key=f"orders-{number + 1}",
                    task="review_order",
                    instance=number,
                    default="accept",
                )
                yield env.timeout(5)
            if verdict != "accept":
                return
            env.stats.task_queued("pack_order", number)
            with packers.request() as request:
                yield request
                env.stats.task_started("pack_order", number)
                yield env.timeout(sampler.sample(env.registry.get_config("Shop.service.pack")))
            env.stats.task_finished("pack_order", number)
            if bad:  # a bad order that was accepted
                env.stats.task_queued("chargeback", number)
                env.stats.task_started("chargeback", number)
                env.stats.task_finished("chargeback", number)


        def orders(env, sampler, reviewers, packers):
            """Each order has an amount, a new or known customer, and may never be paid."""
            draw = "arrivals.orders.attributes"
            amounts = sampler.generator(f"{draw}.amount")
            new = sampler.generator(f"{draw}.new_customer")
            risky, normal = (sampler.generator(f"{draw}.bad.{x}") for x in ("then", "else"))
            gap = env.registry.get_config("Shop.arrival.orders")
            number = 0
            while True:
                yield env.timeout(sampler.sample(gap))
                facts = {
                    "amount": round(float(amounts.uniform(5, 500)), 2),
                    "new_customer": int(new.integers(0, 1, endpoint=True)),
                }
                # Large orders of new customers are often never paid. The reviewer cannot see it
                if facts["new_customer"] and facts["amount"] > 250:
                    bad = risky.random() < 0.6
                else:
                    bad = normal.random() < 0.03
                env.process(order(env, sampler, reviewers, packers, number, facts, bad))
                number += 1


        def model(env, sampler):
            """The shop in a given environment: the experiment sets the statistics."""
            env.registry.register_sim_parameter(PARAMS)
            env.setup_decisions({"reviewer": PythonDecisions(review)})
            reviewers = DynamicResource(env, "Shop", "reviewers")
            packers = DynamicResource(env, "Shop", "packers")
            env.process(orders(env, sampler, reviewers, packers))


        EXPERIMENT = ExperimentSpec(
            experiment="review-policy",
            question="What does the model do to the packing queue, compared with the rule?",
            model=LowLevelModel(model, sim_id="Shop"),
            until=4 * 3600,
            replications=10,
            seed=42,
            measures=[
                "tasks.pack_order.wait_mean",
                "tasks.pack_order.finished",
                "tasks.chargeback.finished",
            ],
            variants={"rule": {}, "model": {"Shop.variables.policy": "model"}},
            compare=[Compare(baseline="rule", variant="model")],
            output="results/review-policy",
        )

        if __name__ == "__main__":
            for row in run_experiment(EXPERIMENT).comparisons:
                print(f"{row['measure']}: {row['difference']:.1f} ± {row['half_width']:.1f}")
        ```

Save them with `review_policy_logic.py` in one folder, and run the study:

=== "YAML"

    ```bash
    desflow experiment review_policy_experiment.yaml
    ```

=== "Builder"

    ```bash
    python review_policy_study.py
    ```

=== "Low-level"

    ```bash
    python review_policy_study_low_level.py
    ```

---

## Write Your Own Source

To ask in another way, extend `BaseDecisions`. This one answers all waiting questions in one go, as a model that works in batches does:

```python title="docs/snippets/pages/decisions.py:own"
class BatchReviewer(BaseDecisions):
    """Answers all waiting requests in one step, as a model that takes batches does."""

    async def run(self, requests, answer):
        while True:
            batch = [await requests.get()]
            while not requests.empty():
                batch.append(requests.get_nowait())
            for request in batch:
                answer(request["id"], review(request))
```

---

## Good to Know

- **Only a field, and no decision?** When your function only fills a field of the record, [`gen: call`](../../how-to/tools/yaml-advanced.md) is simpler. Use `decide` when the task must wait for the answer, when the answer changes what happens next, or when another program gives it.
- **An interrupted task asks again.** The first question is dropped.
- **Does your function remember things**, such as a list of past orders in its module? The runs of an experiment share that memory, so the second starts with what the first left. Clear it at the start of each run with [`run.before`](../time-and-pacing/run-length.md#set-up-before-the-run).
- **`patience` covers the queue** before the reviewer is free, not the wait for the answer.
- **If the program stops**, all open and later questions get the `default`, and the log has an error.
- **If your function raises an error**, that order gets the `default` and the log has a warning. The run goes on and ends as usual, and an experiment writes its report too. So look for `"source": "default"` in the records with the status `decided` before you trust the result.
- **Replications and experiments** do not connect to Kafka, so a `kafka` source always gives the `default` there. A function and a log work as usual.
- **Answers are JSON.** A date that your function returns arrives as text, and a tuple as a list.

---

## Example: Review Orders

The whole shop. Two reviewers need 5 seconds for each order, and the accepted ones go on to the packers.

=== "YAML"

    ```yaml title="docs/snippets/yaml/review_orders.yaml"
    # A shop where a function outside the model reviews each order before it is packed.
    # Run it with: desflow run review_orders.yaml
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      reviewers: {current_cap: 2, max_cap: 5}
      packers: {current_cap: 2, max_cap: 5}

    services:
      pack: {dist: lognormal, mean: 20, std: 5}

    decisions:
      reviewer: {type: python, function: !python review_orders_logic.review}

    arrivals:
      orders:
        dist: exponential
        rate: 0.05
        max_events: 20
        attributes:
          amount: {gen: uniform, low: 5, high: 500, decimals: 2}
        spawn: review_order

    tasks:
      review_order:
        resource: reviewers
        service_time: 5
        decide:
          from: reviewer
          send:
            amount: {gen: attr, name: amount}
          into: verdict
          timeout: 1 min
          default: accept
        payload:
          event_type: order_reviewed
          amount: {gen: attr, name: amount}
          verdict: {gen: attr, name: verdict}
        next:
          when:
            - {condition: attr.verdict == 'accept', task: pack_order}
      pack_order:
        service: pack
        resource: packers
        payload: {event_type: order_packed}

    egress:
      - type: Console
        config: {format: json}
        when: events
    ```

    Save it as `review_orders.yaml`, with the function from [Ask a Function](#ask-a-function) as `review_orders_logic.py` beside it, and run it:

    ```bash
    desflow run review_orders.yaml
    ```

=== "Builder"

    ```python title="docs/snippets/pages/review_orders.py"
    """A shop where a function outside the model reviews each order before it is packed.

    The Builder form of review_orders.yaml. Run it with: python review_orders.py
    """

    from desflow import (
        ConsoleEgress,
        Decide,
        Next,
        PythonDecisions,
        Rule,
        SimulationContext,
    )
    from desflow.values import generator


    def review(request):
        """Rejects an order above 400."""
        return "reject" if request["send"]["amount"] > 400 else "accept"


    def shop(source) -> SimulationContext:
        """Twenty orders, each reviewed by `source` and packed when it is accepted."""
        app = (
            SimulationContext(sim_id="Shop", factor=0, random_seed=42)
            .add_resource("reviewers", current_cap=2, max_cap=5)
            .add_resource("packers", current_cap=2, max_cap=5)
            .add_service("pack", dist="lognormal", mean=20, std=5)
            .add_decision("reviewer", source)
            .add_arrival(
                "orders",
                dist="exponential",
                rate=0.05,
                max_events=20,
                attributes={
                    "amount": generator(
                        {"gen": "uniform", "low": 5, "high": 500, "decimals": 2}
                    )
                },
                spawn="review_order",
            )
            .add_egress(ConsoleEgress(format="json"), when="events")
        )

        @app.task(
            resource_id="reviewers",
            service_time=5,
            decide=Decide(
                from_="reviewer",
                send={"amount": generator({"gen": "attr", "name": "amount"})},
                into="verdict",
                timeout="1 min",
                default="accept",
            ),
            next=Next(when=[Rule(condition="attr.verdict == 'accept'", task="pack_order")]),
        )
        def review_order(task_id, entity):
            return {
                "event_type": "order_reviewed",
                "amount": entity.attributes["amount"],
                "verdict": entity.attributes["verdict"],
            }

        @app.task(service_id="pack", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed"}

        return app


    if __name__ == "__main__":
        shop(PythonDecisions(review)).run()
    ```

    ```bash
    python review_orders.py
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/review_orders_low_level.py"
    """A shop where a function outside the model reviews each order before it is packed.

    The Low-level form of review_orders.yaml. Run it with: python review_orders_low_level.py
    """

    import itertools

    from desflow import (
        CapacityConfig,
        ConsoleEgress,
        DistributionConfig,
        DynamicRealtimeEnvironment,
        DynamicResource,
        PythonDecisions,
        Sampler,
        SimParameter,
    )

    PARAMS = SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.05)},
        service={"pack": DistributionConfig(dist="lognormal", mean=20, std=5)},
        resources={
            "reviewers": CapacityConfig(current_cap=2, max_cap=5),
            "packers": CapacityConfig(current_cap=2, max_cap=5),
        },
    )


    def review(request):
        """Rejects an order above 400."""
        return "reject" if request["send"]["amount"] > 400 else "accept"


    def order(env, sampler, reviewers, packers, number, amount, packed):
        """One order: reviewed, and packed when it is accepted."""
        key = f"orders-{number + 1}"

        def publish(task, value, instance=number):
            env.publish_event(key, value, task=task, instance=instance)

        publish("review_order", {"status": "queued"})
        with reviewers.request() as request:
            yield request
            publish("review_order", {"status": "started"})
            # The reviewer is busy until the answer is there
            verdict = yield env.decide(
                "reviewer",
                {"amount": amount},
                key=key,
                task="review_order",
                instance=number,
                timeout=60,
                default="accept",
            )
            yield env.timeout(5)
            reviewed = {"event_type": "order_reviewed", "amount": amount}
            publish("review_order", {**reviewed, "verdict": verdict})
        if verdict != "accept":
            return
        path_id = "Shop.service.pack"
        instance = next(packed)  # the accepted orders have a count of their own
        packing = {"path_id": path_id, "sim_id": "Shop", "service": "pack"}
        publish("pack_order", {**packing, "status": "queued"}, instance)
        with packers.request() as request:
            yield request
            publish("pack_order", {**packing, "status": "started"}, instance)
            yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
            publish("pack_order", {"event_type": "order_packed"}, instance)


    def orders(env, sampler, reviewers, packers):
        """Twenty orders, each with an amount."""
        amounts = sampler.generator("arrivals.orders.attributes.amount")
        packed = itertools.count()
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in range(20):
            yield env.timeout(sampler.sample(gap))
            amount = round(float(amounts.uniform(5, 500)), 2)
            env.process(order(env, sampler, reviewers, packers, number, amount, packed))


    def run(source):
        """The shop, reviewed by `source`."""
        env = DynamicRealtimeEnvironment(factor=0)
        env.registry.register_sim_parameter(PARAMS)
        env.setup_egress(
            [ConsoleEgress(format="json")],
            predicates=[lambda record: record["stream_type"] == "event"],
        )
        env.setup_decisions({"reviewer": source})
        reviewers = DynamicResource(env, "Shop", "reviewers")
        packers = DynamicResource(env, "Shop", "packers")
        env.process(orders(env, Sampler(seed=42), reviewers, packers))
        try:
            env.run()
        finally:
            env.teardown()


    if __name__ == "__main__":
        run(PythonDecisions(review))
    ```

    ```bash
    python review_orders_low_level.py
    ```

The order `orders-7` costs 462.23, so the function rejects it. Its events are the request for a reviewer, the start of the review, the decision and the end of the review, and none from `pack_order`:

```text
{"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"queued"}}
{"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"decided","key":"orders-7","visit":1,"request":1,"task":"review_order","asked_at":152.73298030484568,"answered_at":152.73298030484568,"answer":"reject","source":"answer"}}
{"stream_type":"event","sim_ts":157.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"event_type":"order_reviewed","amount":462.23,"verdict":"reject"}}
```
