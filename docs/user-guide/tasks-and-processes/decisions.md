# Decisions

This page shows how a [task](tasks.md) asks a program outside the model for a decision and goes on with the answer.

---

## What It Is

Some steps of a process are decided by a program, not by a distribution: a fraud model that accepts an order, a planner that picks a route, an AI agent that answers a customer. A task with `decide` sends that program what it needs to know, waits for the answer, and stores it in an attribute of the entity. The service time, the payload and `next` then read the answer.

So the program works inside a model of the process around it. You see what its decisions do to the queues, and what a slow answer costs.

| Source | What answers | Use it when |
|---|---|---|
| `python` | a function of yours, plain or async | the program is Python code, or has an API that a function can call |
| `kafka` | any program that reads one Kafka topic and writes another | the program runs on its own, as it does in production |
| `log` | the decisions of an earlier run | you want the same decisions again, without the program |

---

## How to Use It

### Ask a Function

In this shop a reviewer looks at each order before it is packed. [Example: Review Orders](#example-review-orders) has the whole file. The verdict comes from a function, which takes the request and returns the answer:

```python title="docs/snippets/yaml/review_orders_logic.py"
"""The reviewer of review_orders.yaml. A model or an agent takes its place."""


def review(request):
    """Rejects an order above 400."""
    return "reject" if request["send"]["amount"] > 400 else "accept"
```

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
        decide={
            "from": "reviewer",
            "send": {"amount": generator({"gen": "attr", "name": "amount"})},
            "into": "verdict",
            "timeout": "1 min",
            "default": "accept",
        },
        next={"when": [{"condition": "attr.verdict == 'accept'", "task": "pack"}]},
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

The keys of `decide` are:

- `from` is the name of the source.
- `send` holds the values the source decides on, each a constant or a generator.
- `into` is the attribute that takes the answer. An expression reads it as `attr.verdict`.
- `timeout` is how long the task waits, in simulation time. It counts in a paced run only. At `factor` 0 the source's `wait_limit` takes its place.
- `default` is the answer when none came in time, or when the source failed. Without it the answer is `None`.

### Ask a Program over Kafka

With `type: kafka` the run writes each request to one topic and reads the answers from another. The two programs know nothing of each other but the topics. [`review_orders_kafka.yaml`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/yaml/review_orders_kafka.yaml) is the same shop with this source:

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

    `KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")` takes the place of the function in `setup_decisions`.

A request is a JSON message with an `id`, what it is about and the values of `send`:

```json
{"id": "5d0c1f7a92be-1", "key": "orders-1", "visit": 1, "task": "review_order", "sim_ts": 6.28, "send": {"amount": 230.85}}
```

The answer is a JSON message with the same `id` and a `value`. This program answers the shop's requests:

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

Save it beside `review_orders_kafka.yaml` and `review_orders_logic.py`. Start it first, then the simulation in a second terminal. Both need the `kafka` extra:

```bash
python review_orders_answers.py
desflow run review_orders_kafka.yaml
```

### Set the Limits of a Source

A source has settings of its own beside those of the task. `max_in_flight` lets a function answer several requests at the same time. `wait_limit` is how many real seconds an unpaced run waits for an answer, counted from the request. The time a request waits for an earlier call to end counts too, so raise `max_in_flight` or `wait_limit` when a slow function gets many requests at once. A Kafka source takes the `topic_policy` of the [Kafka connectors](../live-runs-and-connectors/egress.md#kafka), and `config` for further settings of the clients:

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

    `PythonDecisions` and `KafkaDecisions` take the same settings.

### Write Your Own Source

A class of your own can ask a system in another way than with a function call or over Kafka. It extends `BaseDecisions` and writes `run`, which reads the requests from a queue and calls `answer` with the `id` and the value of each. `add_decision` and `setup_decisions` take an object of it:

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

### Repeat the Decisions of a Run

Each decision is published as an event with the status `decided`, so the events of a run are also the log of its decisions:

<!-- records: decided-record -->
```text
{"stream_type": "event", "sim_ts": 152.73298030484568, "timestamp": "...", "key": "orders-7", "task": "review_order", "instance": 6, "value": {"status": "decided", "key": "orders-7", "visit": 1, "request": 1, "task": "review_order", "asked_at": 152.73298030484568, "answered_at": 152.73298030484568, "answer": "reject", "source": "answer"}}
```

`type: log` gives them again, each after the delay it had. The program that made them is not needed, so a change elsewhere in the model can be compared under the same decisions. Keep the records of the first run in a file:

```bash
desflow run review_orders.yaml > review_orders_log.jsonl
```

=== "YAML"

    ```yaml title="docs/snippets/yaml/review_orders_log.yaml:decisions"
    decisions:
      reviewer: {type: log, path: review_orders_log.jsonl}
    ```

    `path` is a JSONL or Parquet file, or a folder of them, such as a storage sink writes. Use JSONL when the answers differ in type or are mappings with different keys, because a Parquet column has one type for all of them.

=== "Builder"

    `DecisionLog` takes the same paths, or the records themselves:

    ```python title="docs/snippets/pages/decisions.py:log"
    # The events of the first run hold its decisions
    log = DecisionLog(records.table().to_pylist())
    again, repeated = shop(log)
    ```

=== "Low-level"

    `env.setup_decisions({"reviewer": DecisionLog("review_orders_log.jsonl")})` takes the log in place of the function.

A decision is found by the entity's key, the task and the number of the entity's visit to that task. One that the log does not hold is the `default`, with a warning. A request that an interrupt or the end of the run ended first has a record too, with the status `undecided`, so the second run waits as long as the first did. `request` counts the requests of one visit. The log holds one run: with the records of two in a folder, the model is refused.

---

## How It Works

The task asks once it has its resource, and before its service. So the reviewer is busy while the answer is awaited, and the wait counts in the task's service time, not in its queueing time. A task without a resource only waits.

What the clock does during the wait depends on the pace of the run:

- **At `factor` 0,** the clock stops until the answers have come. Requests made at the same simulation time wait together, and their answers are applied in the order of the requests, so a run with a seed repeats whichever answer came first. `timeout` cannot pass while the clock stands still. `wait_limit` of the source takes its place: 60 real seconds after the request, unless you set another number, the `default` is the answer.
- **In a paced run,** the clock goes on, and the answer applies when it arrives. Here `timeout` counts, and an answer that comes after it is dropped with a warning.

A function runs in a thread beside the simulation. `max_in_flight` allows more than one call at a time, which an async function that calls an API can use. The default is 1, so a function that keeps state is safe.

---

## Stability and Limits

- **An interrupted task asks again.** An interrupt ends the request, and a task that resumes makes a new one. `patience` covers the queue before the resource, not the wait for the answer.
- **An answer is a JSON value,** the one its record holds. A date, a `Decimal` or the like that a function returns reaches the task as text, and a tuple as a list.
- **A source that stops** gives the `default` at once, for the open requests and for each one after them, with an error in the log.
- **Replications and `desflow experiment`** run without connections to other programs, so a `kafka` source gives the `default` each time, with one warning. A `python` and a `log` source work as in any run.
- **A log repeats the decisions, and nothing else.** A live parameter change or a message of the first run is not in it.
- **An answer nobody waits for,** such as one left on the topic by an earlier run, is dropped. Each run puts a random part in its ids, so an old answer never matches.

---

## Example: Review Orders

This is the whole shop. Two reviewers take 5 seconds for each order, and the accepted ones go on to the packers.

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

    The order `orders-7` costs 462.23, so the function rejects it. Its events are the request for a reviewer, the start of the review, the decision and the end of the review, and none from `pack_order`:

    ```text
    {"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"queued"}}
    {"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"started"}}
    {"stream_type":"event","sim_ts":152.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"status":"decided","key":"orders-7","visit":1,"request":1,"task":"review_order","asked_at":152.73298030484568,"answered_at":152.73298030484568,"answer":"reject","source":"answer"}}
    {"stream_type":"event","sim_ts":157.73298030484568,"timestamp":"...","key":"orders-7","task":"review_order","instance":6,"value":{"event_type":"order_reviewed","amount":462.23,"verdict":"reject"}}
    ```

=== "Builder"

    [`decisions.py`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/pages/decisions.py) writes the shop with the builder for three orders, and runs it a second time from the log of the first.

=== "Low-level"

    The same file, [`decisions.py`](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/pages/decisions.py), asks the function from a SimPy process for each order.
