"""The Decisions page: a task that asks a function whether to accept an order.

The builder and the low-level API ask the same function about the same three orders,
and a second run gives the decisions of the first again.
"""

from desflow import (
    BaseDecisions,
    Decide,
    DecisionLog,
    DynamicRealtimeEnvironment,
    InMemoryEgress,
    KafkaDecisions,
    Next,
    PythonDecisions,
    Rule,
    SimParameter,
    SimulationContext,
)
from desflow.values import generator

ORDERS = [
    {"time": 0, "id": "order-1", "amount": 120},
    {"time": 10, "id": "order-2", "amount": 480},
    {"time": 20, "id": "order-3", "amount": 35},
]


# --8<-- [start:function]
def review(request):
    """Rejects an order above 400."""
    return "reject" if request["send"]["amount"] > 400 else "accept"


# --8<-- [end:function]


def shop(source) -> tuple[SimulationContext, InMemoryEgress]:
    """Three orders, one every 10 seconds, each reviewed and then packed."""
    records = InMemoryEgress()
    app = (
        SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
        .add_resource("reviewers", current_cap=1, max_cap=1)
        .add_arrival_replay(
            "orders",
            ORDERS,
            key=generator({"gen": "attr", "name": "id"}),
            spawn="review_order",
        )
        .add_egress(records)
    )

    # --8<-- [start:builder]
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

    # --8<-- [end:builder]

    @app.task(service_time=20)
    def pack(task_id, entity):
        return {"event_type": "packed"}

    return app, records


# --8<-- [start:low-level]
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
# --8<-- [end:low-level]


def verdicts(records: InMemoryEgress) -> list[tuple[str, str, str]]:
    """The key, the answer and its source of each decision."""
    decided = [
        record
        for record in records.table().to_pylist()
        if record.get("status") == "decided"
    ]
    return [(one["key"], one["answer"], one["source"]) for one in decided]


first, records = shop(PythonDecisions(review))
first.run(until=60)
print(verdicts(records))

# --8<-- [start:log]
# The events of the first run hold its decisions
log = DecisionLog(records.table().to_pylist())
again, repeated = shop(log)
# --8<-- [end:log]
again.run(until=60)
print(verdicts(repeated))

# Naming a source opens no connection
app = SimulationContext(sim_id="Shop", factor=1)

# --8<-- [start:kafka]
app.add_decision(
    "reviewer",
    KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers"),
)
# --8<-- [end:kafka]

# --8<-- [start:settings]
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
# --8<-- [end:settings]


# --8<-- [start:low-level-kafka]
answers = KafkaDecisions("127.0.0.1:9092", "review-requests", "review-answers")
kafka_env = DynamicRealtimeEnvironment(factor=1)
kafka_env.setup_decisions({"reviewer": answers})
# --8<-- [end:low-level-kafka]
kafka_env.teardown()

settings_env = DynamicRealtimeEnvironment(factor=1)
# --8<-- [start:low-level-settings]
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
# --8<-- [end:low-level-settings]
settings_env.teardown()

env = DynamicRealtimeEnvironment(factor=0)
# --8<-- [start:low-level-log]
# The answers of an earlier run take the place of the function
env.setup_decisions({"reviewer": DecisionLog(records.table().to_pylist())})
# --8<-- [end:low-level-log]
env.teardown()

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(sim_id="Shop", variables={"policy": "rule"})
)
env.setup_decisions({"reviewer": PythonDecisions(lambda one: one["send"]["policy"])})
asked = []


# --8<-- [start:low-level-policy]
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


# --8<-- [end:low-level-policy]
env.process(order_with_policy(env, "order-1", 120))
env.run()
env.teardown()
assert asked == ["rule"]


# --8<-- [start:own]
class BatchReviewer(BaseDecisions):
    """Answers all waiting requests in one step, as a model that takes batches does."""

    async def run(self, requests, answer):
        while True:
            batch = [await requests.get()]
            while not requests.empty():
                batch.append(requests.get_nowait())
            for request in batch:
                answer(request["id"], review(request))


# --8<-- [end:own]

batched, in_batches = shop(BatchReviewer())
batched.run(until=60)
print(verdicts(in_batches))
