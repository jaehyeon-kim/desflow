"""How Long Does the Run Wait: a function reviews each order, and a program behind Kafka
plans its route.

It needs a Kafka broker with TLS at 127.0.0.1:9092, the topics route-requests and
route-answers, and a program that answers. Without an answer, the route is None. Keep
routing_logic.py in the same folder.
Run it with: python route_orders_low_level.py
"""

import itertools

from routing_logic import review

from desflow import (
    ConsoleEgress,
    KafkaDecisions,
    PythonDecisions,
    SimulationContext,
)


def order(env, key):
    verdict = yield env.decide("reviewer", {}, key=key, task="review_order")
    env.publish_event(key, {"verdict": verdict})
    route = yield env.decide("planner", {}, key=key, task="plan_route")
    env.publish_event(key, {"route": route})


def orders(env):
    for number in itertools.count(1):
        yield env.timeout(10)
        env.process(order(env, f"orders-{number}"))


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    # --8<-- [start:settings]
    env.setup_decisions(
        {
            # Up to 8 calls at the same time. At factor 0, 5 real seconds from each
            # request to its answer
            "reviewer": PythonDecisions(review, max_in_flight=8, wait_limit=5),
            # The topics are there already, and the broker asks for TLS
            "planner": KafkaDecisions(
                "127.0.0.1:9092",
                "route-requests",
                "route-answers",
                topic_policy="manual",
                wait_limit=20,
                security_protocol="SSL",
                ssl={},  # the certificates of the system
            ),
        }
    )
    # --8<-- [end:settings]
    env.process(orders(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=1)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
