"""How Long Does the Run Wait: a function reviews each order, and a program behind Kafka
plans its route.

It needs a Kafka broker with TLS at 127.0.0.1:9092, the topics route-requests and
route-answers, and a program that answers. Without an answer, the route is None. Keep
routing_logic.py in the same folder.
Run it with: python route_orders.py
"""

from routing_logic import review

from desflow import (
    ConsoleEgress,
    Decide,
    KafkaDecisions,
    PythonDecisions,
    SimulationContext,
)

app = SimulationContext(sim_id="Shop", factor=1)
app.add_egress(ConsoleEgress(format="json"))
app.add_arrival("orders", dist="constant", value=10, spawn="review_order")

# --8<-- [start:settings]
# Up to 8 calls at the same time. At factor 0, 5 real seconds from each request
# to its answer
app.add_decision("reviewer", PythonDecisions(review, max_in_flight=8, wait_limit=5))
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
        ssl={},  # the certificates of the system
    ),
)
# --8<-- [end:settings]


@app.task(decide=Decide(from_="reviewer", into="verdict"), next="plan_route")
def review_order(task_id, entity):
    return {"verdict": entity.attributes["verdict"]}


@app.task(decide=Decide(from_="planner", into="route"))
def plan_route(task_id, entity):
    return {"route": entity.attributes["route"]}


if __name__ == "__main__":
    app.run(until="1 min")
