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
        next=Next(when=[Rule(condition="attr.verdict == 'accept'", task="pack_order")]),
    )
    def review_order(task_id, entity):
        return {
            "event_type": "order_reviewed",
            "amount": entity.attributes["amount"],
            "verdict": entity.attributes["verdict"],
        }

    # --8<-- [end:builder]

    @app.task(service_id="pack", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


if __name__ == "__main__":
    shop(PythonDecisions(review)).run()
