"""The same customers every night, builder API: the file customers.csv holds them, and
each order belongs to one of them. Run it with: python same_customers.py"""

from pathlib import Path

from desflow import SimulationContext
from desflow.values import Template

CUSTOMERS = Path(__file__).parent / "customers.csv"


def shop() -> SimulationContext:
    """The shop, with no sink."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    # All rows of the file have the time 0, so every customer is there at the start
    app.add_arrival_replay(
        "customers",
        CUSTOMERS,
        time="time",
        unit="s",
        fields=["customer_id", "country"],
        spawn="customer",
    )
    app.add_arrival("orders", dist="exponential", rate=1, spawn="order")
    order_payload = Template(
        {
            "order_id": {"gen": "uuid"},
            "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
        },
        name="tasks.order",
    )

    # history keeps the finished records, which the orders look up
    @app.task(history=1000)
    def customer(task_id, entity):
        return dict(entity.attributes)

    @app.task()
    def order(task_id):
        return order_payload

    return app


if __name__ == "__main__":
    from desflow import ConsoleEgress

    shop().add_egress(ConsoleEgress(format="json")).run(until=10)
