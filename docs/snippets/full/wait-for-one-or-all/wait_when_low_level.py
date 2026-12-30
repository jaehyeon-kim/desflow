"""An order goes on with two answers of three, the stock among them.

wait_when.yaml in the low-level API. Run it with: python wait_when_low_level.py
"""

from simpy.events import Condition

from desflow import ConsoleEgress, SimulationContext


# --8<-- [start:when]
def approve(env):
    """Go on with two answers, the stock among them."""
    stock, payment, address = env.timeout(1), env.timeout(3), env.timeout(6)

    def enough(events, count):
        return count >= 2 and stock.processed

    yield Condition(env, enough, [stock, payment, address])
    value = {"event_type": "approved", "address_done": address.processed}
    env.publish_event("orders-1", value, task="approve")


# --8<-- [end:when]


def model(env, sampler):
    return [env.process(approve(env))]


app = SimulationContext("Shop", factor=0).add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=30)
