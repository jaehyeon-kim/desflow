"""Coming from SimPy: a SimPy shop and its desflow port, order by order, on the same random numbers.

The SimPy program draws from the random sequences that desflow uses, so every order must finish at
the same time in both. The script fails when one differs.
"""

import simpy

from desflow import Sampler, SimulationContext

HOUR = 3600


def simpy_shop():
    """The shop in plain SimPy: the finishing time of each order."""
    # --8<-- [start:streams]
    # The random sequences that desflow uses with random_seed=42
    sampler = Sampler(seed=42)
    gaps = sampler.generator("arrival.orders")
    packing = sampler.generator("service.packing")
    # --8<-- [end:streams]
    env = simpy.Environment()
    packers = simpy.Resource(env, capacity=1)
    finished = []

    def pack_order():
        with packers.request() as request:
            yield request
            yield env.timeout(float(packing.exponential(1.5)))
        finished.append(env.now)

    def orders():
        while True:
            yield env.timeout(float(gaps.exponential(2.0)))
            env.process(pack_order())

    env.process(orders())
    env.run(until=HOUR)
    return finished


def desflow_shop():
    """The port: the finishing time of each order, from its records."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
    app.add_arrival("orders", dist="exponential", mean=2.0, spawn="pack_order")
    app.add_service("packing", dist="exponential", mean=1.5)
    app.add_resource("packers", current_cap=1, max_cap=1)
    finished = []

    @app.task(service_id="packing", resource_id="packers", next="note")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    @app.task()
    def note(task_id, context):
        finished.append(context.env.now)
        return {"event_type": "noted"}

    app.run(until=HOUR)
    return finished


if __name__ == "__main__":
    # --8<-- [start:compare]
    theirs, ours = simpy_shop(), desflow_shop()
    assert theirs == ours  # the same finishing time for each order
    print(len(ours), "orders finish at the same times")
    # --8<-- [end:compare]
