"""Name an Event and Cancel It: an order asks for three packers at once, packs with the
first it gets, and cancels the other two requests.

Run it with: python pool_of_requests_low_level.py
"""

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop", resources={"packers": CapacityConfig(current_cap=1, max_cap=1)}
)


# --8<-- [start:pool]
def model(env, sampler):
    env.registry.register_sim_parameter(PARAMS)  # one packer
    packers = DynamicResource(env, "Shop", "packers")

    def order():
        pool = [packers.request() for _ in range(3)]
        yield pool[0]
        yield env.timeout(2)  # the service
        granted = [request.triggered for request in pool]
        env.publish_event("orders-1", {"event_type": "packed", "granted": granted})
        for request in pool[1:]:
            request.cancel()  # a request not granted leaves the line
        packers.release(pool[0])

    def late_order():
        yield env.timeout(1)
        with packers.request() as request:
            yield request
            yield env.timeout(1)
        env.publish_event("late-1", {"event_type": "late_packed"})

    env.process(order())
    env.process(late_order())


# --8<-- [end:pool]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=30)
