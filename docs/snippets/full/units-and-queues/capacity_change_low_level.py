"""A change of the capacity and a family: 5 packers become 2 after 5 seconds, and each
packed order is checked at the bench with the shortest line.

Run it with: python capacity_change_low_level.py
"""

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

ONE = CapacityConfig(current_cap=1, max_cap=1)
PARAMS = SimParameter(
    sim_id="Shop",
    resources={
        "packers": CapacityConfig(current_cap=5, max_cap=5),
        "bench[0]": ONE,
        "bench[1]": ONE,
        "bench[2]": ONE,
    },
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its processes."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")

    # --8<-- [start:benches]
    # Three benches, each an ordinary resource of one unit with its own line
    benches = [DynamicResource(env, "Shop", f"bench[{n}]") for n in range(3)]

    def check(env, key):
        # The bench with the fewest users and waiting requests
        bench = min(benches, key=lambda one: one.in_use + len(one.queue))
        with bench.request() as request:
            yield request
            yield env.timeout(4)
        env.publish_event(key, {"event_type": "checked"})

    # --8<-- [end:benches]

    def pack(env, key):
        with packers.request() as request:
            yield request
            yield env.timeout(10)
        env.publish_event(key, {"event_type": "packed"})
        env.process(check(env, key))

    def orders(env):
        for number in range(1, 9):
            yield env.timeout(1.2)
            env.process(pack(env, f"orders-{number}"))

    # --8<-- [start:capacity]
    def capacity_drop(env):
        """Takes 3 of 5 packers off the floor at t=5 s. Orders being packed are not stopped."""
        yield env.timeout(5.0)
        env.registry.update("Shop.resources.packers.current_cap", 2)
        yield env.timeout(0.1)  # the resource applies the change in its own process
        print(f"capacity {packers.capacity}, in use {packers.in_use}")

    # --8<-- [end:capacity]

    return [env.process(orders(env)), env.process(capacity_drop(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
