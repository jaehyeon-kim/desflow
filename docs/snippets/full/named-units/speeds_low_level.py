"""Speeds and working hours: three named packers with a speed of their own. One of them
starts work after a minute, and one goes home then.

Run it with: python speeds_low_level.py
"""

from desflow import ConsoleEgress, SimulationContext, Unit, UnitResource


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its processes."""

    # --8<-- [start:units]
    packers = UnitResource(
        env,
        "Shop",
        "packers",
        units={
            "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
            "ben": Unit(speed=0.8),
            "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
        },
    )

    def pack_order(env, key):
        with packers.request() as request:
            yield request
            packer = request.unit  # a ResourceUnit, with its name and its present speed
            speed = packer.speed
            yield env.timeout(60 / speed)  # the process divides the time itself
        value = {"event_type": "order_packed", "packer": packer.name, "speed": speed}
        env.publish_event(key, value)

    def change_shift(env):
        yield env.timeout(60)
        env.registry.update("Shop.resources.packers.units.cy.on_duty", True)
        # Ana goes home once she has ended her order
        env.registry.update("Shop.resources.packers.units.ana.on_duty", False)

    # --8<-- [end:units]

    def orders(env):
        for number in range(1, 7):
            env.process(pack_order(env, f"orders-{number}"))
            yield env.timeout(20)

    return [env.process(orders(env)), env.process(change_shift(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
