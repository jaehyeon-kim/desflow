"""Workers with skills: an order waits for a packer who can pack it, while the ones behind
it in the queue go on.

Run it with: python skills_low_level.py
"""

from desflow import ConsoleEgress, SimulationContext, Unit, UnitResource

KINDS = ["standard", "fragile"]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""

    # --8<-- [start:skills]
    packers = UnitResource(
        env,
        "Shop",
        "packers",
        units={
            "ana": Unit(skills=["standard", "fragile"]),
            "ben": Unit(skills=["standard"]),
            "cy": Unit(),  # no skills written: does everything
        },
        choose="fewest_skills",
    )

    def pack_order(env, key, kind):
        with packers.request(skill=kind) as request:
            yield request
            packer = request.unit.name
            yield env.timeout(60)
        value = {"event_type": "order_packed", "kind": kind, "packer": packer}
        env.publish_event(key, value)

    # --8<-- [end:skills]

    def orders(env):
        # The random stream that the YAML and the Builder file draw the kind from
        stream = sampler.generator("arrivals.orders.attributes.kind")
        for number in range(1, 7):
            kind = KINDS[stream.integers(len(KINDS))]
            env.process(pack_order(env, f"orders-{number}", kind))
            yield env.timeout(10)

    return [env.process(orders(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=4)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 min")
