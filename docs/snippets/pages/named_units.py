"""The Named Units section of Units and Queues: clerks with a speed of their own, in the
builder and the low-level API. tests/docs runs this file unpaced."""

from desflow import (
    DynamicRealtimeEnvironment,
    SimulationContext,
    Unit,
    UnitResource,
)

# --8<-- [start:builder]
app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=7)
app.add_resource(
    "clerks",
    units={
        "ana": Unit(speed=1.25),  # does 60 seconds of work in 48
        "ben": Unit(speed=0.8),
        "cy": Unit(on_duty=False),  # speed 1, and takes no work yet
    },
    choose="longest_idle",  # the default; in_order takes the first free one as written
)
app.add_scenario(
    [
        # Cy starts work after a minute, and Ana goes home once she has ended her order
        {
            "at": "1 min",
            "path": "Shop.resources.clerks.units.cy.on_duty",
            "value": True,
        },
        {
            "at": "1 min",
            "path": "Shop.resources.clerks.units.ana.on_duty",
            "value": False,
        },
    ]
)
# --8<-- [end:builder]

app.add_arrival("orders", gap=20, first_at=0, max_events=6, spawn="approve")
app.task(resource_id="clerks", name="approve", service_time=60)(
    lambda task_id: {"event_type": "approved"}
)
app.run(until="10 min")

# --8<-- [start:low-level]
env = DynamicRealtimeEnvironment(factor=0.0)
clerks = UnitResource(
    env, "Shop", "clerks", units={"ana": Unit(speed=1.25), "ben": Unit(speed=0.8)}
)
served = []


def approve(order_id):
    with clerks.request() as request:
        yield request
        clerk = request.unit  # a ResourceUnit, with its name and its present speed
        yield env.timeout(60 / clerk.speed)  # the process divides the time itself
        served.append((order_id, clerk.name, env.now))


for number in range(1, 4):
    env.process(approve(f"orders-{number}"))
env.run()
print(served)
# --8<-- [end:low-level]
