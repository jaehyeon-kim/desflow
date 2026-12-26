"""Daily steps and incidents of the Live Parameters page, and the skills of Units and
Queues, in the builder and the low-level API. tests/docs runs this file unpaced."""

from datetime import datetime

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    IncidentConfig,
    Sampler,
    SimParameter,
    SimulationContext,
    Step,
    Unit,
    UnitResource,
    run_incident,
    run_scenario,
)
from desflow.values import generator

DAY = 24 * 3600

# --8<-- [start:daily-builder]
PACKERS = "Shop.resources.packers.current_cap"
week = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=4,
    logical_start_time=datetime(2026, 3, 2),  # a Monday
    timezone="Australia/Sydney",
)
week.add_resource("packers", current_cap=0, max_cap=2)
week.add_step(daily="09:00", days="mon-fri", path=PACKERS, value=2)
week.add_step(daily="17:00", days="mon-fri", path=PACKERS, value=0)
week.add_step(daily="09:00", days=["sat"], path=PACKERS, value=1)
week.add_step(daily="12:00", days=["sat"], path=PACKERS, value=0)
# --8<-- [end:daily-builder]

week.add_arrival("orders", dist="exponential", mean="30 min", spawn="pack_order")
week.task(resource_id="packers", name="pack_order", service_time="10 min")(
    lambda task_id: {"event_type": "order_packed"}
)
week.run(until="14 days")

# --8<-- [start:daily-low-level]
env = DynamicRealtimeEnvironment(
    factor=0, logical_start_time=datetime(2026, 3, 2), timezone="Australia/Sydney"
)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop", resources={"packers": CapacityConfig(current_cap=0, max_cap=2)}
    )
)
packers = DynamicResource(env, "Shop", "packers")
steps = [
    Step(daily="09:00", days="mon-fri", path=PACKERS, value=2),
    Step(daily="17:00", days="mon-fri", path=PACKERS, value=0),
]
env.process(run_scenario(env, steps, until=14 * DAY))
env.run(until=14 * DAY)
# --8<-- [end:daily-low-level]

# --8<-- [start:incident-builder]
shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
shop.add_resource("north", current_cap=2, max_cap=2)
shop.add_resource("south", current_cap=2, max_cap=2)
shop.add_service("packing", dist="exponential", mean="40 s")
shop.add_incident(
    "slow_packing",
    targets=["Shop.service.packing"],
    every=DistributionConfig(dist="exponential", mean="3 h"),
    lasts=DistributionConfig(dist="lognormal", mean="20 min", std="10 min"),
    factor=5,  # each order takes five times as long
    record={"cause": "label printer"},
)
shop.add_incident(
    "bench_down",
    targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
    hits=1,  # one of the two, drawn each time
    every=DistributionConfig(dist="exponential", mean="4 h"),
    lasts=DistributionConfig(dist="uniform", low="15 min", high="45 min"),
    value=1,
)
# --8<-- [end:incident-builder]
shop.run(until=DAY)

# --8<-- [start:incident-low-level]
env = DynamicRealtimeEnvironment(factor=0)
slow = IncidentConfig(
    targets=["Shop.service.packing"],
    every=DistributionConfig(dist="exponential", rate=1 / 10800),
    lasts=DistributionConfig(dist="lognormal", mean=1200, std=600),
    factor=5,  # each order takes five times as long
)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        service={"packing": DistributionConfig(dist="exponential", rate=1 / 40)},
        incidents={"slow_packing": slow},
    )
)
# Its timer alone does not keep a run going
env.start_internal(run_incident(env, "Shop", "slow_packing", slow, Sampler(seed=2)))
env.run(until=DAY)
# --8<-- [end:incident-low-level]

# --8<-- [start:skills-builder]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=4)
app.add_resource(
    "packers",
    units={
        "ana": Unit(skills=["standard", "fragile"]),
        "ben": Unit(skills=["standard"]),
        "cy": Unit(),  # no skills written: does everything
    },
    choose="fewest_skills",
)


@app.task(resource_id="packers", skill="attr.kind", service_time=60)
def pack_order(task_id):
    return {"event_type": "order_packed"}


# --8<-- [end:skills-builder]


app.add_arrival(
    "orders",
    gap=10,
    first_at=0,
    max_events=6,
    spawn="pack_order",
    attributes={
        "kind": generator({"gen": "one_of", "choices": ["standard", "fragile"]})
    },
)
app.run(until="10 min")

# --8<-- [start:skills-low-level]
env = DynamicRealtimeEnvironment(factor=0)
packers = UnitResource(
    env,
    "Shop",
    "packers",
    units={
        "ana": Unit(skills=["standard", "fragile"]),
        "ben": Unit(skills=["standard"]),
    },
    choose="fewest_skills",
)


def pack(kind):
    with packers.request(skill=kind) as request:
        yield request
        yield env.timeout(60)
        print(kind, request.unit.name, env.now)


for kind in ("standard", "fragile", "fragile", "standard"):
    env.process(pack(kind))
env.run()
# --8<-- [end:skills-low-level]
