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
    Unit,
    UnitResource,
    run_incident,
    run_scenario,
)
from desflow.values import generator

DAY = 24 * 3600

# --8<-- [start:daily-builder]
CLERKS = "Desk.resources.clerks.current_cap"
desk = SimulationContext(
    sim_id="Desk",
    factor=0,
    random_seed=4,
    logical_start_time=datetime(2026, 3, 2),  # a Monday
    timezone="Australia/Sydney",
)
desk.add_resource("clerks", current_cap=0, max_cap=2)
desk.add_step(daily="09:00", days="mon-fri", path=CLERKS, value=2)
desk.add_step(daily="17:00", days="mon-fri", path=CLERKS, value=0)
desk.add_step(daily="09:00", days=["sat"], path=CLERKS, value=1)
desk.add_step(daily="12:00", days=["sat"], path=CLERKS, value=0)
# --8<-- [end:daily-builder]

desk.add_arrival("requests", dist="exponential", mean="30 min", spawn="answer")
desk.task(resource_id="clerks", name="answer", service_time="10 min")(
    lambda task_id: {"event_type": "answered"}
)
desk.run(until="14 days")

# --8<-- [start:daily-low-level]
env = DynamicRealtimeEnvironment(
    factor=0, logical_start_time=datetime(2026, 3, 2), timezone="Australia/Sydney"
)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Desk", resources={"clerks": CapacityConfig(current_cap=0, max_cap=2)}
    )
)
clerks = DynamicResource(env, "Desk", "clerks")
steps = [
    {"daily": "09:00", "days": "mon-fri", "path": CLERKS, "value": 2},
    {"daily": "17:00", "days": "mon-fri", "path": CLERKS, "value": 0},
]
env.process(run_scenario(env, steps, until=14 * DAY))
env.run(until=14 * DAY)
# --8<-- [end:daily-low-level]

# --8<-- [start:incident-builder]
shop = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
shop.add_resource("north", current_cap=2, max_cap=2)
shop.add_resource("south", current_cap=2, max_cap=2)
shop.add_service("pay", dist="exponential", mean="40 s")
shop.add_incident(
    "slow_payments",
    targets=["Shop.service.pay"],
    every={"dist": "exponential", "mean": "3 h"},
    lasts={"dist": "lognormal", "mean": "20 min", "std": "10 min"},
    factor=5,  # each payment takes five times as long
    record={"cause": "payment provider"},
)
shop.add_incident(
    "till_down",
    targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
    hits=1,  # one of the two, drawn each time
    every={"dist": "exponential", "mean": "4 h"},
    lasts={"dist": "uniform", "low": "15 min", "high": "45 min"},
    value=1,
)
# --8<-- [end:incident-builder]
shop.run(until=DAY)

# --8<-- [start:incident-low-level]
env = DynamicRealtimeEnvironment(factor=0)
slow = IncidentConfig(
    targets=["Shop.service.pay"],
    every=DistributionConfig(dist="exponential", rate=1 / 10800),
    lasts=DistributionConfig(dist="uniform", low=900, high=2700),
    factor=5,
)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        service={"pay": DistributionConfig(dist="exponential", rate=1 / 40)},
        incidents={"slow_payments": slow},
    )
)
# Its timer alone does not keep a run going
env.start_internal(run_incident(env, "Shop", "slow_payments", slow, Sampler(seed=2)))
env.run(until=DAY)
# --8<-- [end:incident-low-level]

# --8<-- [start:skills-builder]
app = SimulationContext(sim_id="Shop", factor=0, random_seed=30)
app.add_resource(
    "technicians",
    units={
        "ana": Unit(skills=["phone", "laptop"]),
        "ben": Unit(skills=["phone"]),
        "cy": Unit(),  # no skills written: does everything
    },
    choose="fewest_skills",
)


@app.task(resource_id="technicians", skill="attr.device", service_time=60)
def repair(task_id):
    return {"event_type": "repaired"}


# --8<-- [end:skills-builder]


app.add_arrival(
    "repairs",
    gap=10,
    first_at=0,
    max_events=6,
    spawn="repair",
    attributes={"device": generator({"gen": "one_of", "choices": ["phone", "laptop"]})},
)
app.run(until="10 min")

# --8<-- [start:skills-low-level]
env = DynamicRealtimeEnvironment(factor=0)
technicians = UnitResource(
    env,
    "Shop",
    "technicians",
    units={"ana": Unit(skills=["phone", "laptop"]), "ben": Unit(skills=["phone"])},
    choose="fewest_skills",
)


def fix(device):
    with technicians.request(skill=device) as request:
        yield request
        yield env.timeout(60)
        print(device, request.unit.name, env.now)


for device in ("phone", "laptop", "laptop", "phone"):
    env.process(fix(device))
env.run()
# --8<-- [end:skills-low-level]
