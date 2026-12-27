"""The scenarios of the Scenarios and Random Incidents page, builder and low-level.

Prints the arrival times of the phone orders in both forms: none comes between 60 and
120 seconds, while the line is closed.
"""

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    Drop,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Faults,
    Repeat,
    Sampler,
    SimParameter,
    SimulationContext,
    SinkFaults,
    Step,
    run_scenario,
)

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    .add_resource("packers", current_cap=1, max_cap=3)
    .add_arrival("orders", dist="exponential", rate=0.2)
)

# --8<-- [start:builder]
app.add_step(at=30, path="Shop.resources.packers.current_cap", value=2)
app.add_step(at="1 min", path="Shop.arrival.orders.rate", value=0.4)
app.add_step(at="2 min", path="Shop.resources.packers.current_cap", value=1)
# --8<-- [end:builder]

built: list = []
app.on_change.append(lambda change: built.append((change.path, change.new)))
app.run(until=180)

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        arrival={"orders": DistributionConfig(dist="exponential", rate=0.2)},
        resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
    )
)
packers = DynamicResource(env, "Shop", "packers")

# --8<-- [start:low-level]
STEPS = [
    Step(at=30, path="Shop.resources.packers.current_cap", value=2),
    Step(at="1 min", path="Shop.arrival.orders.rate", value=0.4),
    Step(at="2 min", path="Shop.resources.packers.current_cap", value=1),
]
env.process(run_scenario(env, STEPS, until=180))
# --8<-- [end:low-level]

by_hand: list = []
env.registry.on_change.append(lambda change: by_hand.append((change.path, change.new)))
env.run(until=180)
env.teardown()
assert by_hand == built and len(built) == 3

shop = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=3)
    .add_arrival("web_orders", dist="exponential", mean=20, spawn="place_order")
    .add_arrival("phone_orders", dist="exponential", mean=20, spawn="place_order")
)
placed: list = []


@shop.task()
def place_order(task_id, entity):
    placed.append((entity.key, shop.env.now))
    return {"event_type": "order_placed"}


# --8<-- [start:switch-builder]
shop.add_step("1 min", deactivate="phone_orders")
shop.add_step("2 min", activate="phone_orders")
# --8<-- [end:switch-builder]
shop.run(until=180)
phoned = [now for key, now in placed if key.startswith("phone_orders")]
print("builder phone orders:", phoned)
assert phoned and not any(60 <= now < 120 for now in phoned)

env = DynamicRealtimeEnvironment(factor=0)
env.registry.register_sim_parameter(
    SimParameter(
        sim_id="Shop",
        arrival={"phone_orders": DistributionConfig(dist="exponential", mean=20)},
    )
)
sampler, calls = Sampler(seed=3), []

# --8<-- [start:switch-low-level]
closed: set[str] = set()  # the names of the arrivals that are off


def switch(names, on):
    """What an `activate` or `deactivate` step calls."""
    if on:
        closed.difference_update(names)
    else:
        closed.update(names)


def phone_orders(env):
    gap = env.registry.get_config("Shop.arrival.phone_orders")
    while True:
        yield env.timeout(sampler.sample(gap))
        if "phone_orders" not in closed:
            calls.append(env.now)  # place the order here


STEPS = [
    Step(at="1 min", deactivate="phone_orders"),
    Step(at="2 min", activate="phone_orders"),
]
env.process(run_scenario(env, STEPS, until=180, switch=switch))
env.process(phone_orders(env))
# --8<-- [end:switch-low-level]
env.run(until=180)
env.teardown()
print("low-level phone orders:", calls)
assert calls and not any(60 <= now < 120 for now in calls)

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
# --8<-- [start:streams-builder]
app.add_egress(
    ConsoleEgress(),
    name="monitor",
    faults=Faults(
        streams=["event", "telemetry"],
        drop=Drop(rate=0.05),
        # Three in all: the record and two copies
        repeat=Repeat(rate=0.05, times=2),
        report_interval="10 min",
    ),
)
# --8<-- [end:streams-builder]
app.run(until=1200)

env = DynamicRealtimeEnvironment(factor=0)
sampler = Sampler(seed=42)
# --8<-- [start:streams-low-level]
faults = Faults(
    streams=["event", "telemetry"],
    drop=Drop(rate=0.05),
    # Three in all: the record and two copies
    repeat=Repeat(rate=0.05, times=2),
    report_interval="10 min",
)
rng = sampler.generator("faults.monitor")
env.setup_egress(
    [ConsoleEgress()], faults=[SinkFaults("monitor", faults, sim_id="Shop", rng=rng)]
)
# --8<-- [end:streams-low-level]
env.run(until=1200)
env.teardown()
