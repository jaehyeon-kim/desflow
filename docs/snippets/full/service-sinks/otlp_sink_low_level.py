"""A shop that sends traces and metrics to an OpenTelemetry receiver, low-level API.

Needs the otel extra, and a receiver at http://127.0.0.1:4318, such as the one that
odctl up telemetry starts. Runs for a minute in real time.

Run it with: python otlp_sink_low_level.py
See its records first: desflow run otlp_sink_low_level.py --sample 5
"""

import itertools

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    OtlpEgress,
    Sampler,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # An order every 2 seconds on average
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
    service={
        "packing": DistributionConfig(dist="constant", value=1.5),
    },
    resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
)


def pack_order(env, sampler, packers, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    key = f"orders-{task_id + 1}"
    path = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack_order", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack_order", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed", "order_id": task_id + 1})
        env.stats.task_finished("pack_order", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, sampler, packers, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


# The desflow commands run this context, which has no sink of its own
app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=1)
    # --8<-- [start:otlp-egress]
    # Metrics of the statistics, to an OpenTelemetry receiver
    env.setup_egress([OtlpEgress("http://127.0.0.1:4318", run_id="shop-1")])
    # --8<-- [end:otlp-egress]
    env.setup_stats("Shop", "basic", interval=10)
    model(env, Sampler(seed=42))
    try:
        env.run(until=60)
    finally:
        env.teardown()
    print("Lost records:", env.lost_records)
