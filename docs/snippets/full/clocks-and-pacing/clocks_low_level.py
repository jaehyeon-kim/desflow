"""The date, the time zone and the speed of a run: a shop whose orders are packed for an
hour of simulated time. Run it with: python clocks_low_level.py
"""

import itertools
import os
from datetime import datetime, timedelta, timezone

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Sampler,
    SimParameter,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", mean=300)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=1)},
)


def pack_order(env, packers, key):
    with packers.request() as request:
        yield request
        yield env.timeout(240)
    env.publish_event(key, {"event_type": "order_packed"}, task="pack_order")


def orders(env, sampler, packers):
    gap = env.registry.get_config("Shop.arrival.orders")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.process(pack_order(env, packers, f"orders-{number}"))


def main():
    env = DynamicRealtimeEnvironment(
        # --8<-- [start:logical-start]
        # A week ago
        logical_start_time=datetime.now(timezone.utc) - timedelta(days=7),
        # --8<-- [end:logical-start]
        # --8<-- [start:timezone]
        # Timestamps in Sydney time, with its offset; UTC by default
        timezone="Australia/Sydney",
        # --8<-- [end:timezone]
        # --8<-- [start:factor]
        # Real seconds that a simulated second takes; 0 is as fast as the computer can
        factor=float(os.environ.get("SIM_FACTOR", 0)),
        # --8<-- [end:factor]
        # --8<-- [start:strict]
        # True by default for a paced run; False lets it go on when it falls behind
        strict=False,
        # --8<-- [end:strict]
    )
    env.registry.register_sim_parameter(PARAMS)
    # --8<-- [start:lag]
    # How far the run is behind the real clock, every 10 simulated seconds
    env.setup_egress([ConsoleEgress(format="json")], lag_monitor_interval=10)
    # --8<-- [end:lag]
    env.process(orders(env, Sampler(seed=42), DynamicResource(env, "Shop", "packers")))
    try:
        env.run(until=3600)
    finally:
        env.teardown()


if __name__ == "__main__":
    main()
