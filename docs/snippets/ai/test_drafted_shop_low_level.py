"""The tests of the drafted shop, for its Low-level form.

Keep it beside drafted_shop_low_level.py. Times are in seconds. Run it with:
pytest test_drafted_shop_low_level.py
"""

# --8<-- [start:tests]
import pytest
from drafted_shop_low_level import PARAMS, order_generator

from desflow import DynamicRealtimeEnvironment, DynamicResource, Sampler


@pytest.fixture(scope="module")
def measured():
    """The statistics after 10 hours, long enough that a 10% change is seen."""
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(PARAMS)
    env.setup_stats("Shop", "typical")
    packers = DynamicResource(env, "Shop", "packers")
    env.process(order_generator(env, Sampler(seed=42), packers))
    env.run(until=36000)
    env.teardown()
    return env.stats.readings()


def test_orders_packed_in_10_hours(measured):
    # From the request: an order every 2 seconds is 18,000 orders in 10 hours. 540 is
    # four standard deviations between seeds, and an arrival rate 10% higher fails
    finished = measured["Shop.stats.tasks.pack_order.finished"]
    assert finished == pytest.approx(18000, abs=540)


def test_packer_busy_three_quarters(measured):
    # From the request: 1.5 seconds of packing for every 2 seconds is 75% of the
    # packer's time. 2 is four standard deviations between seeds
    busy = measured["Shop.stats.resources.packers.utilization_avg"]
    assert busy == pytest.approx(75, abs=2)


# --8<-- [end:tests]
