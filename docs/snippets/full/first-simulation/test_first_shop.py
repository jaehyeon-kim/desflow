"""A test of the first shop. Run it with: pytest test_first_shop.py"""

# --8<-- [start:test]
from first_shop_low_level import SINKS, run

from desflow import InMemoryEgress


def test_seven_orders_in_20_seconds():
    memory = InMemoryEgress()
    SINKS[:] = [memory]
    run(factor=0)
    types = [row["event_type"] for row in memory.table("events").to_pylist()]
    assert types.count("order_packed") == 7


# --8<-- [end:test]
