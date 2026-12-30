"""A registry change at the last event of a run reaches its resource before the end."""

import pytest
from simpy.core import EmptySchedule

from desflow import SimulationContext

TILLS = "Shop.resources.tills.current_cap"


def shop():
    """One order that waits for a pool which opens at 100 seconds."""
    app = SimulationContext("Shop", factor=0, random_seed=1)
    app.add_resource("tills", current_cap=0, max_cap=3)
    app.add_service("pay", dist="constant", value=60)
    app.add_arrival("orders", dist="constant", value=10, max_events=1, spawn="checkout")
    app.task(service_id="pay", resource_id="tills", name="checkout")(lambda n: {})
    app.add_step(at=100, path=TILLS, value=1)
    return app


def test_a_run_without_an_end_goes_on_when_its_last_event_opens_a_pool():
    app = shop()
    app.run()
    assert app.env.now == 160


def test_a_run_that_is_stepped_by_hand_goes_on_too():
    app = shop()
    app.start()
    with pytest.raises(EmptySchedule):
        while True:
            app.step()
    assert app.env.now == 160
    app.close()


def test_a_change_that_helps_nobody_ends_the_run_at_its_time():
    app = shop()
    app.add_step(at=300, path="Shop.resources.tills.max_cap", value=5)
    app.run()
    assert app.env.now == 300
