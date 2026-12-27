"""The visits and levels that a program which hosts a run is given."""

import asyncio
import queue

from desflow import SimulationContext
from desflow.builder.context import parts_of
from desflow.core.observer import RunObserver


class Sink:
    """A sink that takes visits too."""

    takes_visits = True

    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records += egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.005)


def observed(most, warmup=None, sink=None):
    """A shop where an order comes every 2 s and one packer needs 3 s, run for 10 s."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1, warmup=warmup)
    app.add_resource("packers", current_cap=1)
    app.add_service("packing", dist="constant", value=3)
    app.add_arrival("orders", dist="constant", value=2, spawn="pack")
    if sink is not None:
        app.add_egress(sink)

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "packed"}

    visits, levels = [], []

    def on_visit(visit):
        visits.append(visit)
        return len(visits) < most

    parts_of(app).defaults.observer = RunObserver(
        on_record=lambda record: None,
        before_step=lambda: None,
        while_waiting=lambda: False,
        on_close=lambda: None,
        on_visit=on_visit,
        on_level=lambda *given: levels.append(given),
    )
    app.run(until=10)
    return visits, levels


def tasks(visits):
    return [
        (one["key"], one["start"], one["end"], one["status"], one["phases"])
        for one in visits
        if one["task"] == "pack"
    ]


def test_each_task_and_entity_is_given_with_its_times():
    visits, levels = observed(100)
    assert tasks(visits)[:2] == [
        ("orders-1", 2, 5, "finished", [("service", 2, 5)]),
        ("orders-2", 4, 8, "finished", [("wait", 4, 5), ("service", 5, 8)]),
    ]
    assert tasks(visits)[2] == (
        "orders-3",
        6,
        10,
        "unfinished",
        [("wait", 6, 8), ("service", 8, 10)],
    )
    left = [(v["key"], v["end"], v["status"]) for v in visits if v["task"] is None]
    assert left[:2] == [("orders-1", 5, "finished"), ("orders-2", 8, "finished")]
    # The level at the start, and one for each change
    assert levels[0][:3] == ("resources", "packers", 0)
    assert levels[0][3]["in_use"] == 0
    assert max(readings["queue_length"] for *_, readings in levels) == 1


def test_what_goes_on_is_given_when_the_observer_has_enough():
    visits, levels = observed(1)
    assert [(v["key"], v["task"], v["end"], v["status"]) for v in visits] == [
        ("orders-1", None, 5, "finished"),
        ("orders-1", "pack", 5, "finished"),
        ("orders-2", "pack", 5, "unfinished"),
        ("orders-2", None, 5, "unfinished"),
    ]
    assert max(at for _, _, at, _ in levels) == 5


def test_a_visit_that_ended_in_the_warm_up_is_left_out():
    visits, _ = observed(100, warmup=6)
    assert tasks(visits)[0][:3] == ("orders-2", 4, 8)


def test_a_sink_that_takes_visits_receives_the_same():
    sink = Sink()
    visits, _ = observed(100, sink=sink)
    sent = [one for one in sink.records if one["stream_type"] == "visit"]
    assert [(one["key"], one["task"], one["value"]["status"]) for one in sent] == [
        (one["key"], one["task"], one["status"]) for one in visits
    ]


def test_an_observer_that_has_enough_at_the_end_gets_no_visit_twice():
    # At 10 s two entities and their tasks go on; the first of these ends it
    whole, _ = observed(100)
    unfinished = [one["visit"] for one in whole if one["status"] == "unfinished"]
    assert len(unfinished) >= 2
    for most in range(1, len(whole) + 1):
        visits, _ = observed(most)
        seen = [(one["visit"], one["task"]) for one in visits]
        assert len(seen) == len(set(seen)), most
