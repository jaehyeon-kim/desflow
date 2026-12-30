"""The batch guide, builder API: seven orders arrive 1 second apart,
and a van delivers them in batches of 3, or sooner when 2.5 seconds pass.

`batch_records(blueprint)` returns the (time, key, status) of each `started` and `delivered`
record; with a path, it runs that blueprint, and without one, it builds the model, with
a batch that closes by an expression when `close_when` is true, or whose members start
with the service when `started` is.
"""

import asyncio
import queue
import sys

from desflow import Batch, SimulationContext


class Capture:
    """An egress that keeps every event it receives."""

    def __init__(self):
        self.events = []

    async def run(self, egress_queue):
        try:
            while True:
                try:
                    batch = egress_queue.get_nowait()
                    self.events += [r for r in batch if r["stream_type"] == "event"]
                except queue.Empty:
                    await asyncio.sleep(0.005)
        except asyncio.CancelledError:
            pass


def _app() -> SimulationContext:
    app = SimulationContext("Shop", factor=0)
    app.add_resource("van", current_cap=1)
    app.add_arrival("orders", "constant", value=1, max_events=7, spawn="deliver")
    return app


def build() -> SimulationContext:
    app = _app()

    # --8<-- [start:batch]
    # The batch closes with 3 members, or 2.5 seconds after its first member
    @app.task(
        batch=Batch(size=3, timeout=2.5),
        resource_id="van",  # one round of the van serves the whole batch
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}

    # --8<-- [end:batch]
    return app


def build_close_when() -> SimulationContext:
    app = _app()

    # --8<-- [start:close]
    # Close with 2 members once the first has waited 2 seconds, or at 5 members
    @app.task(
        batch=Batch(size=5, close_when="batch.size >= 2 and batch.age >= 2"),
        resource_id="van",
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}

    # --8<-- [end:close]
    return app


def build_started() -> SimulationContext:
    app = _app()

    # --8<-- [start:started]
    # Publish started when the van takes the batch, not when the batch closes
    @app.task(
        batch=Batch(size=3, timeout=2.5, started="service"),
        resource_id="van",
        service_time=4,
    )
    def deliver(task_id):
        return {"event_type": "delivered"}

    # --8<-- [end:started]
    return app


def batch_records(
    blueprint: str = "", close_when: bool = False, started: bool = False
) -> list:
    if blueprint:
        app = SimulationContext.from_yaml(blueprint)
    else:
        app = (
            build_started()
            if started
            else build_close_when()
            if close_when
            else build()
        )
    capture = Capture()
    app.add_egress(capture)
    app.run(until=30)
    return sorted(
        (e["sim_ts"], e["key"], e["value"].get("status", "delivered"))
        for e in capture.events
        if e["value"].get("status", "delivered") in ("started", "delivered")
    )


if __name__ == "__main__":
    for row in batch_records(close_when="close_when" in sys.argv[1:]):
        print("check:", row)
