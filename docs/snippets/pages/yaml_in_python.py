"""A blueprint driven from Python: its paths, its single events and a live run in parts.

The script writes a small `shop.yaml` into the current folder first.
"""

import asyncio
import queue
import threading
from pathlib import Path

from desflow import SimulationContext

SHOP = """\
simulation: {sim_id: Shop, factor: 0.01, strict: false, random_seed: 42}
resources:
  packers: {current_cap: 1, max_cap: 5}
arrivals:
  orders: {dist: exponential, rate: 0.5, spawn: pack_order}
tasks:
  pack_order: {resource: packers, service_time: 4, payload: {event_type: packed}}
"""
Path("shop.yaml").write_text(SHOP, encoding="utf-8")

# --8<-- [start:paths]
app = SimulationContext.from_yaml("shop.yaml")
print(app.registry_paths())  # every path, with its starting value
# --8<-- [end:paths]
assert "Shop.arrival.orders.rate" in app.registry_paths()

# --8<-- [start:step]
app = SimulationContext.from_yaml("shop.yaml")
app.start()  # builds everything run() builds; the clock is still at 0
while app.peek() < 30:  # the time of the next event
    app.step()  # processes the next model event
print(f"stopped before {app.peek():.1f} at {app.env.now:.1f}")
app.close()  # the teardown run() does at its end
# --8<-- [end:step]

# --8<-- [start:resume]
app = SimulationContext.from_yaml("shop.yaml")
app.start(until=60)
app.advance(30)
# ... a pause, such as a stop in a debugger: the wall clock is now ahead of the run
app.env.resume_pacing()  # from here, factor real seconds per simulation second
app.finish()
# --8<-- [end:resume]


# --8<-- [start:service]
class LiveShop:
    """Only the thread of `run` touches the model. The others leave it messages."""

    def __init__(self):
        self.changes = queue.Queue()  # (path, value), from any thread
        self.stopping = threading.Event()
        self.waiting = 0  # the length of the queue, for any thread to read

    def run(self):
        app = SimulationContext.from_yaml("shop.yaml")
        app.start(until="1 min")
        try:
            for end in range(5, 61, 5):
                if self.stopping.is_set():
                    break
                while not self.changes.empty():
                    app.env.registry.update(*self.changes.get())
                app.advance(end)
                app.flush()  # raises when a sink has failed
                self.waiting = len(app.get_resource("packers").queue)
        finally:
            app.close()


async def main():
    live = LiveShop()
    run = asyncio.create_task(asyncio.to_thread(live.run))
    await asyncio.sleep(0.3)  # your service does its work here
    print(f"{live.waiting} orders wait")
    live.changes.put(("Shop.resources.packers.current_cap", 5))
    await run  # raises what the run raised
    print(f"{live.waiting} orders wait with 5 packers")


# --8<-- [end:service]

if __name__ == "__main__":
    asyncio.run(main())
