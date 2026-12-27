"""A run inside an asyncio service, in a thread of its own.

Needs shop.yaml beside it. Run it with: python service_yaml.py
"""

import asyncio
import queue
import threading

from desflow import SimulationContext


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
