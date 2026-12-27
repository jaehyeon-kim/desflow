"""The Drive a Run page: a run inside an asyncio service, in a thread of its own."""

import asyncio
import queue
import threading

from desflow import SimulationContext


def shop() -> SimulationContext:
    """A shop at a hundred times real speed: its minute takes 0.6 seconds."""
    app = SimulationContext(sim_id="Shop", factor=0.01, random_seed=42, strict=False)
    app.add_resource("packers", current_cap=1, max_cap=5)
    app.add_service("packing", dist="constant", value=4)
    app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

    @app.task(service_id="packing", resource_id="packers")
    def pack_order(task_id):
        return {"event_type": "order_packed"}

    return app


# --8<-- [start:service]
class LiveShop:
    """Only the thread of `run` touches the model. The others leave it messages."""

    def __init__(self):
        self.changes = queue.Queue()  # (path, value), from any thread
        self.stopping = threading.Event()
        self.waiting = 0  # the length of the queue, for any thread to read

    def run(self):
        app = shop()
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
