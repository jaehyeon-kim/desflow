"""An order waits for a restock or 30 seconds, whichever comes first.

wait_first.yaml in the builder. Run it with: python wait_first.py, and with a late
restock: RESTOCK_AT=50 python wait_first.py
"""

import os

from desflow import ConsoleEgress, SimulationContext, Wait

app = SimulationContext("Shop", factor=0).add_signal("restocked")
app.add_arrival("orders", gap=float("inf"), initial=1, spawn="order")  # one, at 0
# One restock, at 10 seconds unless RESTOCK_AT says otherwise
restock_at = float(os.environ.get("RESTOCK_AT", 10))
app.add_arrival("restocks", gap=1, first_at=restock_at, max_events=1, spawn="restock")


# --8<-- [start:first]
@app.task(wait=Wait(any={"stock": Wait(signal="restocked"), "limit": Wait(timeout=30)}))
def order(task_id, wait):
    # `wait` holds each branch's done, ok and value
    done = {name: branch["done"] for name, branch in wait.items()}
    return {"event_type": "resumed", "done": done}


@app.task(signal="restocked")
def restock(task_id):
    return {"boxes": 6}


# --8<-- [end:first]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=60)
