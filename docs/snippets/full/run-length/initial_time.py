"""A clock that starts at 8 hours. The builder form of initial_time.yaml.

Run it with: python initial_time.py
"""

from desflow import ConsoleEgress, SimulationContext

# --8<-- [start:initial-time]
# The clock starts at 8 h, so the first order at 8 h 10 min is at sim_ts 29400
app = SimulationContext(sim_id="Shop", factor=0, initial_time="8 h")
# --8<-- [end:initial-time]
app.add_arrival("orders", gap="10 min", spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="16 h")  # until is the time on the clock, not a length
