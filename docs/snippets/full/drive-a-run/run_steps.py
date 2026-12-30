"""Publishes a reading after every event. The builder form of run_steps.yaml.

Run it with: python run_steps.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("orders", dist="constant", value=20, spawn="pack_order")


@app.task()
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    # --8<-- [start:steps]
    # system.simulation.step after each model event, and env.sync() as the run starts
    app.run(until="1 min", steps=True, sync=True)
    # --8<-- [end:steps]
