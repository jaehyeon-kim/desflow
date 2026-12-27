"""When Nobody Handles It: orders packed after 12 seconds fail, and no on_fail handles
them. The first run stops at the first failure. The second goes on until the closing
signal, which fails too.

Run it with: python unhandled.py
"""

from desflow import SignalFailed, SimulationContext, Stop, TaskFailed


def shop() -> SimulationContext:
    """Orders every 5 seconds, and a closing at 30 seconds that always fails."""
    app = (
        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        .add_resource("packers", current_cap=1, max_cap=1)
        .add_service("packing", dist="constant", value=2)
        .add_arrival("orders", dist="constant", value=5, spawn="pack")
        .add_arrival("closer", dist="constant", value=30, spawn="close")
        .add_signal("closing", once=True)
    )

    @app.task(
        service_id="packing",
        resource_id="packers",
        fail="t > 12",
        fail_reason="after the cut-off",
    )
    def pack(task_id):
        return {"event_type": "packed"}

    @app.task(signal="closing", fail="True", fail_reason="5 boxes are missing")
    def close(task_id):
        return {"event_type": "closed"}

    return app


# --8<-- [start:task-failed]
# Under stop, the first failure that no on_fail handles reaches the caller of run()
try:
    shop().run(until=60, on_unhandled_failure="stop")
except TaskFailed as failure:
    print(f"{failure.task} failed: {failure.reason}")
# --8<-- [end:task-failed]

# --8<-- [start:signal-failed]
# A run that stops on a signal raises the reason the signal failed with. The packing
# failures are left to continue, so only the signal ends the run
try:
    shop().run(until=60, on_unhandled_failure="continue", stop=Stop(signal="closing"))
except SignalFailed as failure:
    print(f"{failure.signal} failed: {failure.reason}")
# --8<-- [end:signal-failed]
