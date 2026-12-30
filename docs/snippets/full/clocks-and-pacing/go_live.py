"""A week of history as fast as the computer can, then live for 10 seconds.

Run it with: python go_live.py
"""

from datetime import datetime, timedelta, timezone

from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

# --8<-- [start:go-live]
go_live_at = datetime.now(timezone.utc)
app = SimulationContext(
    sim_id="Shop",
    random_seed=42,
    factor=0,  # until go_live_at
    logical_start_time=go_live_at - timedelta(days=7),
    go_live_at=go_live_at,  # from here, 1 simulated second per real second
)
# --8<-- [end:go-live]
app.add_arrival("orders", dist="exponential", mean="2 s", spawn="take_order")


@app.task()
def take_order(task_id):
    return {"event_type": "order_taken"}


def is_live(record):
    return datetime.fromisoformat(record["timestamp"]) >= go_live_at


def is_history(record):
    return not is_live(record)


if __name__ == "__main__":
    app.add_egress(
        JsonlStorageEgress(default_path="history/orders.jsonl"), when=is_history
    )
    app.add_egress(ConsoleEgress(format="json"), when=is_live)
    app.run(until=7 * 86_400 + 10)
