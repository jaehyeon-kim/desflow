"""Ten minutes of history, then half a minute of live orders, builder API.

Live records go to the console, the history to the folder lake, and every record to
the folder audit. Needs the parquet extra, which holds the file writers.
Run it with: python history_and_live.py
"""

from datetime import datetime, timedelta, timezone

from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

# --8<-- [start:is-hot]
# A record's timestamp is an ISO string with its zone offset, so read it as a time
hot_from = datetime.now(timezone.utc)


def is_hot(record) -> bool:
    return datetime.fromisoformat(record["timestamp"]) >= hot_from


# --8<-- [end:is-hot]

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    logical_start_time=hot_from - timedelta(minutes=10),
    # From here on, 1 simulated second takes 1 real second
    go_live_at=hot_from,
)
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    stream = ConsoleEgress(format="json")
    lake = JsonlStorageEgress(default_path="lake/orders.jsonl")
    audit = JsonlStorageEgress(default_path="audit/orders.jsonl")
    # --8<-- [start:when]
    app.add_egress(stream, when=is_hot)  # hot tail
    app.add_egress(lake, when=lambda r: not is_hot(r))  # cold history
    app.add_egress(audit)  # no predicate: everything
    # --8<-- [end:when]
    app.run(until=630)  # 10 minutes of history and 30 live seconds
