"""A shop that adds its records to a Redis Stream, builder API.

Needs the redis extra and a server: odctl up valkey.

Run it with: python redis_sink.py
See its records first: desflow run redis_sink.py --sample 5
"""

from desflow import RedisEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("basic", interval=10)

# --8<-- [start:redis-egress]
# XADD to the events stream, unless a record's value names another in __stream__
app.add_egress(
    RedisEgress("redis://user:password@127.0.0.1:6379/0", stream_name="events")
)
# --8<-- [end:redis-egress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
    print("Lost records:", app.env.lost_records)
