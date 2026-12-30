"""A shop that is changed by messages on a Redis channel, builder API.

Needs the redis extra and a server: odctl up valkey. Runs for a minute in real time.

Run it with: python redis_ingress.py
"""

from desflow import ConsoleEgress, RedisIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=5)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:redis-ingress]
# Reads {"path": ..., "value": ...} messages from a Pub/Sub channel
app.add_ingress(
    RedisIngress(
        "redis://user:password@127.0.0.1:6379/0", channel_name="simulation_params"
    )
)
# --8<-- [end:redis-ingress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
