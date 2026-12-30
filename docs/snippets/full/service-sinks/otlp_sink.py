"""A shop that sends traces and metrics to an OpenTelemetry receiver, builder API.

Needs the otel extra, and a receiver at http://127.0.0.1:4318, such as the one that
odctl up telemetry starts. Runs for a minute in real time.

Run it with: python otlp_sink.py
See its records first: desflow run otlp_sink.py --sample 5
"""

from desflow import OtlpEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("basic", interval=10)

# --8<-- [start:otlp-egress]
# Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
app.add_egress(OtlpEgress("http://127.0.0.1:4318", run_id="shop-1"))
# --8<-- [end:otlp-egress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
    print("Lost records:", app.env.lost_records)
