"""A shop with one arrival or service for each kind of distribution, builder API.

The task uses the service packing; the others show how to write a family.
Run it with: python arrivals_services.py
"""

from desflow import ConsoleEgress, SimulationContext

# --8<-- [start:builder-seed]
# The same draws on every run; leave it out to draw a seed and log it
app = SimulationContext(sim_id="Shop", factor=0.0, random_seed=42)
# --8<-- [end:builder-seed]
app.add_resource("packers", current_cap=2, max_cap=5)

# --8<-- [start:builder-exponential]
# An order every 2 s on average, each starting the task pack
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
# --8<-- [end:builder-exponential]

# --8<-- [start:builder-exponential-mean]
# A phone order every 6 min (360 s) on average, given as the mean gap
app.add_arrival("phone_orders", dist="exponential", mean=360, spawn="pack")
# --8<-- [end:builder-exponential-mean]

# --8<-- [start:builder-weighted-arrival]
# A gap of 1 s three times in four, and 5 s otherwise
app.add_arrival(
    "batches", dist="empirical", values=[1, 5], weights=[3, 1], spawn="pack"
)
# --8<-- [end:builder-weighted-arrival]

app.add_service("packing", dist="normal", mean=3.0, std=0.5)  # 3 s, give or take 0.5 s

# --8<-- [start:durations]
# A text with a unit, or a number of seconds
app.add_service("gift_wrapping", dist="lognormal", mean="5 min", std="3 min")
# --8<-- [end:durations]

# --8<-- [start:builder-families]
# A hard minimum, a time to failure, a histogram of data, and weighted values
app.add_service("labelling", dist="truncated_normal", mean=1.0, std=1.0, low=0.2)
app.add_service("station_failure", dist="weibull", shape=1.5, scale=600)
app.add_service(
    "measured_packing", dist="empirical", edges=[1, 2, 3, 4], counts=[5, 3, 2]
)
app.add_service("scanning", dist="empirical", values=[0.5, 2], weights=[4, 1])
# --8<-- [end:builder-families]


@app.task(service_id="packing", resource_id="packers")
def pack(task_id: int):
    return {"event_type": "order_packed"}


# --8<-- [start:stream]
def visitors(context):
    """Draws from a random stream of its own, named visitors."""
    stream = context.sampler.generator("visitors")
    while True:
        yield context.env.timeout(stream.exponential(10))
        context.env.publish_event("door", {"event_type": "visitor_came"})


app.add_process(visitors)
# --8<-- [end:stream]

if __name__ == "__main__":
    # --8<-- [start:refused]
    try:
        app.add_service("checking", dist="normal", mean=3.0, std=-1.0)
    except ValueError as error:
        print(error)
    # --8<-- [end:refused]
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")
