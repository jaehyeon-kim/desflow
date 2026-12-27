"""The process of arrivals_services.yaml."""


# --8<-- [start:stream]
def visitors(context):
    """Draws from a random stream of its own, named visitors."""
    stream = context.sampler.generator("visitors")
    while True:
        yield context.env.timeout(stream.exponential(10))
        context.env.publish_event("door", {"event_type": "visitor_came"})


# --8<-- [end:stream]
