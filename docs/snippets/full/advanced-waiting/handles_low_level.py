"""Name an Event and Cancel It: a task opens three child flows and two requests for a
van, and names one of them to hear, stop, cancel or give back.

Run it with: python handles_low_level.py
"""

import simpy

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop", resources={"vans": CapacityConfig(current_cap=1, max_cap=1)}
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    vans = DynamicResource(env, "Shop", "vans")
    second_done = env.event()

    def label_box(key, box):
        try:
            yield env.timeout(3)
            env.publish_event(key, {"event_type": "box_labelled", "box": box})
        except simpy.Interrupt as stop:
            stopped = {"status": "interrupted", "cause": stop.cause}
            env.publish_event(key, stopped)
            env.publish_event(key, {"event_type": "box_stopped", "box": box})

    def stage(key):
        # Open three child flows and two requests for a van, without waiting for them
        boxes = [env.process(label_box(key, box)) for box in range(3)]
        seats = [vans.request() for _ in range(2)]
        # Hear the end of the second child flow
        boxes[1].callbacks.append(lambda event: second_done.succeed())
        yield env.timeout(1)
        env.publish_event(key, {"event_type": "staged"})
        # Stop the third child flow, give up the second request, and give back the first
        boxes[2].interrupt("stop")
        seats[1].cancel()
        vans.release(seats[0])

    def hear_second(key):
        yield second_done
        env.publish_event(key, {"event_type": "second_box_heard"})

    env.process(stage("orders-1"))
    env.process(hear_second("listeners-1"))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="10 s")
