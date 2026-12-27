"""Listen Without Waiting, and Make a Signal Fail: at 10 seconds the shop closes and boxes
are missing. At 20 seconds it opens again, and the parked orders of VIP customers go on.

Run it with: python stock_count_low_level.py
"""

import itertools

from desflow import ConsoleEgress, SimulationContext


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    closing = env.event()
    reminder = env.event()

    # --8<-- [start:listen]
    logged = env.event()

    def log_it(event):
        logged.succeed("closing seen")

    closing.callbacks.append(log_it)  # called once, when closing fires
    # --8<-- [end:listen]

    # --8<-- [start:fail]
    stock_count = env.event()

    def close(env):
        yield env.timeout(10)
        env.publish_event("closers-1", {"event_type": "closed"})
        closing.succeed()
        # Whoever waits for stock_count receives this error
        stock_count.fail(RuntimeError("5 boxes missing"))
        stock_count.defused = True  # it does not stop the run when nobody waits
        yield env.timeout(3)
        reminder.succeed("last parcels")

    env.process(close(env))
    # One event for each lane, as a family of three signals
    lanes = {number: env.event() for number in range(3)}
    # --8<-- [end:fail]
    assert len(lanes) == 3

    def watch(env):
        yield closing
        env.publish_event("watchers-1", {"event_type": "watched"})

    parked = []  # for each order, whether it is of a vip customer, and its event

    def park(env, key, vip):
        wake = env.event()
        parked.append((vip, wake))
        yield wake
        env.publish_event(key, {"event_type": "woken"})

    def web_orders(env):
        """An order every 4 seconds, until the shop opens again at 20 seconds."""
        # The random stream that the YAML and the Builder file draw from
        stream = sampler.generator("arrivals.web_orders.attributes.vip")
        for number in itertools.count(1):
            yield env.timeout(4)
            if env.now >= 20:
                return
            env.process(park(env, f"web_orders-{number}", vip=stream.random() < 0.8))

    rush_is_on = env.event()

    def rush(env):
        """A tick every 5 seconds, which counts only while the source is on."""
        numbers = itertools.count(1)
        while True:
            yield env.timeout(5)
            if rush_is_on.triggered:
                key = f"rush-{next(numbers)}"
                env.publish_event(key, {"event_type": "ticked"})

    def reopen(env):
        """Turns the rush source on, and wakes the parked orders of vip customers."""
        yield env.timeout(20)
        env.publish_event("reopeners-1", {"event_type": "reopened"})
        rush_is_on.succeed()
        for vip, wake in parked:
            if vip:
                wake.succeed()

    env.process(watch(env))
    env.process(web_orders(env))
    env.process(reopen(env))
    env.process(rush(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="30 s")
