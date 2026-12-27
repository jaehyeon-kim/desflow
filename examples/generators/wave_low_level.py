"""Wave: a value that rises and falls with the simulation clock, low-level API.

The low-level version of `wave.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
which publishes each record with `publish_event`. `wave` draws nothing: its value is a
sine of the simulation time.

Needs: nothing.
Run it with: python examples/generators/wave_low_level.py
"""

import itertools
import logging
import math
from datetime import datetime, timezone

from desflow import ConsoleEgress, DynamicRealtimeEnvironment

UNTIL = 200
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}


def build(env: DynamicRealtimeEnvironment) -> None:
    """Starts the order process on `env`."""
    # --8<-- [start:model]
    period = 4 * 60

    def make(number):
        """Gives the payload of order `number`."""
        turn = math.sin(2 * math.pi * env.now / period)
        return {"demand": round(100 + 20 * turn, 1)}

    def orders():
        for number in itertools.count(1):
            yield env.timeout(60)
            env.publish_event(
                f"orders-{number}", make(number), task="order", instance=number - 1
            )

    env.process(orders())
    # --8<-- [end:model]


def run() -> None:
    """Runs the model unpaced into the console."""
    env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
    env.setup_egress([ConsoleEgress()])
    build(env)
    try:
        env.run(until=UNTIL)
    finally:
        env.teardown()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    run()
