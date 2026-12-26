"""Many entities: ten stations, each with its own key, low-level API.

The low-level version of `many_entities.yaml`: plain SimPy on a
`DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
station is one process with its own key. Each draw is made with `Sampler`, from the
random sequence the blueprint's generator at that place uses, so the draws are the
blueprint's, and the ten stations share that one sequence.

Needs: nothing.
Run it with: python docs/snippets/generate-data/many_entities_low_level.py
"""

import logging
from datetime import datetime, timezone

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
)

UNTIL = 300
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


def build(env: DynamicRealtimeEnvironment) -> None:
    """Starts the ten stations on `env`."""
    # --8<-- [start:arrival]
    sampler = Sampler(seed=42)
    weight = sampler.generator("tasks.report.payload.packed_kg")
    stations_gap = DistributionConfig(dist="constant", value=60)
    # The random sequence the blueprint's draw uses
    stations_gap.stream = "arrival.stations"
    sent = {"report": 0}
    # --8<-- [end:arrival]

    # --8<-- [start:payload]
    def station(key):
        while True:
            yield env.timeout(sampler.sample(stations_gap))
            payload = {
                "station": key,
                "packed_kg": round(float(weight.normal(40, 6)), 2),
            }
            env.publish_event(key, payload, task="report", instance=sent["report"])
            sent["report"] += 1

    for number in range(1, 11):
        env.process(station(f"station-{number}"))
    # --8<-- [end:payload]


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
