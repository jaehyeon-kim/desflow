"""The Log Level section of the YAML Blueprints page: the `logging` line that sets
the level in a builder script and in a low-level script.

tests/docs runs this file. Both runs are unpaced and end at 10 seconds.
"""

import logging

from desflow import DynamicRealtimeEnvironment, SimulationContext

logging.basicConfig(level=logging.INFO)

# --8<-- [start:builder]
app = SimulationContext(sim_id="Shop", factor=0.0)
# What simulation.log_level: warning sets in a blueprint
logging.getLogger("desflow").setLevel(logging.WARNING)
# --8<-- [end:builder]

if __name__ == "__main__":
    app.run(until=10)

# --8<-- [start:low-level]
env = DynamicRealtimeEnvironment(factor=0.0)
# The same logger: the environment and its connectors log under desflow
logging.getLogger("desflow").setLevel(logging.WARNING)
# --8<-- [end:low-level]

if __name__ == "__main__":
    try:
        env.run(until=10)
    finally:
        env.teardown()
