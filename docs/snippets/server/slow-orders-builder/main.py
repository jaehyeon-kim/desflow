"""A shop that an AI agent can run, change and be tested on, started from Python. The
file slow_orders.yaml beside it holds the model and the blocks for the agent."""

from pathlib import Path

from desflow import SimulationContext

app = SimulationContext.from_yaml(Path(__file__).parent / "slow_orders.yaml")
