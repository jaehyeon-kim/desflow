"""The blueprint that desflow payload wrote, as a builder file to go on with in Python.

Keep it beside orders.yaml. Run it with: desflow run shop_from_records.py --sample 5
"""

from pathlib import Path

from desflow import SimulationContext

app = SimulationContext.from_yaml(Path(__file__).with_name("orders.yaml"))
