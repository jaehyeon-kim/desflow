"""The Analyse the Event Log guide: the waits in pandas, and a chart of them.

Needs pandas and matplotlib (pip install pandas matplotlib), and the events that
analyse_the_event_log.py wrote. Run it with: python events_in_pandas.py
"""

# --8<-- [start:pandas]
import matplotlib.pyplot as plt
import pandas as pd

events = pd.read_parquet("analyse_output")
# One row for each order, with the time of each status in a column
orders = events.pivot(index="key", columns="status", values="sim_ts")
orders["wait"] = orders["started"] - orders["queued"]
print(orders.sort_values("wait", ascending=False).head(3).round(2))
print("mean wait:", round(orders["wait"].mean(), 3))

orders.plot.scatter(x="queued", y="wait", xlabel="arrived at (s)", ylabel="wait (s)")
plt.savefig("waits.png")
# --8<-- [end:pandas]
