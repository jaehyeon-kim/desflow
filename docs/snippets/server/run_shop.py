"""Runs the shop on the server with three packers, and prints two of its figures.

An orchestrator's task can do the same. A request sent again with the same request_key
gets the run that the first one started, also when that run has failed, and starts no
second one.
"""

import base64
import json
import sys
import time
import urllib.request

API = "http://127.0.0.1:8090/api/v1"
LOGIN = base64.b64encode(b"user:password").decode()
ENDED = ("finished", "failed", "stopped", "cancelled", "lost")


def call(method, path, body=None):
    """Sends one request to the server.

    Args:
        method: The HTTP method.
        path: The path below /api/v1.
        body: What to send as JSON, or None.

    Returns:
        The answer's JSON.
    """
    request = urllib.request.Request(
        API + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": f"Basic {LOGIN}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request) as answer:
        return json.load(answer)


run = call(
    "POST",
    "/runs",
    {
        "simulation": "shop",
        "params": {"Shop.resources.packers.current_cap": 3},
        "until": 3600,
        "factor": 0,
        "seed": 7,
        "request_key": sys.argv[1],
    },
)
while run["status"] not in ENDED:
    time.sleep(0.5)
    run = call("GET", f"/runs/{run['run_id']}")
print("status:", run["status"])
if run["status"] != "finished":
    sys.exit(run["error"] or 1)  # a stopped run has no error

series = call("GET", f"/runs/{run['run_id']}/telemetry")["series"]
for name in ("tasks.pack.wait_mean", "resources.packers.utilization_avg"):
    # The last point of a series is the reading at the end of the run
    sim_ts, value = series[f"Shop.stats.{name}"]["points"][-1]
    print(f"{name}: {value:.2f}")
