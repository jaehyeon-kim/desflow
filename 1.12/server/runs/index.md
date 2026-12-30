# Runs

A run is one process that runs one version of a simulation. This page covers what a run can start with, its statuses, how to change and stop it, and what the server keeps of it.

______________________________________________________________________

## Start Values

A run starts with the model's own values, unless the request gives others. This file sets two parameters, the end, the pace and the seed:

```json
{
  "simulation": "shop",
  "params": {
    "Shop.resources.packers.current_cap": 3,
    "Shop.arrival.orders.rate": 0.8
  },
  "until": 3600,
  "factor": 1,
  "seed": 7,
  "reason": "three packers at the evening rate",
  "request_key": "evening-2026-12-24"
}
```

```bash
curl -u user:password --json @run.json http://127.0.0.1:8090/api/v1/runs
```

| Field                              | Meaning                                                                                                                                                          |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `version`                          | the version to run, the current one by default                                                                                                                   |
| `params`                           | values by [registry path](https://jaehyeon.me/desflow/latest/run-live/change-values-live/index.md). The start form of the simulation has a field for each        |
| `until`                            | where the run ends, in seconds of simulation time. With none here and none in the model, the run goes on until it is stopped                                     |
| `factor`                           | the real seconds for each second of simulation time; `0` runs as fast as it can                                                                                  |
| `seed`                             | the seed of the random numbers. Without one here or in the model, the server picks one and shows it on the run, so any run can be repeated                       |
| `logical_start_time`, `go_live_at` | the times of [Speed and Pacing](https://jaehyeon.me/desflow/latest/run-live/speed-and-pacing/index.md): `now`, a time from now such as `-1d`, or a date and time |
| `reason`                           | a note that stays with the run                                                                                                                                   |
| `request_key`                      | a text of your choice that names this request. The same key again gives the run it started, whatever its status, and starts no second one                        |

An unknown path, or a value of the wrong type, is refused before the run is added. `null` means no limit, for a capacity or a `queue_limit`. A `current_cap` above its `max_cap` is refused too, while a change during the run lowers it to the `max_cap`.

______________________________________________________________________

## Statuses

A run is active in the left column and has ended in the right one:

- **`queued`:** waits because as many runs are active as [`DESFLOW_MAX_RUNS`](https://jaehyeon.me/desflow/latest/server/settings/#server-variables) allows, or because an earlier run of its schedule has not ended. A stop request makes it `cancelled`.
- **`starting`:** its process loads the simulation.
- **`running`:** the simulation runs.
- **`stopping`:** it was asked to stop, and its sinks write what they still hold.
- **`finished`:** the simulation reached its end.
- **`stopped`:** it ended because it was asked to.
- **`failed`:** it ended with an error. `error` holds the last lines of its log. A scheduled run that cannot start is `failed` at once.
- **`lost`:** the server ended without stopping it, such as in a power cut. It can follow every active status. The next start of the server marks it. With [workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#failures-and-restarts), a run is lost when its worker ends in this way.

A run whose simulation has not moved for 30 seconds is shown as **not responding**, with the time it last moved. One that is still `starting` is shown so after 60 seconds. It can be an endless loop or one long calculation, and the server cannot tell which, so it stops nothing by itself.

______________________________________________________________________

## Change a Running Simulation

`PATCH /runs/{run_id}/params`, or the **Parameters** tab, changes values while a run is `starting` or `running`, as [First Run](https://jaehyeon.me/desflow/latest/server/first-run/#change-the-run) shows. The answer has the values in three groups:

- **`applied`:** stored by the run, with the old value, the value you asked for and the value it stored.
- **`rejected`:** refused by the run, with the reason, such as a negative standard deviation.
- **`pending`:** not answered within 5 seconds. The status of the answer is then `202`.

When the run refuses every value, the status is `422` and `detail` has the reasons.

`GET /runs/{run_id}/changes` lists every change with its simulation time, its source and who made it. The **Changes** tab shows the newest 500. A change from a scenario step or an ingress connector is in the list too. It has the first 1,000 changes that the model makes itself and the first 1,000 from ingress connectors, and `changes_not_stored` counts the others.

______________________________________________________________________

## Follow a Run

The stream sends a run's records, changes and statuses as server-sent events, and ends with the run:

```bash
curl -u user:password -N "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/stream?types=event,change,status"
```

A client that sends the last `id` it got as the `Last-Event-ID` header goes on from there. The stream is a sample when a run makes records faster than they can be shown, and the server holds only the newest 5,000. The simulation's own sinks get every record.

______________________________________________________________________

## Stop a Run

A stop request ends the simulation where it is, and then waits for the sinks. A slow sink that still writes is not cut off. The server ends the process by force in two cases, and the run is then `failed`: the simulation does not react within 30 seconds, or the sinks write nothing for about two minutes. That limit is 30 seconds longer for each sink after the first.

Ctrl+C in the terminal of `desflow serve` stops every active run in the same way and waits up to 60 seconds. It then ends the remaining runs by force: they are `failed`, and the records that their sinks had not written are lost. Queued runs stay in the queue for the next start. With [workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#failures-and-restarts) the runs go on without the server, and Ctrl+C in the terminal of a worker stops the runs of that worker in this way.

______________________________________________________________________

## Stored Run Data

| What                                                                                          | Where                                                                                                                                                                                                                 |
| --------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| what a run printed and logged: when it passes 100 MB, its newest 50 MB                        | the **Log** tab, or `GET /runs/{run_id}/log`                                                                                                                                                                          |
| the telemetry of the whole run, at most 1,000 points for each of the first 500 names          | the charts and the **All readings** tab, or `GET /runs/{run_id}/telemetry`                                                                                                                                            |
| the numbers of each part of the model: what a graph of the run shows                          | the graph on the run's page, or `GET /runs/{run_id}/graph`                                                                                                                                                            |
| the path of the first entities through the model, at most 10,000 tasks or 50,000 changes      | [Play a Run](https://jaehyeon.me/desflow/latest/server/browser-ui/#play-a-run) on the run's page, or `GET /runs/{run_id}/movements`                                                                                   |
| the files the run wrote under its working folder, such as a Parquet sink with a relative path | `storage/runs/<run_id>/files/` in the server's folder once the run has ended, up to 1 GB for each run. The log says so when a run has more. Until then they are in `work/<run_id>/files/` on the machine that runs it |
| the newest records, at most 5,000 or 10 MB for each run                                       | the **Records** tab, or `GET /runs/{run_id}/records`. They stay until 20 later runs have ended or the server stops. With workers, a restart of the server keeps them                                                  |

The telemetry has the [built-in statistics](https://jaehyeon.me/desflow/latest/run-a-study/measure-one-run/built-in-statistics/index.md) of the level `typical` for every run, whatever the model asks for. The model's own sinks still get only the statistics that the model asks for.

This gives the mean wait over the run as CSV:

```bash
curl -u user:password "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/telemetry?format=csv&path_id=Shop.stats.tasks.pack.wait_mean"
```

This gives the last 20 lines of the log:

```bash
curl -u user:password "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/log?tail=20"
```

______________________________________________________________________

## Start a Run from a Program

In a shell script, [`desflow remote run start --wait`](https://jaehyeon.me/desflow/latest/server/from-a-terminal/#start-a-run) starts a run and waits for its end. This Python script starts the shop with three packers, waits for the end and prints two figures. It uses only Python's standard library, so a task of an orchestrator can do the same:

```python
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
```

```bash
python run_shop.py nightly-check-1
```

```text
status: finished
tasks.pack.wait_mean: 0.26
resources.packers.utilization_avg: 49.47
```

Give the script a key that names the task, its date and the number of the try. A request that is sent again after a lost connection then finds its run. The next try of the task has a key of its own, because the key of a failed run finds the failed run.

______________________________________________________________________

## Delete Old Runs

Runs stay until you delete them. `desflow clean` deletes those that ended before a given age, with their logs, telemetry and files. Look first at what it would delete:

```bash
desflow clean --before 30d --dry-run
```

It prints the number of runs and their size for each simulation. Without `--dry-run` it prints the same, then asks before it deletes. `--yes` skips the question, and `--simulation` limits it to one simulation:

```bash
desflow clean --before 30d --simulation shop --yes
```

It works while the server runs. It never deletes an active run, a simulation, a schedule, or anything that a simulation wrote to its own sinks outside the server's folder.

______________________________________________________________________

## Full Files

Full files

```json
{
  "simulation": "shop",
  "params": {
    "Shop.resources.packers.current_cap": 3,
    "Shop.arrival.orders.rate": 0.8
  },
  "until": 3600,
  "factor": 1,
  "seed": 7,
  "reason": "three packers at the evening rate",
  "request_key": "evening-2026-12-24"
}
```

```python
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
```
