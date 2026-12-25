# First Run

This page installs the server, uploads a shop, starts a run, adds packers while it runs, and stops it. Each step is shown in the browser and with `curl`, so follow either one.

______________________________________________________________________

## Install and Start

The server needs the `server` extra:

```bash
uv tool install "desflow[server]>=1.6"
```

```bash
pip install "desflow[server]>=1.6"
```

Start it in a terminal of its own, and stop it later with Ctrl+C:

```bash
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. Only this machine can reach the server, and it refuses to listen on another address until you [set a password of your own](https://jaehyeon.me/desflow/latest/server/settings-and-security/#serve-other-machines).

______________________________________________________________________

## Upload the Shop

The shop takes an order every 2 seconds on average, and two packers take 3 seconds on average to pack one. `factor: 1` runs it in real time, so there is time to watch it. Save it as `main.yaml`, the name under which the server keeps it:

```yaml
# The shop that the Server pages upload. An order comes every 2 seconds on average, and
# two packers take 3 seconds on average to pack one. factor: 1 runs it in real time, so
# there is time to watch it and change it.
# tests/docs/test_docs_server.py uploads it and runs the commands of the pages.
simulation: {sim_id: Shop, factor: 1}

resources:
  packers: {current_cap: 2, max_cap: 5}

services:
  packing: {dist: normal, mean: 3 s, std: 0.5 s}

arrivals:
  orders: {dist: exponential, rate: 0.5, spawn: pack}

tasks:
  pack:
    service: packing
    resource: packers
    payload: {event_type: order_packed}

egress:
  # A file in the run's working folder, which the server stores with the run
  - type: Jsonl
    config: {default_path: out/events.jsonl}
```

On **Simulations**, press **Upload a simulation**, type the name `shop`, choose `main.yaml` and press the upload button. The page of the simulation opens, and shows the graph of the shop when the server has read the file.

```bash
curl -u user:password -X PUT -F "files=@main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/shop
```

```json
{"name":"shop","version":"3845c415b002b355","version_number":1,"known":false}
```

The server now reads the file, which takes a few seconds. A start before that is answered with `409`, so ask until `parse_status` is `ok`:

```bash
curl -u user:password http://127.0.0.1:8090/api/v1/sims/shop
```

The `version` is made from the content of the files, so the same files always give the same one, and `known` says that the server had it already. The pages show its number, `version_number`.

______________________________________________________________________

## Start a Run

This run ends after 600 seconds of simulation time, which are 10 minutes here:

Press **Start a run** on the page of the simulation, type `600` in **Until, in simulation seconds** and press **Start**. The page of the run opens, and its graph and charts change as the run goes on.

```bash
curl -u user:password --json '{"simulation": "shop", "until": 600}' \
  http://127.0.0.1:8090/api/v1/runs
```

```json
{"run_id":"458ec1af-69c1-4adb-b6be-bf1cf7642376","status":"queued","number":1}
```

The next commands read the run's id from a variable, so set it to the id you got: `export RUN_ID=458ec1af-69c1-4adb-b6be-bf1cf7642376`.

`--json` needs curl 7.82 or later.

______________________________________________________________________

## Change It While It Runs

Give the shop two more packers:

Select `packers` in the graph of the run, type `4` in the field of its capacity and press **Review changes**, then **Apply**. Each chart marks the change with a dashed line, and the **Changes** tab lists it.

```bash
curl -u user:password -X PATCH --json '{"params": {"Shop.resources.packers.current_cap": 4}}' \
  http://127.0.0.1:8090/api/v1/runs/$RUN_ID/params
```

```json
{"applied":{"Shop.resources.packers.current_cap":{"old":2,"requested":4,"new":4,"sim_ts":7.829631916014478}},"rejected":{},"pending":[]}
```

`requested` is the value you sent, and `new` is the value the run stored. They differ when the run lowers a value, such as a `current_cap` above the `max_cap` of 5. `sim_ts` is the simulation time of the change.

______________________________________________________________________

## Stop It

Press **Stop** at the top of the run's page.

```bash
curl -u user:password -X POST http://127.0.0.1:8090/api/v1/runs/$RUN_ID/stop
```

```json
{"run_id":"458ec1af-69c1-4adb-b6be-bf1cf7642376","status":"stopping"}
```

The run is `stopping` until its sinks have written their records, and then `stopped`. Its page, charts and log stay.

[Runs](https://jaehyeon.me/desflow/latest/server/runs/index.md) explains each status and what else a run can start with. [Schedules](https://jaehyeon.me/desflow/latest/server/schedules/index.md) starts the shop at set times.
