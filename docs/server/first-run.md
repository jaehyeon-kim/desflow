# First Run

This page installs the server, uploads a shop, starts a run, adds packers while it runs, and stops it. Each step is shown three ways, so follow one of them: in the browser, with `desflow remote` in a terminal, or with `curl`, which shows the REST API.

---

## Install and Start

The server needs the `server` extra:

=== "uv"

    ```bash title="docs/snippets/server/commands.sh:install-uv"
    uv tool install "desflow[server]"
    ```

=== "pip"

    ```bash title="docs/snippets/server/commands.sh:install-pip"
    pip install "desflow[server]"
    ```

Start it in a terminal of its own, and stop it later with Ctrl+C:

```bash title="docs/snippets/server/commands.sh:serve"
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. Only this machine can reach the server, and it refuses to listen on another address until you [set a password of your own](team-access-and-workers.md#let-your-team-in).

---

## Upload the Shop

The shop takes an order every 2 seconds on average, and two packers take 3 seconds on average to pack one. `factor: 1` runs it in real time, so there is time to watch it:

=== "YAML"

    Save it as `main.yaml`, the name under which the server keeps it:

    ```yaml title="docs/snippets/server/shop/main.yaml"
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

=== "Builder"

    Save it as `main.py`, the name under which the server keeps it:

    ```python title="docs/snippets/server/shop-builder/main.py"
    """The shop that the Server pages upload, builder API. An order comes every 2
    seconds on average, and two packers take 3 seconds on average to pack one. factor=1
    runs it in real time, so there is time to watch it and change it."""

    from desflow import JsonlStorageEgress, SimulationContext

    app = (
        SimulationContext(sim_id="Shop", factor=1)
        .add_resource("packers", current_cap=2, max_cap=5)
        .add_service("packing", dist="normal", mean=3, std=0.5)
        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
        # A file in the run's working folder, which the server stores with the run
        .add_egress(JsonlStorageEgress(default_path="out/events.jsonl"))
    )


    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "order_packed"}
    ```

    On the rest of this page, use `main.py` where it says `main.yaml`.

=== "Low-level"

    The server runs a blueprint or a builder file, not a low-level script. Take the YAML or the Builder shop for these pages. [What a Folder Holds](simulations-and-versions.md#what-a-folder-holds) says what the server accepts.

Then upload it:

=== "Browser"

    On **Simulations**, press **Upload a simulation**, type the name `shop`, choose `main.yaml` and press the upload button. The page of the simulation opens, and shows the graph of the shop when the server has read the file.

    ![The dialog Upload a simulation: the name shop, the chosen file main.yaml, and the upload button at its right](../assets/server/first-run-upload.png)

=== "Terminal"

    ```bash title="docs/snippets/server/first-run.sh:push"
    desflow remote sim push main.yaml --name shop
    ```

    It waits until the server has read the file, and prints the version it made.

=== "curl"

    ```bash title="docs/snippets/server/commands.sh:upload"
    curl -u user:password -X PUT -F "files=@main.yaml" \
      http://127.0.0.1:8090/api/v1/sims/shop
    ```

    ```json
    {"name":"shop","version":"3845c415b002b355","version_number":1,"known":false}
    ```

    `version` is made from the content of the files, `version_number` is the number that the pages show, and `known` says whether the server had this version already.

    The server now reads the file, which takes a few seconds. A start before that is answered with `409`, so ask until `parse_status` is `ok`:

    ```bash title="docs/snippets/server/commands.sh:read"
    curl -u user:password http://127.0.0.1:8090/api/v1/sims/shop
    ```

The server gives each upload a version. The same files always give the same one.

---

## Start a Run

This run ends after 600 seconds of simulation time, which are 10 minutes here:

=== "Browser"

    Press **Start a run** on the page of the simulation, type `600` in **Until, in simulation seconds** and press **Start**. The page of the run opens, and its graph and charts change as the run goes on.

    ![The form Start a run of shop: a field for each parameter with the model's own value in grey, and 600 typed as the end](../assets/server/first-run-start.png)

=== "Terminal"

    ```bash title="docs/snippets/server/first-run.sh:run"
    RUN_ID=$(desflow remote run start shop --until 600)
    ```

    The variable keeps the id of the run for the next commands. The page of the run in the browser shows the same run.

=== "curl"

    ```bash title="docs/snippets/server/commands.sh:start"
    curl -u user:password --json '{"simulation": "shop", "until": 600}' \
      http://127.0.0.1:8090/api/v1/runs
    ```

    ```json
    {"run_id":"458ec1af-69c1-4adb-b6be-bf1cf7642376","status":"queued","number":1}
    ```

    The next commands read the run's id from a variable, so set it to the id you got: `export RUN_ID=458ec1af-69c1-4adb-b6be-bf1cf7642376`. `--json` needs curl 7.82 or later.

---

## Change It While It Runs

Give the shop two more packers:

=== "Browser"

    Select `packers` in the graph of the run, type `4` beside **Units** and press **Review changes**, then **Apply**. Each chart marks the change with a dashed line, and the **Changes** tab lists it.

    ![The dialog Change the run, which says that the units of the packers go from 2 to 4, over the page of the run](../assets/server/first-run-change.png)

=== "Terminal"

    ```bash title="docs/snippets/server/first-run.sh:set"
    desflow remote run set $RUN_ID Shop.resources.packers.current_cap=4
    ```

    It prints the old and the new value, and the simulation time of the change.

=== "curl"

    ```bash title="docs/snippets/server/commands.sh:change"
    curl -u user:password -X PATCH --json '{"params": {"Shop.resources.packers.current_cap": 4}}' \
      http://127.0.0.1:8090/api/v1/runs/$RUN_ID/params
    ```

    ```json
    {"applied":{"Shop.resources.packers.current_cap":{"old":2,"requested":4,"new":4,"sim_ts":7.829631916014478}},"rejected":{},"pending":[]}
    ```

    `requested` is the value you sent, and `new` is the value the run stored. They differ when the run lowers a value, such as a `current_cap` above the `max_cap` of 5. `sim_ts` is the simulation time of the change.

The queue for the packers now shrinks, because four packers pack faster than the orders come.

---

## Stop It

=== "Browser"

    Press **Stop** at the top of the run's page.

=== "Terminal"

    ```bash title="docs/snippets/server/first-run.sh:stop"
    desflow remote run stop $RUN_ID
    ```

=== "curl"

    ```bash title="docs/snippets/server/commands.sh:stop"
    curl -u user:password -X POST http://127.0.0.1:8090/api/v1/runs/$RUN_ID/stop
    ```

    ```json
    {"run_id":"458ec1af-69c1-4adb-b6be-bf1cf7642376","status":"stopping"}
    ```

The run is `stopping` until its sinks have written their records, and then `stopped`. Its page, charts and log stay.

[Runs](runs.md) explains each status and what else a run can start with. [From a Terminal](from-a-terminal.md) has the other commands of `desflow remote`. [Schedules](schedules.md) starts the shop at set times.
