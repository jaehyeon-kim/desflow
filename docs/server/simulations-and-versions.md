# Simulations and Versions

A simulation on the server is a folder of files with a name. The server keeps a copy of the folder each time a file changes, and each run names the copy it used.

---

## Folder Contents

A folder has exactly one entry file, and any other files that it uses:

- **`main.yaml`:** a [blueprint](../build-a-model/ways-to-write-it/yaml-blueprints.md). It can name Python functions with `!python` from files beside it.
- **`main.py`:** a Python file that defines one `SimulationContext` at module level. Its model is written with the [Builder API](../build-a-model/ways-to-write-it/builder-api.md), or with the [Low-level API](../build-a-model/ways-to-write-it/low-level-api.md#use-it-with-the-commands) and `add_low_level`. A file with several contexts names one with `DESFLOW_APP = "app"`. The server does not call `app.run()`, so give the end of the run when you start it.

The name has up to 63 lower-case letters, digits, hyphens and underscores, and starts with a letter or a digit. Files whose name starts with a dot, `__pycache__` folders and `.pyc` files are no part of a version: an upload that holds one is refused, and in a folder that you copy they are left out. An upload with two paths that differ only in upper and lower case, such as `Data/` and `data/`, is refused too, because macOS and Windows treat them as one.

This simulation replays the orders of a file that lies beside it, `data/orders.csv`:

=== "YAML"

    ```yaml title="docs/snippets/server/replay-yaml/main.yaml"
    # Replays the orders of a CSV file that is uploaded beside this one
    simulation: {sim_id: Replay, factor: 1}

    arrivals:
      orders:
        replay: {path: data/orders.csv, time: second, unit: s, fields: [order_id, items]}
        key: {gen: attr, name: order_id}
        spawn: order

    tasks:
      order:
        attributes: [items]
        payload:
          items: {gen: attr, name: items}
    ```

=== "Builder"

    ```python title="docs/snippets/server/replay/main.py" hl_lines="8"
    """Replays the orders of a CSV file that is uploaded beside this one."""

    import csv
    from pathlib import Path

    from desflow import SimulationContext

    ORDERS = Path(__file__).parent / "data" / "orders.csv"

    app = SimulationContext("Replay", factor=1.0)


    @app.add_process
    def replay(context):
        """Publishes each order at its second of the file.

        Args:
            context: The simulation that runs the process.
        """
        with ORDERS.open(newline="") as file:
            for order in csv.DictReader(file):
                yield context.env.timeout(float(order["second"]) - context.env.now)
                context.env.publish_event(order["order_id"], {"items": int(order["items"])})
    ```

=== "Low-level"

    ```python title="docs/snippets/server/replay-low-level/main.py" hl_lines="8"
    """Replays the orders of a CSV file that is uploaded beside this one."""

    import csv
    from pathlib import Path

    from desflow import SimulationContext

    ORDERS = Path(__file__).parent / "data" / "orders.csv"


    def replay(env):
        """Publishes each order at its second of the file."""
        with ORDERS.open(newline="") as file:
            for order in csv.DictReader(file):
                yield env.timeout(float(order["second"]) - env.now)
                env.publish_event(order["order_id"], {"items": int(order["items"])})


    def model(env, sampler):
        return [env.process(replay(env))]


    app = SimulationContext("Replay", factor=1.0).add_low_level(model)
    ```

A run works in a folder of its own, not in the simulation's folder, so a `main.py` finds its data through `Path(__file__).parent`. A blueprint finds the files it includes and the files it reads values from in its own folder. The relative path of a file sink or a file ingress starts from the run's working folder instead.

---

## Upload Files

The **Upload** forms of the pages take files from one folder. Through the API, an upload can also have folders below the simulation's folder: give each file its path as its `filename`. For the YAML form, upload `main.yaml` in place of `main.py`:

```bash title="docs/snippets/server/commands.sh:upload-several"
curl -u user:password -X PUT \
  -F "files=@main.py" \
  -F "files=@data/orders.csv;filename=data/orders.csv" \
  http://127.0.0.1:8090/api/v1/sims/replay
```

The answer names the new version:

```json
{"name":"replay","version":"4cf083841bec7a74","version_number":1,"known":false}
```

An upload of a single YAML or Python file can have any name, such as `shop.yaml`, and the server stores it as `main.yaml` or `main.py`. With more files, one must have that name.

An upload replaces the whole folder, so a file that is not in it is removed from the new version.

You can also copy a folder to `~/.desflow/storage/sims/<name>/`. When [`DESFLOW_STORAGE_URI`](settings.md) names a bucket, such as `s3://bucket/desflow`, copy it to `s3://bucket/desflow/sims/<name>/`. The server looks for changes there every 15 seconds and takes a changed folder once it has stayed the same for two looks, so it never takes a copy that is half done. The Overview page lists a folder that it cannot use, with the reason, such as one with no `main.yaml` or `main.py`.

---

## Versions

Every change of a file makes a new version, which becomes the current one. A run uses the current version unless you name another, and keeps it to its end, whatever is uploaded meanwhile. Old versions stay, so you can read their files and start them again. When the files return to an earlier state, that earlier version becomes the current one again. The **Versions** tab lists them all:

![The Versions tab of the shop: three versions with their status, when each was first seen and its content id](../assets/server/versions.png)

---

## Version Check

The server loads a new version once, in a process of its own, to find its parameters and draw its graph. The version is `pending` until then, `ok` when it can run, and `error` when it cannot, with the message of the error on its page. A file that takes more than 60 seconds to load is an error too. An error is most often:

- a mistake in the file, which [`desflow check`](../cli/check.md) finds before an upload;
- a missing package: a simulation uses the packages installed beside the server, so a model with a Kafka sink needs `desflow[server,kafka]`;
- a missing `${NAME}`: a blueprint's variables come from the [secrets](secrets.md) of the simulation and from the environment that `desflow serve` was started in.

A secret that you add is used at once. After you correct the environment, start the server again. It then checks a current version with an error once more, and so does another upload of the same files.

---

## Delete a Simulation

`DELETE /api/v1/sims/<name>` deletes a simulation. It leaves the list and its schedules are switched off. Its versions and runs stay, so the page of an old run still works. An upload under the same name brings the simulation back, and its schedules stay off until you switch them on.

A simulation also leaves the list when its folder is removed from the storage. Its schedules then stay on but start nothing, and go on when the folder is back. A storage that is away for a while therefore switches no schedule off.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/server/replay-yaml/main.yaml"
        # Replays the orders of a CSV file that is uploaded beside this one
        simulation: {sim_id: Replay, factor: 1}

        arrivals:
          orders:
            replay: {path: data/orders.csv, time: second, unit: s, fields: [order_id, items]}
            key: {gen: attr, name: order_id}
            spawn: order

        tasks:
          order:
            attributes: [items]
            payload:
              items: {gen: attr, name: items}
        ```

        ```text title="docs/snippets/server/replay/data/orders.csv"
        order_id,second,items
        A1,0.5,2
        A2,1.5,1
        A3,2.0,4
        ```

    === "Builder"

        ```python title="docs/snippets/server/replay/main.py"
        """Replays the orders of a CSV file that is uploaded beside this one."""

        import csv
        from pathlib import Path

        from desflow import SimulationContext

        ORDERS = Path(__file__).parent / "data" / "orders.csv"

        app = SimulationContext("Replay", factor=1.0)


        @app.add_process
        def replay(context):
            """Publishes each order at its second of the file.

            Args:
                context: The simulation that runs the process.
            """
            with ORDERS.open(newline="") as file:
                for order in csv.DictReader(file):
                    yield context.env.timeout(float(order["second"]) - context.env.now)
                    context.env.publish_event(order["order_id"], {"items": int(order["items"])})
        ```

        ```text title="docs/snippets/server/replay/data/orders.csv"
        order_id,second,items
        A1,0.5,2
        A2,1.5,1
        A3,2.0,4
        ```

    === "Low-level"

        ```python title="docs/snippets/server/replay-low-level/main.py"
        """Replays the orders of a CSV file that is uploaded beside this one."""

        import csv
        from pathlib import Path

        from desflow import SimulationContext

        ORDERS = Path(__file__).parent / "data" / "orders.csv"


        def replay(env):
            """Publishes each order at its second of the file."""
            with ORDERS.open(newline="") as file:
                for order in csv.DictReader(file):
                    yield env.timeout(float(order["second"]) - env.now)
                    env.publish_event(order["order_id"], {"items": int(order["items"])})


        def model(env, sampler):
            return [env.process(replay(env))]


        app = SimulationContext("Replay", factor=1.0).add_low_level(model)
        ```

        ```text title="docs/snippets/server/replay/data/orders.csv"
        order_id,second,items
        A1,0.5,2
        A2,1.5,1
        A3,2.0,4
        ```
