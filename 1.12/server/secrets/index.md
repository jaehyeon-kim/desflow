# Secrets and Passwords

A simulation that writes to Kafka or PostgreSQL needs a password, and the password does not belong in the uploaded files. The server keeps such values encrypted, gives each one only to the simulations it names, and shows `***` in place of the value in the logs.

______________________________________________________________________

## Add a Secret

In the browser, press **New secret** on **Secrets**. Give it the name of an environment variable, the value and the simulations that need it:

The list then shows who gets it, and never the value:

A blueprint reads it with `${NAME}`, and Python with `os.environ["NAME"]`, as any other variable:

**YAML:**

```yaml
egress:
  - type: Postgres
    config:
      connection_dsn: postgresql://shop@db.example.com:5432/shop
      password: "${SHOP_DB_PASSWORD}"
      table_name: orders
```

**Builder:**

```python
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)
```

**Low-level:**

```python
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)
```

The password has a line of its own here, because one inside the address must have characters such as `@` and `/` percent-encoded. In the blueprint, the quotes keep a password of digits a text.

Through the API, send the value from a file, so that it is not in the history of your shell:

```json
{"value": "a-password-of-the-shop", "simulations": ["shop"]}
```

```bash
curl -u user:password -X PUT --json @secret.json \
  http://127.0.0.1:8090/api/v1/secrets/SHOP_DB_PASSWORD
```

- The value reaches the runs that start after the change. An active run keeps the one it started with.
- No page and no route gives a value back. To change only the simulations of a secret, leave the value empty on the page, or leave `value` out of the request.
- A value has at most 32,000 characters and can have several lines, as a private key has.
- `DESFLOW_*`, `PATH`, `PYTHON*`, `LD_*` and `DYLD_*` cannot be names of secrets, because they change how a run works.
- When the server reads a new version, each secret has the value `***`. So use a secret for a text and not for a number such as a port, and do not connect to anything while a `main.py` loads.
- A simulation that could not be read because the variable was missing is read again when you save the secret.

To delete one, use the page or the API. Runs that start later do not get it:

```bash
curl -u user:password -X DELETE \
  http://127.0.0.1:8090/api/v1/secrets/SHOP_DB_PASSWORD
```

______________________________________________________________________

## Environment Variables of the Server

A run also gets the environment that `desflow serve` was started in, so a variable that you export there works without the store. Only the [settings of the server itself](https://jaehyeon.me/desflow/latest/server/settings/index.md), such as `DESFLOW_PASSWORD`, are left out. Three things differ:

|             | A variable of the server      | A secret                             |
| ----------- | ----------------------------- | ------------------------------------ |
| Who gets it | every run of every simulation | the runs of the simulations it names |
| In a log    | shown as it is                | `***`                                |
| A new value | needs a restart of the server | reaches the next run                 |

When both have the same name, the run gets the secret.

______________________________________________________________________

## Masked Values

The server replaces the value of a secret with `***` in the log of a run, its error, its records on the pages and in the API, and its changes. It also finds the value inside an address and in JSON, and each line of a value that has several lines. A value of digits is also hidden where a blueprint read it as a number, except in telemetry, whose readings are the numbers of the charts.

This protects against a value that is printed by accident, such as a password in an error of a database. It does not protect against code that reads the value on purpose:

- A model can send its secrets anywhere, or print them in another form, such as one letter in each line. Anyone who may upload a file for a simulation can therefore read the secrets of that simulation.
- A model runs as the user of the server, so its code can also read the files of the server, among them the key below. Give the login only to [people who may run code there](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#access-from-other-machines).
- A file that a run writes itself, and the records in its own sinks, are not changed.
- A value with letters such as `ü` is not found in the output of a program that does not write UTF-8, as some do on Windows.
- A value shorter than 5 characters is not hidden, because it would hide ordinary text too. The page says so when you save one. A value that is an ordinary word hides that word.

______________________________________________________________________

## Storage and Encryption Key

Each secret is a row in the server's database, encrypted with a key that is not in the database. A copy of the database alone therefore shows no value.

**With SQLite,** the server makes the key at its first start, as `secret.key` in its [work folder](https://jaehyeon.me/desflow/latest/server/settings/#server-variables). Copy this file with the database, because without it the secrets must be entered again. In the [image](https://jaehyeon.me/desflow/latest/server/docker/index.md) it is in the volume.

**With PostgreSQL,** make a key once and set it for the server and for each [worker](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/index.md):

```bash
(umask 077; set -C; desflow serve --new-secret-key > ~/desflow-secret-key.txt)
export DESFLOW_SECRET_KEYS="$(cat ~/desflow-secret-key.txt)"
```

Only you can read the file, because of `umask 077`, and `set -C` never writes over a key that you have. Keep a copy of it with the backups of the database. With Docker only, `docker run --rm ghcr.io/jaehyeon-kim/desflow:1.12.0 desflow serve --new-secret-key` prints a key too.

Without a key, the server works and the Secrets page says that none can be added.

To change the key, put a new one in front of the old one, with a comma between them, and start the server and the workers again. The server then encrypts every secret with the first key. After that, remove the old key and start them once more. With SQLite, the old key is the file `secret.key`, which the server adds to the list by itself: set the new key only, start the server, then delete the file. From then on, the new key is the one to keep with the backups.

______________________________________________________________________

## Custom Secret Store

A class of your own can read the secrets from another store in place of the database, such as a vault. desflow has no class for a particular product. This one reads the files that Docker or Kubernetes mounts into a container:

```python
"""A secret store that reads one file for each secret, as Docker and Kubernetes mount
them: /run/secrets/<simulation>/<NAME>."""

import os
from pathlib import Path

from desflow.server import SecretRequest, SecretStore


class FolderSecrets(SecretStore):
    def __init__(self):
        self.folder = Path(os.environ.get("SECRETS_FOLDER", "/run/secrets"))

    def read(self, request: SecretRequest) -> dict[str, str]:
        folder = self.folder / request.simulation
        if not folder.is_dir():
            return {}  # this simulation has no secret
        # Most editors end a file with a newline, which is not part of the value
        return {
            file.name: file.read_text().rstrip("\n")
            for file in folder.iterdir()
            if file.is_file() and not file.name.startswith(".")
        }
```

Name it as `module:Class` for the server and each worker. The module must be installed there, or be in a folder of `PYTHONPATH`:

```bash
export PYTHONPATH=/srv/desflow-store
export DESFLOW_SECRET_STORE=folder_secrets:FolderSecrets
desflow serve
```

- `read` gets a `SecretRequest` with the name of the simulation, and gives a mapping of names to values. The server calls it before each run and each check of a version, and the values are hidden as those of the database are.
- When the class needs a login of its own, read it from a variable whose name begins with `DESFLOW_SECRET_`, such as `DESFLOW_SECRET_STORE_TOKEN`. The runs do not get these. They get any other variable of the server, so a model could read every secret with it.
- When `read` raises an error or takes more than 30 seconds, the run fails with that error. Its text is shown, so do not put a value in it.
- With only `read`, the Secrets page says that the secrets are changed elsewhere. After you add one there that a simulation needs, upload the simulation again to have it checked.
- With the methods `list`, `put` and `delete` as well, the page and the API change your store. `list` gives a `SecretInfo` for each secret, which has no field for the value. [API](https://jaehyeon.me/desflow/latest/reference/api/server/#server-classes) has each method.

______________________________________________________________________

## Full Files

Full files

**YAML:**

```yaml
# A shop that writes to a PostgreSQL whose password is a secret of the server
simulation: {sim_id: Shop}

arrivals:
  orders: {dist: exponential, rate: 0.5, spawn: take_order}

tasks:
  take_order:
    payload: {status: taken}

egress:
  - type: Postgres
    config:
      connection_dsn: postgresql://shop@db.example.com:5432/shop
      password: "${SHOP_DB_PASSWORD}"
      table_name: orders

run: {until: 60}
```

**Builder:**

```python
"""A shop that writes to a PostgreSQL whose password is a secret of the server."""

import os

from desflow import PostgresEgress, SimulationContext

app = SimulationContext(sim_id="Shop").add_arrival(
    "orders", dist="exponential", rate=0.5, spawn="take_order"
)
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)


@app.task()
def take_order(task_id):
    return {"status": "taken"}
```

**Low-level:**

```python
"""A low-level shop that writes to a PostgreSQL whose password is a secret of the server."""

import os

from desflow import DistributionConfig, PostgresEgress, SimulationContext

GAP = DistributionConfig(dist="exponential", rate=0.5)


def take_orders(env, sampler):
    number = 0
    while True:
        yield env.timeout(sampler.sample(GAP))
        number += 1
        env.publish_event(f"orders-{number}", {"status": "taken"})


def model(env, sampler):
    return [env.process(take_orders(env, sampler))]


app = SimulationContext(sim_id="Shop").add_low_level(model)
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)
```

Custom Secret Store

```python
"""A secret store that reads one file for each secret, as Docker and Kubernetes mount
them: /run/secrets/<simulation>/<NAME>."""

import os
from pathlib import Path

from desflow.server import SecretRequest, SecretStore


class FolderSecrets(SecretStore):
    def __init__(self):
        self.folder = Path(os.environ.get("SECRETS_FOLDER", "/run/secrets"))

    def read(self, request: SecretRequest) -> dict[str, str]:
        folder = self.folder / request.simulation
        if not folder.is_dir():
            return {}  # this simulation has no secret
        # Most editors end a file with a newline, which is not part of the value
        return {
            file.name: file.read_text().rstrip("\n")
            for file in folder.iterdir()
            if file.is_file() and not file.name.startswith(".")
        }
```

Add a Secret

```json
{"value": "a-password-of-the-shop", "simulations": ["shop"]}
```
