# Settings and Security

`desflow serve` takes the address and the port as options and reads everything else from environment variables. It needs none of them to start.

______________________________________________________________________

## Settings

`--host` is `127.0.0.1` and `--port` is `8090` by default. The variables are:

| Variable                                                             | Default                                                                                             | Meaning                                                                                                                                                                                                                                   |
| -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DESFLOW_WORK_DIR`                                                   | `~/.desflow`, and `/data` in the [image](https://jaehyeon.me/desflow/latest/server/docker/index.md) | the folder of the server's data                                                                                                                                                                                                           |
| `DESFLOW_DATABASE_URL`                                               | `desflow.db` in that folder                                                                         | another SQLite file, such as `sqlite:////data/desflow.db`, or a PostgreSQL database, such as `postgresql://user:password@host:5432/desflow`                                                                                               |
| `DESFLOW_STORAGE_URI`                                                | `storage` in that folder                                                                            | the folder of the simulations, versions and run files, such as `file:///srv/desflow` or `s3://bucket/desflow`. For a storage that speaks S3, add its address, as in `s3://bucket/desflow?endpoint_override=http://minio:9000&scheme=http` |
| `DESFLOW_STORAGE_ACCESS_KEY_ID`, `DESFLOW_STORAGE_SECRET_ACCESS_KEY` | none                                                                                                | the keys of an `s3://` storage, set together. Without them the usual `AWS_*` settings are used                                                                                                                                            |
| `DESFLOW_MAX_RUNS`                                                   | the number of CPU cores                                                                             | how many runs are active at once, on the server or on each worker                                                                                                                                                                         |
| `DESFLOW_MAX_RUN_FILES_MB`                                           | `1024`                                                                                              | how much of the files a run wrote is kept. The smallest are kept first, and the run's log names those left out                                                                                                                            |
| `DESFLOW_FAILURE_URL`                                                | none                                                                                                | the address of the [failure notice](#get-a-notice-when-a-run-fails)                                                                                                                                                                       |
| `DESFLOW_AUTH`                                                       | `basic`                                                                                             | `basic` asks for a login, `none` does not                                                                                                                                                                                                 |
| `DESFLOW_USER`, `DESFLOW_PASSWORD`                                   | `user`, `password`                                                                                  | the login, in ASCII characters. The user has no colon                                                                                                                                                                                     |
| `DESFLOW_ALLOW_DEFAULT_PASSWORD`                                     | `false`                                                                                             | `true` lets the server listen on another address with the default password                                                                                                                                                                |
| `DESFLOW_SECRET_KEYS`                                                | with SQLite, the file `secret.key` in the work folder                                               | the keys that encrypt the [secrets](https://jaehyeon.me/desflow/latest/server/secrets/index.md), newest first, with commas between them                                                                                                   |
| `DESFLOW_SECRET_STORE`                                               | the server's database                                                                               | a [store of your own](https://jaehyeon.me/desflow/latest/server/secrets/#read-them-from-a-store-of-your-own) for the secrets, as `module:Class`                                                                                           |
| `DESFLOW_EXECUTOR`                                                   | `local`                                                                                             | `local` runs the simulations on the server, and `postgres` leaves them to [workers](https://jaehyeon.me/desflow/latest/server/workers/index.md)                                                                                           |
| `DESFLOW_OTEL_RUN_METRICS`                                           | `on`                                                                                                | `off` leaves the statistics of the runs out of the [metrics](https://jaehyeon.me/desflow/latest/server/monitoring/index.md)                                                                                                               |

One server uses a database at a time, and a second one refuses to start. `desflow clean` and `desflow worker` read the same variables, so run them with the ones the server has.

The `OTEL_*` variables turn on the server's metrics, as [Monitoring](https://jaehyeon.me/desflow/latest/server/monitoring/index.md) shows.

A run gets the environment of the server without the variables of this table, `DESFLOW_SECRET_*` and `OTEL_*`, with the [secrets](https://jaehyeon.me/desflow/latest/server/secrets/index.md) of its simulation, and with its own id as `DESFLOW_RUN_ID`. A blueprint can use it, for example in a topic name with `${DESFLOW_RUN_ID}`.

______________________________________________________________________

## Who Can Upload Can Run Code

A `main.py`, and a blueprint that uses `!python`, run as the user that started the server, with its files and its network. The server does not put them in a sandbox. Give the login, and write access to the storage folder, only to people who may run code on that machine. An [AI agent](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md) that has the login could do the same through the REST API. In a [test](https://jaehyeon.me/desflow/latest/server/test-an-agent/index.md), it gets a token that opens the tools of that test only.

There is one login for everyone. The server records its user name on each run, change and schedule. While the password is the default one, the server answers requests to `localhost` and `127.0.0.1` only, so set your own before you put a reverse proxy with another name in front of it.

______________________________________________________________________

## Serve Other Machines

Only the server's own machine can reach `127.0.0.1`. To listen on another address, set a password of your own first. `localhost` counts as another address, so give `127.0.0.1` instead. The server refuses to start with the default password, because it is printed on this page:

```bash
export DESFLOW_USER=jo
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
desflow serve --host 0.0.0.0
```

The server speaks HTTP, which sends the password without encryption. Outside a network you trust, put it behind a reverse proxy that adds HTTPS.

`DESFLOW_ALLOW_DEFAULT_PASSWORD=true` is for a [container](https://jaehyeon.me/desflow/latest/server/docker/index.md) whose port is published on `127.0.0.1` only.

______________________________________________________________________

## Serve Without a Login

On a machine that only you use, this leaves the login out:

```bash
DESFLOW_AUTH=none desflow serve
```

The server then listens on `127.0.0.1` only. A request can name who makes it in its `actor` field, which the login otherwise decides.

______________________________________________________________________

## Get a Notice When a Run Fails

With `DESFLOW_FAILURE_URL`, the server sends a `POST` with JSON to that address for each run that ends as `failed` or `lost`:

| Field                                                    | Meaning                                                        |
| -------------------------------------------------------- | -------------------------------------------------------------- |
| `text`                                                   | one sentence for a person, under the name that chat tools read |
| `run_id`, `simulation`, `version`, `status`, `exit_code` | the run and how it ended                                       |
| `schedule`, `scheduled_for`                              | the schedule that started it, or `null`                        |
| `started_at`, `ended_at`                                 | its times                                                      |

The notice does not hold the run's log, because a log can contain data that should not leave the server. A run that somebody asked to stop sends none. When the address does not answer, the server tries again for an hour. The same notice can come twice if the server stops while it sends one, and the `run_id` shows it.

______________________________________________________________________

## Check That the Server Works

`GET /api/v1/health` is the one route that answers without a login, so a monitor can use it:

```bash
curl http://127.0.0.1:8090/api/v1/health
```

```json
{"status":"ok"}
```

The status code is `200`, or `503` when the database or the storage cannot be reached or the scheduler has not looked for due schedules for 30 seconds. With the login, the answer also says which part does not work and how many runs are active.
