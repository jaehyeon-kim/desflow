# Settings

`desflow serve` takes the address and the port as options, `--host` with the default `127.0.0.1` and `--port` with `8090`. It reads everything else from environment variables. It needs none of them to start.

---

## Server Variables

| Variable | Default | Meaning |
|---|---|---|
| `DESFLOW_WORK_DIR` | `~/.desflow`, and `/data` in the [image](docker.md) | the folder of the server's data |
| `DESFLOW_DATABASE_URL` | `desflow.db` in that folder | another SQLite file, such as `sqlite:////data/desflow.db`, or a PostgreSQL database, such as `postgresql://user:password@host:5432/desflow` |
| `DESFLOW_STORAGE_URI` | `storage` in that folder | the folder of the simulations, versions and run files, such as `file:///srv/desflow` or `s3://bucket/desflow`. For a storage that speaks S3, add its address, as in `s3://bucket/desflow?endpoint_override=http://minio:9000&scheme=http` |
| `DESFLOW_STORAGE_ACCESS_KEY_ID`, `DESFLOW_STORAGE_SECRET_ACCESS_KEY` | none | the keys of an `s3://` storage, set together. Without them the usual `AWS_*` settings are used |
| `DESFLOW_MAX_RUNS` | the number of CPU cores | how many runs are active at once, on the server or on each worker |
| `DESFLOW_MAX_RUN_FILES_MB` | `1024` | how much of the files a run wrote is kept. The smallest are kept first, and the run's log names those left out |
| `DESFLOW_FAILURE_URL` | none | the address of the [failure notice](backup-upgrade-monitoring.md#get-a-notice-when-a-run-fails) |
| `DESFLOW_AUTH` | `basic` | `basic` asks for a login. `none` does not: the server then listens on `127.0.0.1` only and refuses a request to any other host name |
| `DESFLOW_USER`, `DESFLOW_PASSWORD` | `user`, `password` | the login, in ASCII characters. The user has no colon |
| `DESFLOW_ALLOW_DEFAULT_PASSWORD` | `false` | `true` lets the server listen on [another address](team-access-and-workers.md#let-your-team-in) with the default password |
| `DESFLOW_SECRET_KEYS` | with SQLite, the file `secret.key` in the work folder | the keys that encrypt the [secrets](secrets.md), newest first, with commas between them |
| `DESFLOW_SECRET_STORE` | the server's database | a [store of your own](secrets.md#read-them-from-a-store-of-your-own) for the secrets, as `module:Class` |
| `DESFLOW_EXECUTOR` | `local` | `local` runs the simulations on the server, and `postgres` leaves them to [workers](team-access-and-workers.md#run-simulations-on-workers) |
| `DESFLOW_MCP_CREATE` | `false` | `true` lets an AI agent [add simulations](ai-agents.md#let-an-agent-add-simulations) with the MCP tools |
| `DESFLOW_ALLOWED_ORIGINS` | none | the [web sites whose pages may use the REST API](api.md#send-a-request), each with its scheme and host and no path, such as `https://example.com`, with commas between them |
| `DESFLOW_OTEL_RUN_METRICS` | `on` | `off` leaves the statistics of the runs out of the [metrics](backup-upgrade-monitoring.md#watch-the-server-in-grafana) |

One server uses a database at a time, and a second one refuses to start. [When a Part Stops](team-access-and-workers.md#when-a-part-stops) says how to replace a server whose machine is lost. `desflow clean` and `desflow worker` read the same variables, so run them with the ones the server has.

A run gets the environment of the server without the variables of this table, `DESFLOW_SECRET_*` and `OTEL_*`, with the [secrets](secrets.md) of its simulation, and with its own id as `DESFLOW_RUN_ID`. A blueprint can use it, for example in a topic name with `${DESFLOW_RUN_ID}`.

---

## OpenTelemetry Variables

These turn on the server's metrics, as [Watch the Server in Grafana](backup-upgrade-monitoring.md#watch-the-server-in-grafana) shows. They are the usual variables of OpenTelemetry:

| Variable | Meaning |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the receiver's address. Without it, or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` for metrics alone, the server sends nothing |
| `OTEL_EXPORTER_OTLP_HEADERS` | headers of each request, such as `Authorization=Bearer%20...` |
| `OTEL_METRIC_EXPORT_INTERVAL` | the time between two sends, in milliseconds |
| `OTEL_SERVICE_NAME` | the name of the service, in place of `desflow-server` or `desflow-worker` |
| `OTEL_RESOURCE_ATTRIBUTES` | further labels, such as `deployment.environment.name=test` |
