# Database and Workers

The server keeps its simulations, runs and schedules in a database. By default this is SQLite, a file that needs no set-up, and it is enough for one machine. The server can use PostgreSQL instead, and then it can leave the simulations to workers, processes on the same machine or on others. Workers need PostgreSQL, and PostgreSQL does not need workers.

---

## Choose a Setup

| Setup | Settings | Use it when |
|---|---|---|
| SQLite, the default | none | one machine has enough CPU cores and memory for the runs |
| PostgreSQL | `DESFLOW_DATABASE_URL` | you already run and back up a PostgreSQL, and want the state of the server in it |
| PostgreSQL and workers | also `DESFLOW_EXECUTOR=postgres` and `DESFLOW_STORAGE_URI` | the runs need more than one machine, or must go on while the server is started again |

---

## Keep the State in SQLite

`desflow serve` makes the database at its first start. Everything the server keeps is in its work folder, `~/.desflow`, or `/data` in the [image](docker.md):

| In the work folder | What it holds |
|---|---|
| `desflow.db` | the versions, the runs with their logs and changes, the schedules and the encrypted secrets |
| `storage` | the files of the simulations, and the files that the runs wrote |
| `secret.key` | the key that opens the [secrets](secrets.md#where-they-are-kept) |

To back it up, stop the server and copy the whole folder. While the server runs, its last changes can be in files beside `desflow.db`, so a copy of that file alone can miss them.

`DESFLOW_WORK_DIR` puts the folder somewhere else, and `DESFLOW_DATABASE_URL` moves only the database file, as [Settings](settings-and-security.md#settings) shows. One server uses the file at a time, and a second one refuses to start.

Move to PostgreSQL when the runs need more than one machine, or when you want the state in a database that you back up already.

---

## Keep the State in PostgreSQL

Install the `postgres` extra beside `server`, and name the database when you start the server:

```bash title="docs/snippets/server/commands.sh:serve-postgres"
pip install "desflow[server,postgres]"
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
desflow serve
```

The server makes the database when it is missing and its user may do so. It makes its tables when it starts, and brings them up to date after an upgrade. It copies nothing from an earlier SQLite file. The simulations and the files of the runs stay in the storage folder, which the database does not hold.

On a network you do not trust, add `?sslmode=require` to the URL, which encrypts the connection.

---

## Run Simulations on Workers

With `DESFLOW_EXECUTOR=postgres` the server runs no simulation. It puts each run in a queue in the database, and each `desflow worker` takes as many as its `DESFLOW_MAX_RUNS` allows. The diagram shows that the server and the workers meet only in the database and the storage:

![The server writes runs, stops and changes to PostgreSQL and reads the simulations' files from the storage; two workers take the runs from PostgreSQL, write their records, statuses and logs back, and start one process for each run](../assets/diagrams/server-workers.png)

Set the same database and the same storage for all of them. The storage is a folder that every machine mounts at the same path, or a bucket:

```bash title="docs/snippets/server/commands.sh:serve-with-workers"
export DESFLOW_EXECUTOR=postgres
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
export DESFLOW_STORAGE_URI=s3://my-bucket/desflow
desflow serve
```

On each machine that runs simulations:

```bash title="docs/snippets/server/commands.sh:worker"
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
export DESFLOW_STORAGE_URI=s3://my-bucket/desflow
export DESFLOW_MAX_RUNS=4
desflow worker
```

- A worker opens no port. It needs to reach the database, the storage and the services that the simulations write to.
- The workers and the server need the variables and the Python packages that the simulations use. The workers run the simulations, and the server loads each new version once to find its parameters. For [secrets](secrets.md#where-they-are-kept), give them all the same `DESFLOW_SECRET_KEYS`.
- Give every machine the same version of desflow. A worker waits until the server has brought the database up to its version, and does not start when a newer version has changed the database.
- Two workers on one machine each need a `DESFLOW_WORK_DIR` of their own.
- Connect to PostgreSQL directly. A pooler in transaction mode, such as PgBouncer's, does not pass on the notifications and locks that the server and the workers use.

---

## Start All of It with Docker Compose

This file starts PostgreSQL, the server and two workers from the [image](docker.md). Save it as `compose.yaml`:

```yaml title="docs/snippets/server/compose.yaml"
# A server that runs no simulation itself, two workers that do, and their PostgreSQL.
# Set DESFLOW_PASSWORD and DATABASE_PASSWORD, then: docker compose up -d
x-desflow: &desflow
  image: ${DESFLOW_IMAGE:-ghcr.io/jaehyeon-kim/desflow:1.11.0}
  environment: &settings
    DESFLOW_EXECUTOR: postgres
    DESFLOW_DATABASE_URL: >-
      postgresql://desflow:${DATABASE_PASSWORD:?}@postgres:5432/desflow
    # The server and the workers share the simulations and the files of the runs
    DESFLOW_STORAGE_URI: file:///data/storage
    # Needed to add secrets: the same key for the server and the workers
    DESFLOW_SECRET_KEYS: ${DESFLOW_SECRET_KEYS:-}
    # Each container has a work folder of its own
    DESFLOW_WORK_DIR: /home/desflow/work
  volumes: ["storage:/data"]
  # A run may take 60 seconds to stop
  stop_grace_period: 90s
  restart: unless-stopped
  depends_on:
    postgres: {condition: service_healthy}

services:
  postgres:
    image: postgres:18
    environment:
      POSTGRES_USER: desflow
      POSTGRES_PASSWORD: ${DATABASE_PASSWORD:?}
    volumes: ["database:/var/lib/postgresql"]
    healthcheck:
      test: pg_isready --username desflow --host 127.0.0.1
      interval: 2s
      retries: 30

  server:
    <<: *desflow
    environment:
      <<: *settings
      DESFLOW_USER: ${DESFLOW_USER:-user}
      DESFLOW_PASSWORD: ${DESFLOW_PASSWORD:?}
    ports: ["127.0.0.1:${DESFLOW_PORT:-8090}:8090"]
    healthcheck:
      test:
        - CMD
        - python
        - -c
        - >-
          from urllib.request import urlopen;
          urlopen("http://127.0.0.1:8090/api/v1/health")
      interval: 10s
      start_period: 30s

  worker:
    <<: *desflow
    command: desflow worker
    deploy: {replicas: 2}

volumes:
  database:
  storage:
```

```bash title="docs/snippets/server/commands.sh:compose-up"
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
export DATABASE_PASSWORD="$(cat ~/database-password.txt)"
docker compose up --detach
```

To add [secrets](secrets.md#where-they-are-kept) on this server, make a key and export it as `DESFLOW_SECRET_KEYS` before `docker compose up`. Without it everything else works.

The password of the database becomes part of a URL, so use letters and digits only. For more workers, start it with `docker compose up --detach --scale worker=4`. Each worker takes as many runs as the machine has CPU cores, so set `DESFLOW_MAX_RUNS` to a part of them when several workers share one machine.

---

## When a Part Stops

- **Worker stopped:** with Ctrl+C or `docker stop` it stops its runs as [Stop a Run](runs.md#stop-a-run) says, and the queued runs wait for another worker.
- **Worker lost,** such as in a power cut: the server marks its runs as `lost` after 60 seconds, or the worker does when it starts again before that. No run is started a second time, because its sinks may already hold a part of it.
- **Server stopped:** the runs go on, and so do the workers. Schedules wait for the server.
- **Database out of reach:** the active runs go on and write to their own sinks. The pages show them again when the database is back.

A schedule with the overlap rule `skip` or `replace` has one active run at a time. There is one exception: a worker that is cut off from the database for more than 60 seconds may still run a simulation whose run is already `lost`, and the next run of the schedule can start meanwhile. The worker ends that simulation when it reaches the database again.

The first page says **No worker is running** when runs would wait for a worker, and `GET /api/v1/health` with the login gives the number of workers and how many runs they can hold.

---

## Move to a New Version

1. Stop the workers and the server.
2. Back up the database, for example with `pg_dump`, and the storage folder or bucket. The database names files that the storage holds, so back up both while everything is stopped.
3. Start the server of the new version, which brings the database up to date.
4. Start the workers of the same version.

An older version does not open the database after that.
