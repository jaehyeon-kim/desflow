# Database, Workers and Backup

The server keeps its simulations, runs and schedules in a database. By default this is SQLite, a file that needs no set-up, and it is enough for one machine. The server can use PostgreSQL instead, and then it can leave the simulations to workers, processes on the same machine or on others. Workers need PostgreSQL, and PostgreSQL does not need workers.

---

## Choose a Setup

| Setup | Settings | Use it when |
|---|---|---|
| SQLite, the default | none | one machine has enough CPU cores and memory for the runs |
| PostgreSQL | `DESFLOW_DATABASE_URL` | you already run and back up a PostgreSQL, and want the state of the server in it |
| PostgreSQL and workers | also `DESFLOW_EXECUTOR=postgres` and `DESFLOW_STORAGE_URI` | the runs need more than one machine, or must go on while the server is started again |

**How big must the machine be?** We measured this on a laptop:

| What | CPU | Memory | Disk |
|---|---|---|---|
| The server without a run | almost none | 230 MB | less than 1 MB |
| A run with 100,000 records into a JSONL file | one core for 2 seconds | 240 MB | 24 MB |
| A run with 540,000 records into a JSONL file | one core for 8 seconds | 590 MB | 120 MB |
| A run with 1,080,000 records into a JSONL file | one core for 16 seconds | 970 MB | 240 MB |
| A run with 2,160,000 records into a JSONL file | one core for 31 seconds | 970 MB | 480 MB |

Each run is a process of its own and uses one core. The server runs as many at the same time as there are cores, or as many as `DESFLOW_MAX_RUNS` says. The model makes records faster than the file takes them, so they wait in memory, up to a limit. That is why the memory stops growing at about 1 GB. So a machine with 4 cores and 4 GB has room for four runs of up to 500,000 records each. Plan 1 GB for each longer run.

---

## Keep the State in SQLite

`desflow serve` makes the database at its first start. Everything the server keeps is in its work folder, `~/.desflow`, or `/data` in the [image](docker.md):

| In the work folder | What it holds |
|---|---|
| `desflow.db` | the versions, the runs with their logs and changes, the schedules and the encrypted secrets |
| `storage` | the files of the simulations, and the files that the runs wrote |
| `secret.key` | the key that opens the [secrets](secrets.md#where-they-are-kept) |

To back it up, stop the server and copy the whole folder. Stopping it also [stops the runs](runs.md#stop-a-run) that are active, so choose a quiet moment. While the server runs, its last changes can be in files beside `desflow.db`, so a copy of that file alone can miss them.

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

The page is tested with PostgreSQL 18. The user needs the right to create tables in the database, and owning the database gives it. The server makes the database when it is missing and its user may do so. It makes its tables when it starts, and brings them up to date after an upgrade. It copies nothing from an earlier SQLite file. The simulations and the files of the runs stay in the storage folder, which the database does not hold.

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

The same worker as a container takes these variables from your shell:

```bash title="docs/snippets/server/commands.sh:docker-worker"
docker run --detach --restart unless-stopped --stop-timeout 90 \
  --env DESFLOW_DATABASE_URL --env DESFLOW_STORAGE_URI --env DESFLOW_SECRET_KEYS \
  ghcr.io/jaehyeon-kim/desflow:1.11.0 desflow worker
```

- The `server` extra also reads and writes `s3://`, so a worker needs no other extra for it.
- A worker opens no port. It needs to reach the database, the storage and the services that the simulations write to.
- The workers and the server need the variables and the Python packages that the simulations use. The workers run the simulations, and the server loads each new version once to find its parameters. For [secrets](secrets.md#where-they-are-kept), give them all the same `DESFLOW_SECRET_KEYS`.
- Give every machine the same version of desflow. A worker waits until the server has brought the database up to its version, and does not start when a newer version has changed the database.
- Two workers on one machine each need a `DESFLOW_WORK_DIR` of their own.
- Connect to PostgreSQL directly. A pooler in transaction mode, such as PgBouncer's, does not pass on the notifications and locks that the server and the workers use.

---

## Start All of It with Docker Compose

This file starts PostgreSQL, the server and two workers from the [image](docker.md), all on one machine. A worker on another machine cannot join them, because the database has no open port and the storage is a volume of this machine. For that, use a database and a storage that every machine reaches, as [Run Simulations on Workers](#run-simulations-on-workers) shows. Save the file as `compose.yaml`:

```yaml title="docs/snippets/server/compose.yaml"
# A server that runs no simulation itself, two workers that do, and their PostgreSQL.
# Put DESFLOW_PASSWORD and DATABASE_PASSWORD into .env, then: docker compose up -d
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
    restart: unless-stopped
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
    environment:
      <<: *settings
      # For each worker. Without it, each takes as many as the machine has cores
      DESFLOW_MAX_RUNS: ${DESFLOW_MAX_RUNS:-2}
    deploy: {replicas: 2}

volumes:
  database:
  storage:
```

```bash title="docs/snippets/server/commands.sh:compose-up"
(umask 077; cat > .env <<END
DESFLOW_IMAGE=ghcr.io/jaehyeon-kim/desflow:1.11.0
DESFLOW_PASSWORD='$(cat ~/desflow-password.txt)'
DATABASE_PASSWORD='$(cat ~/database-password.txt)'
DESFLOW_SECRET_KEYS='$(docker run --rm ghcr.io/jaehyeon-kim/desflow:1.11.0 desflow serve --new-secret-key)'
END
)
docker compose up --detach
```

Docker Compose reads the file `.env` each time, so the version, the passwords and the key of the [secrets](secrets.md#where-they-are-kept) stay the same in a new terminal. Only you can read it, because of `umask 077`. Keep a copy of it with the backups.

The password of the database becomes part of a URL, so use letters and digits only. For more workers, start it with `docker compose up --detach --scale worker=4`. Each worker has two runs at a time. To change that, put `DESFLOW_MAX_RUNS` into `.env`: all workers together should have at most as many as the machine has CPU cores.

---

## When a Part Stops

- **Worker stopped:** with Ctrl+C or `docker stop` it stops its runs as [Stop a Run](runs.md#stop-a-run) says, and the queued runs wait for another worker.
- **Worker lost,** such as in a power cut: the server marks its runs as `lost` after 60 seconds, or the worker does when it starts again before that. No run is started a second time, because its sinks may already hold a part of it.
- **Server stopped:** the runs go on, and so do the workers. Schedules wait for the server.
- **Machine of the server lost:** start a server on another machine, with the same database, storage and `DESFLOW_SECRET_KEYS`. For about a minute it can refuse with `another desflow server uses this database`, until PostgreSQL has noticed that the first one is gone. A second server cannot wait beside the first, so let your container platform start it again.
- **No workers, one machine with SQLite:** its runs end with it. The next start of the server marks them as `lost`. Should the disk be lost too, start from your last copy of the work folder.
- **Database out of reach:** the active runs go on and write to their own sinks. The pages show them again when the database is back.

A schedule with the overlap rule `skip` or `replace` has one active run at a time. There is one exception: a worker that is cut off from the database for more than 60 seconds may still run a simulation whose run is already `lost`, and the next run of the schedule can start meanwhile. The worker ends that simulation when it reaches the database again.

The first page says **No worker is running** when runs would wait for a worker, and `GET /api/v1/health` with the login gives the number of workers and how many runs they can hold.

---

## Move to a New Version

You can go from any version to a newer one directly. The steps depend on how you installed the server.

**Installed with uv or pip, with SQLite:** stop the server with Ctrl+C, copy its folder and upgrade. When you have set `DESFLOW_WORK_DIR`, copy that folder instead, and also what `DESFLOW_DATABASE_URL` and `DESFLOW_STORAGE_URI` name:

```bash title="docs/snippets/server/commands.sh:serve-upgrade"
cp -R ~/.desflow ~/desflow-copy
uv tool upgrade desflow
desflow serve
```

With pip, the second line is `pip install --upgrade desflow`. To go back, install the old version, such as `uv tool install "desflow[server]==1.5.0"`, and put the copy in the place of `~/.desflow`.

**One container with SQLite:** follow the steps on [Docker](docker.md#move-to-a-new-version).

**PostgreSQL and workers:**

1. Stop the workers and the server. PostgreSQL goes on, because the backup reads from it.
2. Back up three things: the database, the storage folder or bucket, and the key in `DESFLOW_SECRET_KEYS`. Without the key, the secrets in the backup cannot be read.
3. Start the server of the new version, which brings the database up to date.
4. Start the workers of the same version.

In Docker Compose, everybody then has to log in again, because the key that signs the logins of browsers is in the old container.

With the Compose file above, and the version you want in place of `NEW`:

```bash title="docs/snippets/server/commands.sh:compose-upgrade"
docker compose stop server worker
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --create --file - --directory /data storage > storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:NEW/' .env
docker compose up --detach
```

**To go back,** restore the backup first, because an older version does not open the database after that. These commands delete the database and the storage of the new version, with everything that was added since the backup:

```bash title="docs/snippets/server/commands.sh:compose-back"
docker compose stop server worker
docker compose exec -T postgres dropdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres createdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint rm server -rf /data/storage
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:OLD/' .env
docker compose up --detach
```

**For a backup every night,** nothing has to stop. Dump the database first and copy the storage after it:

```bash title="docs/snippets/server/commands.sh:compose-backup"
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose exec -T server tar --create --file - --directory /data storage > storage.tar
```

The dump then names only files that the copy holds, because the server writes a file before the database names it. A run that is active at that moment is `lost` in the restored copy. Keep the two files and `.env` on another machine. **With a database and a bucket of your own** the order is the same: first the backup of the database, then the copy of the bucket.

**To restore on a new machine,** put `compose.yaml`, `.env`, `desflow.dump` and `storage.tar` in one folder there. These commands need a machine that has no volumes of this stack yet:

```bash title="docs/snippets/server/commands.sh:compose-restore"
docker compose up --detach --wait postgres
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
docker compose up --detach
```
