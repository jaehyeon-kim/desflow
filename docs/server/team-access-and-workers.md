# Access and Workers

This page opens the server to other machines, and moves its state to PostgreSQL and its runs to workers. A server that is used only on its own machine needs none of this. Read [Access from Other Machines](#access-from-other-machines) before you give anybody else the login.

---

## Access from Other Machines

By default the server listens on `127.0.0.1`, so only its own machine can reach it. To allow other machines, write a password of your own into the file `~/desflow-password.txt`, and listen on all addresses:

```bash title="docs/snippets/server/commands.sh:serve-others"
export DESFLOW_USER=admin
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
desflow serve --host 0.0.0.0
```

The server refuses to listen on another address with the default password, because that one is public. `DESFLOW_ALLOW_DEFAULT_PASSWORD=true` turns this off for a [container](docker.md) whose port is published on `127.0.0.1` only.

**Whoever has the login can run code on that machine.** A `main.py`, and a blueprint that uses `!python`, run as the user that started the server, with its files and its network, and not in a sandbox. It can read the files of the server too, such as the database and the key that opens the [secrets](secrets.md#storage-and-encryption-key). Give the login, and write access to the storage folder, only to people who may do that. An [AI agent](ai-agents.md) that has the login could do the same through the REST API. In a [test](../test-your-systems/test-an-ai-agent.md), it gets a token that opens the tools of that test only.

### Shared Login

The pages and the REST API use the same login. There are no roles and no access tokens. The server records the user name of the login on each run, change, schedule and secret, so the records do not tell apart the people who share it. An upload records its time, but no name.

A browser that logged in keeps a cookie for 14 days. The key that signs it is the file `ui-secret` in the work folder. A new password ends every login made with the old one.

### HTTPS and Single Sign-on

The server speaks HTTP, which sends the password without encryption. Outside a network you trust, put it behind a reverse proxy that adds HTTPS. Set your own password first: with the default one, the server answers only requests to `localhost` and `127.0.0.1`, and not to the name of a proxy.

The same proxy can add single sign-on. It has to do three things:

- log users in, and let through only those who may run code on the machine;
- send the server's own login with each request in the header `Authorization`;
- pass WebSockets on, because the pages keep one open.

The pages and the REST API then ask for no login. A script cannot use single sign-on, so give it the server's own address and login.

---

## State in PostgreSQL

Install the `postgres` extra beside `server`, and name the database when you start the server:

```bash title="docs/snippets/server/commands.sh:serve-postgres"
pip install "desflow[server,postgres]"
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
desflow serve
```

The server is tested with PostgreSQL 18. The user needs the right to create tables in the database, and owning the database gives it. The server makes the database when it is missing and its user may do so. It makes its tables when it starts, and brings them up to date after an upgrade. It copies nothing from an earlier SQLite file. The simulations and the files of the runs stay in the storage folder, which the database does not hold.

A character such as `@`, `/` or `:` in the password needs its percent code in the URL, as in `%40` for `@`. On a network you do not trust, add `?sslmode=require` to the URL, which encrypts the connection.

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
  ghcr.io/jaehyeon-kim/desflow:1.13.0 desflow worker
```

- The `server` extra also reads and writes `s3://`, so a worker needs no other extra for it.
- A worker opens no port. It needs to reach the database, the storage and the services that the simulations write to.
- The workers and the server need the variables and the Python packages that the simulations use. The workers run the simulations, and the server loads each new version once to find its parameters. For [secrets](secrets.md#storage-and-encryption-key), give them all the same `DESFLOW_SECRET_KEYS`.
- Give every machine the same version of desflow. A worker waits until the server has brought the database up to its version, and does not start when a newer version has changed the database.
- Two workers on one machine each need a `DESFLOW_WORK_DIR` of their own. In a copy of a work folder, delete the file `worker-id`, because two workers cannot have the same id.
- Connect to PostgreSQL directly. A pooler in transaction mode, such as PgBouncer's, does not pass on the notifications and locks that the server and the workers use.

---

## Failures and Restarts

- **Worker stopped:** with Ctrl+C or `docker stop` it stops its runs as [Stop a Run](runs.md#stop-a-run) says, and the queued runs wait for another worker.
- **Worker lost,** such as in a power cut: the server marks its runs as `lost` after 60 seconds, or the worker does when it starts again before that. No run is started a second time, because its sinks may already hold a part of it.
- **Server stopped:** the runs go on, and so do the workers. Schedules wait for the server.
- **Machine of the server lost:** start a server on another machine, with the same database, storage and `DESFLOW_SECRET_KEYS`. For about a minute it can refuse with `another desflow server uses this database`, until PostgreSQL has noticed that the first one is gone. A second server cannot wait beside the first, so let your container platform start it again.
- **No workers, one machine with SQLite:** its runs end with it. The next start of the server marks them as `lost`. Should the disk be lost too, start from your last copy of the work folder.
- **Database out of reach:** the active runs go on and write to their own sinks. The pages show them again when the database is back.

A schedule with the overlap rule `skip` or `replace` has one active run at a time. There is one exception: a worker that is cut off from the database for more than 60 seconds may still run a simulation whose run is already `lost`, and the next run of the schedule can start meanwhile. The worker ends that simulation when it reaches the database again.

The first page says **No worker is running** when runs would wait for a worker, and `GET /api/v1/health` with the login gives the number of workers and how many runs they can hold.
