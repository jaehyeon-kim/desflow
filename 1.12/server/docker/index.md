# Docker

The image `ghcr.io/jaehyeon-kim/desflow` holds the server, its workers and every extra of desflow, for linux/amd64 and linux/arm64. Each release has a tag with its version. Start it as one container, or with PostgreSQL and workers from one Docker Compose file. [Choose a Setup](https://jaehyeon.me/desflow/latest/server/#choose-a-setup) says which one you need.

______________________________________________________________________

## Start One Container

Write a password of your own into the file `~/desflow-password.txt`. This then starts the server on port 8090 of this machine, and keeps its data in the volume `desflow`:

```bash
docker run --detach --name desflow --restart unless-stopped \
  --publish 127.0.0.1:8090:8090 \
  --volume desflow:/data \
  --env DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)" \
  --stop-timeout 90 \
  ghcr.io/jaehyeon-kim/desflow:1.12.0
```

- **`--restart`:** the server starts again when the machine does.
- **`--publish`:** with `127.0.0.1` only this machine can reach the server. Without it, every machine of the network can.
- **Who can reach it:** whoever has the login can run code in the container. Before other people use it, follow [Access from Other Machines](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#access-from-other-machines).
- **`--volume`:** `/data` holds the database, the simulations and the files of the runs. A container without a volume loses them when it is removed.
- **`DESFLOW_PASSWORD`:** the server listens on every address of the container, so it does not start with the default password. The user is `user`, unless `DESFLOW_USER` gives another.
- **`--stop-timeout`:** `docker stop` ends the active runs, which can take 60 seconds while their sinks write. Docker waits only 10 seconds by default, and then cuts them off.

Open `http://127.0.0.1:8090`, and go on with [Upload the Shop](https://jaehyeon.me/desflow/latest/server/first-run/#upload-the-shop). Its commands use the default login `user:password`, so put your own password there. The other [settings](https://jaehyeon.me/desflow/latest/server/settings/index.md) are variables too, each with an `--env` of its own.

A folder of the machine in place of the volume, such as `--volume /srv/desflow:/data`, must be writable by the user with the id 1000, because the server does not run as root.

______________________________________________________________________

## Start with Docker Compose

This file starts PostgreSQL, the server and two workers from the image, all on one machine. A worker on another machine cannot join them, because the database has no open port and the storage is a volume of this machine. For that, use a database and a storage that every machine reaches, as [Run Simulations on Workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#run-simulations-on-workers) shows. Save the file as `compose.yaml`:

```yaml
# A server that runs no simulation itself, two workers that do, and their PostgreSQL.
# Put DESFLOW_PASSWORD and DATABASE_PASSWORD into .env, then: docker compose up -d
x-desflow: &desflow
  image: ${DESFLOW_IMAGE:-ghcr.io/jaehyeon-kim/desflow:1.12.0}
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

Write a password for the login into `~/desflow-password.txt` and one for the database into `~/database-password.txt`. Then start everything:

```bash
(umask 077; set -C; cat > .env <<END
DESFLOW_IMAGE=ghcr.io/jaehyeon-kim/desflow:1.12.0
DESFLOW_PASSWORD='$(cat ~/desflow-password.txt)'
DATABASE_PASSWORD='$(cat ~/database-password.txt)'
DESFLOW_SECRET_KEYS='$(docker run --rm ghcr.io/jaehyeon-kim/desflow:1.12.0 desflow serve --new-secret-key)'
END
)
docker compose up --detach
```

Docker Compose reads the file `.env` each time, so the version, the passwords and the key of the [secrets](https://jaehyeon.me/desflow/latest/server/secrets/#storage-and-encryption-key) stay the same in a new terminal. Only you can read it, because of `umask 077`, and `set -C` leaves an `.env` that you have already as it is. Keep a copy of it with the backups.

The password of the database becomes part of a URL, so use letters and digits only. The one of the server may have any character but a single quote. For more workers, start it with `docker compose up --detach --scale worker=4`. Each worker has two runs at a time. To change that, put `DESFLOW_MAX_RUNS` into `.env`: all workers together should have at most as many as the machine has CPU cores.

______________________________________________________________________

## Connect a Simulation to Other Services

A run is a process in the container. `localhost` in a blueprint is therefore the container, not your machine. Put the server in the network of the services it writes to, such as one that Docker Compose made, and use their names in that network:

```bash
docker network connect my-network desflow
```

A blueprint can take the addresses from variables, as in `${KAFKA_BROKERS}`. Give them to the container with `--env`, because a run gets every variable of the server except the server's own settings. A password is better kept as a [secret](https://jaehyeon.me/desflow/latest/server/secrets/index.md), which only the simulations it names get.

______________________________________________________________________

## Add Python Packages

A simulation that imports a package the image does not have needs an image of its own. This one adds scikit-learn:

```dockerfile
FROM ghcr.io/jaehyeon-kim/desflow:1.12.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
RUN uv pip install --python /opt/desflow --no-cache scikit-learn
USER desflow
```

Python files that belong to one simulation need no image. Upload them with it, as [Simulations and Versions](https://jaehyeon.me/desflow/latest/server/simulations-and-versions/index.md) shows.

______________________________________________________________________

## Run a Command in the Container

The container has the `desflow` command with the settings of the server, so this deletes the runs that ended more than 30 days ago:

```bash
docker exec desflow desflow clean --before 30d --yes
```

______________________________________________________________________

To back the server up, or to move to a new version of the image, follow [Backup, Upgrade, Monitoring](https://jaehyeon.me/desflow/latest/server/backup-upgrade-monitoring/index.md).

______________________________________________________________________

## Full Files

Full files

```yaml
# A server that runs no simulation itself, two workers that do, and their PostgreSQL.
# Put DESFLOW_PASSWORD and DATABASE_PASSWORD into .env, then: docker compose up -d
x-desflow: &desflow
  image: ${DESFLOW_IMAGE:-ghcr.io/jaehyeon-kim/desflow:1.12.0}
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

```dockerfile
FROM ghcr.io/jaehyeon-kim/desflow:1.12.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
RUN uv pip install --python /opt/desflow --no-cache scikit-learn
USER desflow
```
