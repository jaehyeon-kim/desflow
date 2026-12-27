# Docker

The image `ghcr.io/jaehyeon-kim/desflow` holds the server, its workers and every extra of desflow, for linux/amd64 and linux/arm64. Each release has a tag with its version. To start the server with PostgreSQL and workers, use the [Docker Compose file](workers.md#start-all-of-it-with-docker-compose).

---

## Start the Server

This starts the server on port 8090 of this machine, and keeps its data in the volume `desflow`:

```bash title="docs/snippets/server/commands.sh:docker-run"
docker run --detach --name desflow --restart unless-stopped \
  --publish 127.0.0.1:8090:8090 \
  --volume desflow:/data \
  --env DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)" \
  --stop-timeout 90 \
  ghcr.io/jaehyeon-kim/desflow:1.11.0
```

- **`--restart`:** the server starts again when the machine does.
- **`--publish`:** with `127.0.0.1` only this machine can reach the server. Without it, every machine of the network can.
- **Who can reach it:** whoever has the login can [run code](settings-and-security.md#who-can-upload-can-run-code) in the container. The server speaks HTTP only, so [put a proxy with HTTPS](settings-and-security.md#serve-other-machines) in front of it before other machines use it.
- **`--volume`:** `/data` holds the database, the simulations and the files of the runs. A container without a volume loses them when it is removed.
- **`DESFLOW_PASSWORD`:** the server listens on every address of the container, so it does not start with the default password. The user is `user`, unless `DESFLOW_USER` gives another.
- **`--stop-timeout`:** `docker stop` ends the active runs, which can take 60 seconds while their sinks write. Docker waits only 10 seconds by default, and then cuts them off.

Open `http://127.0.0.1:8090`, and go on with [Upload the Shop](first-run.md#upload-the-shop). Its commands use the default login `user:password`, so put your own password there. The other [settings](settings-and-security.md#settings) are variables too, each with an `--env` of its own.

A folder of the machine in place of the volume, such as `--volume /srv/desflow:/data`, must be writable by the user with the id 1000, because the server does not run as root.

---

## Run a Command in the Container

The container has the `desflow` command with the settings of the server, so this deletes the runs that ended more than 30 days ago:

```bash title="docs/snippets/server/commands.sh:docker-clean"
docker exec desflow desflow clean --before 30d --yes
```

---

## Connect a Simulation to Other Services

A run is a process in the container. `localhost` in a blueprint is therefore the container, not your machine. Put the server in the network of the services it writes to, such as one that Docker Compose made, and use their names in that network:

```bash title="docs/snippets/server/commands.sh:docker-network"
docker network connect my-network desflow
```

A blueprint can take the addresses from variables, as in `${KAFKA_BROKERS}`. Give them to the container with `--env`, because a run gets every variable of the server except the server's own settings. A password is better kept as a [secret](secrets.md), which only the simulations it names get.

---

## Add Python Packages

A simulation that imports a package the image does not have needs an image of its own. This one adds scikit-learn:

```dockerfile title="docs/snippets/server/Dockerfile"
FROM ghcr.io/jaehyeon-kim/desflow:1.11.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
RUN uv pip install --python /opt/desflow --no-cache scikit-learn
USER desflow
```

Python files that belong to one simulation need no image. Upload them with it, as [Simulations and Versions](simulations-and-versions.md) shows.

---

## Move to a New Version

An older version does not open the database that a newer one has brought up to date. Stop the container and copy its volume first, so that you can go back. Name the copy after the version it is from, because a volume that exists keeps its old files:

```bash title="docs/snippets/server/commands.sh:docker-copy"
docker stop desflow
docker run --rm --volume desflow:/data --volume desflow-1.11.0:/copy --user root \
  ghcr.io/jaehyeon-kim/desflow:1.11.0 cp -a /data/. /copy
```

Remove the container with `docker rm desflow`, then start one of the new tag with the same volume. With PostgreSQL and workers, follow [the steps for them](workers.md#move-to-a-new-version) instead. The server brings its database up to date when it starts. To go back, start the old tag with the volume `desflow-1.11.0`. The server changes that volume from then on, so copy it once more if you want to keep the backup.
