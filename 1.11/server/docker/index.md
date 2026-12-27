# Docker

The image `ghcr.io/jaehyeon-kim/desflow` holds the server, its workers and every extra of desflow, for linux/amd64 and linux/arm64. Each release has a tag with its version.

______________________________________________________________________

## Start the Server

This starts the server on port 8090 of this machine, and keeps its data in the volume `desflow`:

```bash
docker run --detach --name desflow \
  --publish 127.0.0.1:8090:8090 \
  --volume desflow:/data \
  --env DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)" \
  --stop-timeout 90 \
  ghcr.io/jaehyeon-kim/desflow:1.11.0
```

- **`--publish`:** with `127.0.0.1` only this machine can reach the server. Without it, every machine of the network can.
- **`--volume`:** `/data` holds the database, the simulations and the files of the runs. A container without a volume loses them when it is removed.
- **`DESFLOW_PASSWORD`:** the server listens on every address of the container, so it does not start with the default password. The user is `user`, unless `DESFLOW_USER` gives another.
- **`--stop-timeout`:** `docker stop` ends the active runs, which can take 60 seconds while their sinks write. Docker waits only 10 seconds by default, and then cuts them off.

Open `http://127.0.0.1:8090`, and go on with [Upload the Shop](https://jaehyeon.me/desflow/latest/server/first-run/#upload-the-shop). Its commands use the default login `user:password`, so put your own password there. The other [settings](https://jaehyeon.me/desflow/latest/server/settings-and-security/#settings) are variables too, each with an `--env` of its own.

A folder of the machine in place of the volume, such as `--volume /srv/desflow:/data`, must be writable by the user with the id 1000, because the server does not run as root.

______________________________________________________________________

## Run a Command in the Container

The container has the `desflow` command with the settings of the server, so this deletes the runs that ended more than 30 days ago:

```bash
docker exec desflow desflow clean --before 30d --yes
```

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
FROM ghcr.io/jaehyeon-kim/desflow:1.11.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv
RUN uv pip install --python /opt/desflow --no-cache scikit-learn
USER desflow
```

Python files that belong to one simulation need no image. Upload them with it, as [Simulations and Versions](https://jaehyeon.me/desflow/latest/server/simulations-and-versions/index.md) shows.

______________________________________________________________________

## Move to a New Version

An older version does not open the database that a newer one has brought up to date. Stop the container and copy its volume first, so that you can go back. Name the copy after the version it is from, because a volume that exists keeps its old files:

```bash
docker stop desflow
docker run --rm --volume desflow:/data --volume desflow-1.11.0:/copy --user root \
  ghcr.io/jaehyeon-kim/desflow:1.11.0 cp -a /data/. /copy
```

Remove the container with `docker rm desflow`, then start one of the new tag with the same volume. The server brings its database up to date when it starts. To go back, start the old tag with the volume `desflow-1.11.0`.
