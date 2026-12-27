# desflow serve

Starts the server, which runs simulations from a browser, a REST API or a schedule. It needs the `server` extra: `uv tool install "desflow[server]"`, or `pip install "desflow[server]"`. It runs a blueprint or a builder file, saved as [`main.yaml` or `main.py`](../server/simulations-and-versions.md#what-a-folder-holds), but not a low-level script. [First Run](../server/first-run.md) shows how to use it:

```bash
# Runs until Ctrl+C, so start it in a terminal of its own
desflow serve --host 127.0.0.1 --port 8090
```

`--new-secret-key` prints a key and starts nothing. A server with PostgreSQL encrypts its [secrets](../server/secrets.md#where-they-are-kept) with it:

```bash
# Only you can read the file, and a key that is there already is kept
(umask 077; set -C; desflow serve --new-secret-key > ~/desflow-secret-key.txt)
```

## Help

<!-- help: desflow serve -->
