# desflow serve

Starts the server, which runs simulations from a browser, a REST API or a schedule. It needs the `server` extra: `uv tool install "desflow[server]"`, or `pip install "desflow[server]"`. It runs a simulation in any of the three forms, saved as [`main.yaml` or `main.py`](https://jaehyeon.me/desflow/latest/server/simulations-and-versions/#folder-contents). [First Run](https://jaehyeon.me/desflow/latest/server/first-run/index.md) shows how to use it:

```bash
# Runs until Ctrl+C, so start it in a terminal of its own
desflow serve --host 127.0.0.1 --port 8090
```

`--new-secret-key` prints a key and starts nothing. A server with PostgreSQL encrypts its [secrets](https://jaehyeon.me/desflow/latest/server/secrets/#storage-and-encryption-key) with it:

```bash
# Only you can read the file, and a key that is there already is kept
(umask 077; set -C; desflow serve --new-secret-key > ~/desflow-secret-key.txt)
```

## Help

```text
Usage: desflow serve [OPTIONS]

  Run the simulation server, with its pages and its REST API.

  Upload a simulation, then start, change, follow and stop its runs, or put it
  on a schedule. The server keeps its data in ~/.desflow, or in
  DESFLOW_WORK_DIR, and reads its other settings from DESFLOW_* environment
  variables. Needs the server extra.

Options:
  --host <str>      The address to listen on.  [default: 127.0.0.1]
  --port <int>      The port to listen on.  [default: 8090]
  --new-secret-key  Print a new key for DESFLOW_SECRET_KEYS, and stop.
  --help            Show this message and exit.

  Examples:

    # Serve on this machine only, with the login user and password

    $ desflow serve

    # Serve other machines, once DESFLOW_PASSWORD holds a password of your own

    $ desflow serve --host 0.0.0.0
```
