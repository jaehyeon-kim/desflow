# desflow serve

The help of `desflow serve`, generated from the command's code. [Command Line](https://jaehyeon.me/desflow/latest/cli/#run-the-server) uses this one on the shop, and its [What It Is](https://jaehyeon.me/desflow/latest/cli/#what-it-is) lists every command.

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

    # Serve other machines, once DESFLOW_PASSWORD holds a password of your
    own

    $ desflow serve --host 0.0.0.0
```
