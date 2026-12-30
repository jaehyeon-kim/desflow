# desflow worker

Runs simulations for a server that keeps its runs in PostgreSQL, on the same machine or another. It takes no option, because it reads the same variables as the server. [Access and Workers](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/index.md) sets it up:

```bash
# Runs until Ctrl+C, which also stops its simulations
desflow worker
```

## Help

```text
Usage: desflow worker [OPTIONS]

  Run simulations for a desflow server, on this machine or another.

  The server only queues the runs when it is started with
  DESFLOW_EXECUTOR=postgres, and each worker takes as many of them as
  DESFLOW_MAX_RUNS allows. A worker needs the same DESFLOW_DATABASE_URL and
  DESFLOW_STORAGE_URI as the server, and the variables that the simulations
  read. Ctrl+C stops its runs and then the worker. Needs the server and postgres
  extras.

Options:
  --help  Show this message and exit.

  Examples:

    # Run simulations for the server whose settings the variables hold

    $ desflow worker
```
