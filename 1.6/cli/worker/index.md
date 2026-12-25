# desflow worker

The help of `desflow worker`, generated from the command's code. [Command Line](https://jaehyeon.me/desflow/latest/cli/#run-the-server) uses this one on the shop, and its [What It Is](https://jaehyeon.me/desflow/latest/cli/#what-it-is) lists every command.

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

    # Run simulations for the server whose settings the variables
    hold

    $ desflow worker
```
