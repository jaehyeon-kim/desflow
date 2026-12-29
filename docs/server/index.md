# Server

`desflow serve` is a server that runs simulations and keeps a record of each run. You upload a simulation once, then start, watch, change and stop its runs from a browser or through a REST API, or put it on a cron schedule. The server needs no other service: it keeps its data in one folder on the machine it runs on. It also runs [from an image](docker.md), and with PostgreSQL it can leave the runs to [workers](team-access-and-workers.md) on other machines.

---

## When to Use It

`desflow run` is enough for one run that you start and watch in a terminal, and for a study with [replications](../run-a-study/repeat-the-run/number-of-runs-and-warm-up.md) or [experiments](../run-a-study/compare-designs/run-experiments.md), which the pages of the server do not do. Use the server when:

- several people, or several programs, start runs of the same simulations;
- a simulation runs for hours or days, and you want to change it from a page while it runs;
- runs start at set times, such as a dataset every night;
- you need to know later which files, values and seed a run used, and who started it;
- an AI agent runs the simulations, or is tested on them.

An orchestrator such as Airflow can run desflow [without the server](../integrations/index.md). With the server, its task starts a run through the API and waits for the end, as [Start a Run from a Program](runs.md#start-a-run-from-a-program) shows.

---

## How It Works

By default one process holds the pages, the API, the scheduler and the executor. The diagram shows that each run is a process of its own:

![The pages, the REST API and the scheduler of desflow serve pass runs to the executor, which starts one process for each run and keeps versions, runs, logs and files; each run writes to its own sinks](../assets/diagrams/server-overview.png)

- **Pages and REST API:** both start, change and stop runs and edit schedules, and every detail a page shows is also in an answer of the API. The pages cannot delete a simulation or upload folders below its own, and the API can.
- **Scheduler:** adds a run whenever a schedule is due.
- **Executor:** starts a process for each run and passes changes and stop requests to it. It runs as many at once as the machine has CPU cores, and the others wait in a queue.
- **Run process:** runs one simulation as `desflow run` does, with the simulation's own sinks. An error or an endless loop in one run leaves the others and the server alone.
- **Database and storage:** the simulations with every version, the runs, their logs and the files they wrote. The records of a simulation go to its own sinks. The server stores them only when a sink writes files under the run's [working folder](runs.md#stored-run-data).

---

## Choose a Setup

The server keeps its simulations, runs and schedules in a database. By default this is SQLite, a file that needs no set-up. With PostgreSQL, the server can leave the simulations to workers, processes on the same machine or on others. Workers need PostgreSQL, and PostgreSQL does not need workers:

| Setup | Settings | Use it when |
|---|---|---|
| SQLite, the default | none | one machine has enough CPU cores and memory for the runs |
| PostgreSQL | `DESFLOW_DATABASE_URL` | you already run and back up a PostgreSQL, and want the state of the server in it |
| PostgreSQL and workers | also `DESFLOW_EXECUTOR=postgres` and `DESFLOW_STORAGE_URI` | the runs need more than one machine, or must go on while the server is started again |

**Size of the machine,** measured on a laptop:

| What | CPU | Memory | Disk |
|---|---|---|---|
| The server without a run | almost none | 230 MB | less than 1 MB |
| A run with 100,000 records into a JSONL file | one core for 2 seconds | 240 MB | 24 MB |
| A run with 540,000 records into a JSONL file | one core for 8 seconds | 590 MB | 120 MB |
| A run with 1,080,000 records into a JSONL file | one core for 16 seconds | 970 MB | 240 MB |
| A run with 2,160,000 records into a JSONL file | one core for 31 seconds | 970 MB | 480 MB |

Each run is a process of its own and uses one core. The server runs as many at the same time as there are cores, or as many as `DESFLOW_MAX_RUNS` says. The model makes records faster than the file takes them, so they wait in memory, up to a limit. That is why the memory stops growing at about 1 GB. So a machine with 4 cores and 4 GB has room for four runs of up to 500,000 records each. Plan 1 GB for each longer run.

---

## Pages

Start with [First Run](first-run.md): install the server, upload the shop, and start, change and stop a run.

### Simulations and Runs

What the server keeps and runs:

| Page | What it covers |
|---|---|
| [Simulations and Versions](simulations-and-versions.md) | what a simulation's folder holds, how to upload it, and when it gets a new version |
| [Runs](runs.md) | the values a run starts with, its statuses, live changes, stopping, logs and history, and deleting old runs |
| [Schedules](schedules.md) | cron schedules, with a file for each common use |
| [Secrets and Passwords](secrets.md) | passwords and keys that only some simulations get, encrypted and hidden in the logs |

### Interfaces

Four ways to work with the same simulations and runs:

| Page | What it covers |
|---|---|
| [Browser UI](browser-ui.md) | what each page shows, and how to [play a run](browser-ui.md#play-a-run) as an animation |
| [From a Terminal](from-a-terminal.md) | the same work with `desflow remote`, for a terminal or a script |
| [AI Agent Control](ai-agents.md) | the MCP tools with which an AI agent finds, runs and changes simulations, and their limits |
| [Server REST API](api.md) | every route for a program, with its request and its answer |

To score an AI agent on a hidden fault, or to train one, see [AI Agent Tests](../test-your-systems/test-an-ai-agent.md) and [AI Agent Training](../test-your-systems/openenv-environment.md) under Test Your Systems.

### Setup and Operation

Install the server for a team, and keep it running:

| Page | What it covers |
|---|---|
| [Docker](docker.md) | one container, or the server with PostgreSQL and workers from a Docker Compose file, and more Python packages |
| [Access and Workers](team-access-and-workers.md) | the login, HTTPS and single sign-on, who can run code, PostgreSQL, and runs on several machines |
| [Backup, Upgrade, Monitoring](backup-upgrade-monitoring.md) | how to back up and restore, a new version, the health check, a notice when a run fails, and Grafana |
| [Settings](settings.md) | every variable of the server |
