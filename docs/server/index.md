# Server

`desflow serve` runs simulations for you and keeps a record of each run. You upload a simulation once, then start, watch, change and stop its runs from a browser or through a REST API, or put it on a cron schedule. The server needs no other service: it keeps its data in one folder on the machine it runs on. It also runs [from an image](docker.md), and with PostgreSQL it can leave the runs to [workers](workers.md) on other machines.

---

## When to Use It

`desflow run` is enough for one run that you start and watch in a terminal, and for a study with [replications](../user-guide/results/replications.md) or [experiments](../user-guide/results/experiments.md), which the pages of the server do not do. The server helps when:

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
- **Database and storage:** the simulations with every version, the runs, their logs and the files they wrote. The records of a simulation go to its own sinks. The server stores them only when a sink writes files under the run's [working folder](runs.md#what-the-server-keeps).

---

## Pages

Start with [First Run](first-run.md): install the server, upload the shop, and start, change and stop a run.

### Use the Server

What you do with your simulations once the server runs:

| Page | What it covers |
|---|---|
| [Browser UI](browser-ui.md) | what each page shows |
| [Simulations and Versions](simulations-and-versions.md) | what a simulation's folder holds, how to upload it, and when it gets a new version |
| [Runs](runs.md) | the values a run starts with, its statuses, live changes, stopping, logs and history, and deleting old runs |
| [From a Terminal](from-a-terminal.md) | the same work with `desflow remote`, for a terminal or a script |
| [Schedules](schedules.md) | cron schedules, with a file for each common use |
| [Secrets and Passwords](secrets.md) | passwords and keys that only some simulations get, encrypted and hidden in the logs |
| [Let an AI Agent Control Runs](ai-agents.md) | let an AI agent find, run and change simulations, within limits that you set |
| [Test an AI Agent](test-an-agent.md) | hide a fault in a simulation, and score what an agent finds and mends |

For a program, [Server REST API](api.md) has every route, with its request and its answer.

### Set Up the Server

How the server itself is installed, protected and looked after:

| Page | What it covers |
|---|---|
| [Settings and Security](settings-and-security.md) | every setting, the login, who may upload code, and the notice when a run fails |
| [Docker](docker.md) | the image, its volume, more Python packages, and a new version |
| [Database, Workers and Backup](workers.md) | SQLite and how to back it up, PostgreSQL, runs on several machines, a Docker Compose file, and a new version |
| [Monitoring with Grafana](monitoring.md) | the metrics of the server and its runs, a Grafana dashboard, and an alert when a run fails |
