# Server

`desflow serve` runs simulations for you and keeps a record of each run. You upload a simulation once, then start, watch, change and stop its runs from a browser or through a REST API, or put it on a cron schedule. The server needs no other service: it keeps its data in one folder on the machine it runs on. It also runs [from an image](https://jaehyeon.me/desflow/latest/server/docker/index.md), and with PostgreSQL it can leave the runs to [workers](https://jaehyeon.me/desflow/latest/server/workers/index.md) on other machines.

______________________________________________________________________

## When to Use It

`desflow run` is enough for one run that you start and watch in a terminal, and for a study with [replications](https://jaehyeon.me/desflow/latest/user-guide/results/replications/index.md) or [experiments](https://jaehyeon.me/desflow/latest/user-guide/results/experiments/index.md). The server helps when:

- several people, or several programs, start runs of the same simulations;
- a simulation runs for hours or days, and you want to change it from a page while it runs;
- runs start at set times, such as a dataset every night;
- you need to know later which files, values and seed a run used, and who started it;
- an AI agent runs the simulations, or is tested on them.

An orchestrator such as Airflow can run desflow [without the server](https://jaehyeon.me/desflow/latest/integrations/index.md). With the server, its task starts a run through the API and waits for the end, as [Start a Run from a Program](https://jaehyeon.me/desflow/latest/server/runs/#start-a-run-from-a-program) shows.

______________________________________________________________________

## How It Works

By default one process holds the pages, the API, the scheduler and the executor. The diagram shows that each run is a process of its own:

- **Pages and REST API:** both start, change and stop runs and edit schedules, and every detail a page shows is also in an answer of the API. The pages cannot delete a simulation or upload folders below its own, and the API can.
- **Scheduler:** adds a run whenever a schedule is due.
- **Executor:** starts a process for each run and passes changes and stop requests to it. It runs as many at once as the machine has CPU cores, and the others wait in a queue.
- **Run process:** runs one simulation as `desflow run` does, with the simulation's own sinks. An error or an endless loop in one run leaves the others and the server alone.
- **Database and storage:** the simulations with every version, the runs, their logs and the files they wrote. The records of a simulation go to its own sinks. The server stores them only when a sink writes files under the run's [working folder](https://jaehyeon.me/desflow/latest/server/runs/#what-the-server-keeps).

______________________________________________________________________

## Pages

| Page                                                                                                    | What it covers                                                                                              |
| ------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| [First Run](https://jaehyeon.me/desflow/latest/server/first-run/index.md)                               | install the server, upload the shop, and start, change and stop a run                                       |
| [Simulations and Versions](https://jaehyeon.me/desflow/latest/server/simulations-and-versions/index.md) | what a simulation's folder holds, how to upload it, and when it gets a new version                          |
| [Runs](https://jaehyeon.me/desflow/latest/server/runs/index.md)                                         | the values a run starts with, its statuses, live changes, stopping, logs and history, and deleting old runs |
| [Schedules](https://jaehyeon.me/desflow/latest/server/schedules/index.md)                               | cron schedules, with a file for each common use                                                             |
| [Secrets](https://jaehyeon.me/desflow/latest/server/secrets/index.md)                                   | passwords and keys that only some simulations get, encrypted and hidden in the logs                         |
| [AI Agents](https://jaehyeon.me/desflow/latest/server/ai-agents/index.md)                               | let an AI agent find, run and change simulations, within limits that you set                                |
| [Test an AI Agent](https://jaehyeon.me/desflow/latest/server/test-an-agent/index.md)                    | hide a fault in a simulation, and score what an agent finds and mends                                       |
| [Browser UI](https://jaehyeon.me/desflow/latest/server/browser-ui/index.md)                             | what each page shows                                                                                        |
| [Settings and Security](https://jaehyeon.me/desflow/latest/server/settings-and-security/index.md)       | every setting, the login, who may upload code, and the notice when a run fails                              |
| [Docker](https://jaehyeon.me/desflow/latest/server/docker/index.md)                                     | the image, its volume, more Python packages, and a new version                                              |
| [PostgreSQL and Workers](https://jaehyeon.me/desflow/latest/server/workers/index.md)                    | the state in PostgreSQL, runs on several machines, and a Docker Compose file                                |
| [Monitoring](https://jaehyeon.me/desflow/latest/server/monitoring/index.md)                             | the metrics of the server and its runs, a Grafana dashboard, and an alert when a run fails                  |
| [Server API](https://jaehyeon.me/desflow/latest/server/api/index.md)                                    | every route, with its request and its answer                                                                |
