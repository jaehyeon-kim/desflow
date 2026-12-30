# Running on the server

`desflow serve`, from the `server` extra, runs uploaded simulations from pages at `http://127.0.0.1:8090`, a REST API under `/api/v1` and cron schedules. Use it when several people or programs start runs, when a long run is changed from a page, or when runs start at set times. For one run or a study, use `desflow run`.

1. A single YAML or Python file can have any name. With more files, name the entry file `main.yaml` or `main.py`. A `main.py` defines one `SimulationContext` at module level, opens its own files with `Path(__file__).parent`, and needs no `app.run()`. A Low-level model runs there too: `app = SimulationContext(...).add_low_level(model)`, where `model(env, sampler)` registers the parameters and starts the processes.
2. Upload it: `curl -u user:password -X PUT -F "files=@model.yaml" http://127.0.0.1:8090/api/v1/sims/<name>`. Every upload replaces all files and makes a version. Wait until `GET /sims/<name>` gives `parse_status` `ok`: a start before that is answered with `409`.
3. Start a run: `curl -u user:password --json '{"simulation": "<name>", "until": 600}' http://127.0.0.1:8090/api/v1/runs`. The optional `params` holds values by registry path, such as `Shop.resources.packers.current_cap`.
4. Change it with `PATCH /runs/<run_id>/params`, and stop it with `POST /runs/<run_id>/stop`.

To run it from its image, publish the port on `127.0.0.1`, mount a volume at `/data` and set `DESFLOW_PASSWORD`: `docker run -d -p 127.0.0.1:8090:8090 -v desflow:/data -e DESFLOW_PASSWORD=<password> --stop-timeout 90 ghcr.io/jaehyeon-kim/desflow:<version>`. For runs on several machines, start the server with `DESFLOW_EXECUTOR=postgres`, and `desflow worker` on each machine, all with the same `DESFLOW_DATABASE_URL` (PostgreSQL) and `DESFLOW_STORAGE_URI`.

A password goes into a secret, never into an uploaded file. Read it in the blueprint as `${NAME}`, and add it with `curl -u user:password -X PUT --json @secret.json http://127.0.0.1:8090/api/v1/secrets/<NAME>`, where the file holds `{"value": "...", "simulations": ["<name>"]}`. Only the runs of those simulations get it, and their logs show `***`. No route gives a value back. With PostgreSQL the server needs `DESFLOW_SECRET_KEYS`, which `desflow serve --new-secret-key` prints.

## AI agents on the server

With the `mcp` extra, `/mcp` gives an agent tools that find, start and change simulations, behind the server's login. It changes only the paths that the blueprint lists:

```yaml
pattern:
  description: Orders arrive at a shop and wait for a packer.
  tags: [shop]
  adjustable:
    Shop.resources.packers.current_cap: {min: 1, max: 8, max_step: 2}
```

To test an agent, let the server plant a fault that the agent does not see:

```yaml
evaluation:
  task: Orders have become slow. Say what is wrong, when it began, and fix it.
  until: 8 h
  no_fault: 0.2
  faults:
    fewer_packers:
      steps: [{path: Shop.resources.packers.current_cap, value: 1}]
      at: {gen: uniform, low: 1 h, high: 4 h}
  goal: {measure: tasks.pack_order.wait_mean, max: 60}
```

- Start a test: `curl -u user:password --json '{"simulation": "<name>", "seed": 1}' http://127.0.0.1:8090/api/v1/evaluations`. The answer is `{"evaluation_id": "...", "seed": 1, "path": "/evaluations/<evaluation_id>/mcp", "token": "...", "warning": null}`. Give the agent only the address with this `path`, and the header `Authorization: Bearer <token>`. Never give it the server's login, which shows the fault.
- Read the result: `GET /api/v1/evaluations/<evaluation_id>` gives `status` (`waiting to start`, `open`, `answered`, `expired` or `void`), `fault`, `answer`, `score` and `parts`. Code works out the score from the planted fault, and no language model judges it. A wrong fault scores 0. Otherwise the score is the mean of the parts that apply, each 0 or 1: `fault` (named right, or `none`), `began_at` (within 10% of the length of the simulation) and `goal` (met in the rest of the run after the answer).
- One test says little, so run it with many seeds: the seed decides the fault and its time.
- Explain a test to the user with these facts: the agent gets the address and the token and never the login, the simulation stands still between the agent's calls, so a slow agent loses no simulated time, code scores the answer against the planted fault and no language model does, and one seed is not enough.
- A fault can hold several `steps`. `at` draws the time between `low` and `high`, and `low: 0` allows a fault from the start. The `task` must not name the possible faults: `get_task` gives their names.
- The simulation stands still between calls. The agent calls `advance` to let it run on, and `submit_answer` once.
- Wrong: a `scenario` that plants the fault, which the agent's operator must score by hand, or a language model as the judge. A path of `faults` in a sink cannot be a fault here, because the agent sees the records before delivery.

`desflow clean --before 30d` deletes old runs. [Server](https://jaehyeon.me/desflow/latest/server/) covers schedules, settings and every route.
