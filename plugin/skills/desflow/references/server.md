# Running on the server

`desflow serve`, from the `server` extra, runs uploaded simulations from pages at `http://127.0.0.1:8090`, a REST API under `/api/v1` and cron schedules. Use it when several people or programs start runs, when a long run is changed from a page, or when runs start at set times. For one run or a study, use `desflow run`.

1. A single YAML or Python file can have any name. With more files, name the entry file `main.yaml` or `main.py`. A `main.py` defines one `SimulationContext` at module level, opens its own files with `Path(__file__).parent`, and needs no `app.run()`. A Low-level script cannot run on the server.
2. Upload it: `curl -u user:password -X PUT -F "files=@model.yaml" http://127.0.0.1:8090/api/v1/sims/<name>`. Every upload replaces all files and makes a version. Wait until `GET /sims/<name>` gives `parse_status` `ok`: a start before that is answered with `409`.
3. Start a run: `curl -u user:password --json '{"simulation": "<name>", "until": 600}' http://127.0.0.1:8090/api/v1/runs`. The optional `params` holds values by registry path, such as `Shop.resources.packers.current_cap`.
4. Change it with `PATCH /runs/<run_id>/params`, and stop it with `POST /runs/<run_id>/stop`.

To run it from its image, publish the port on `127.0.0.1`, mount a volume at `/data` and set `DESFLOW_PASSWORD`: `docker run -d -p 127.0.0.1:8090:8090 -v desflow:/data -e DESFLOW_PASSWORD=<password> --stop-timeout 90 ghcr.io/jaehyeon-kim/desflow:<version>`. For runs on several machines, start the server with `DESFLOW_EXECUTOR=postgres`, and `desflow worker` on each machine, all with the same `DESFLOW_DATABASE_URL` (PostgreSQL) and `DESFLOW_STORAGE_URI`.

`desflow clean --before 30d` deletes old runs. [Server](https://jaehyeon.me/desflow/latest/server/) covers schedules, settings and every route.
