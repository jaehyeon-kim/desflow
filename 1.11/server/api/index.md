# Server API

Every route of the [server](https://jaehyeon.me/desflow/latest/server/index.md), generated from its code. The paths below follow `/api/v1`, so the first one is `http://127.0.0.1:8090/api/v1/health` on a server with the default settings.

- **Login:** HTTP Basic, with the user and the password of the server. Only `GET /health` answers without it.
- **Bodies:** JSON, except the files of an upload. A field that the server does not know is refused.
- **Times:** ISO 8601, in UTC.
- **Errors:** `{"detail": "..."}` with the status `401` without the login, `403` for a change sent from a page of another web site, `404` for something that does not exist, `409` when the state does not allow the request, such as a stop of a run that has ended, and `422` for a wrong value.
- **Changes:** a 1.x release adds routes and fields and removes none, as the [Compatibility Policy](https://jaehyeon.me/desflow/latest/about/compatibility/index.md) says. Ignore a field you do not know.

A running server shows the same routes at `/api/v1/docs`, where you can try them, and gives the OpenAPI document at `/api/v1/openapi.json`.

______________________________________________________________________

## Health

### GET /health

Whether the server works. The status is 503 when a part of it does not. Without a login the answer holds only `status`.

**Answer:** `200`, object.

______________________________________________________________________

## Simulations

### GET /sims

Every simulation, and the folders in the storage that are none.

| Parameter         | Type    | Default |
| ----------------- | ------- | ------- |
| `include_deleted` | boolean | `false` |

**Answer:** `200`, [SimulationList](#simulationlist).

### GET /sims/{name}

A simulation with its current version, or the one asked for.

| Parameter | Type           | Default  |
| --------- | -------------- | -------- |
| `name`    | string         | required |
| `version` | string or null |          |

**Answer:** `200`, [SimulationDetail](#simulationdetail).

### PUT /sims/{name}

Replaces a simulation's files, or makes the simulation. Each file's name is its path in the folder, and one is `main.yaml` or `main.py`. A single YAML or Python file can have any name, and is stored under that one. The version is then read; ask for the simulation until its `parse_status` is no longer `pending`.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `name`    | string | required |

**Request:** `multipart/form-data`, with each file as `files`.

**Answer:** `202`, [Uploaded](#uploaded).

### DELETE /sims/{name}

Deletes a simulation's files and disables its schedules. Its runs stay.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `name`    | string | required |

**Answer:** `204`, with no body.

### GET /sims/{name}/graph

The graph of a version, with the fields of `desflow explain --json`, and a `summary` of its estimates in a sentence. Its reasons leave out the advice to run the command with `--verify`.

| Parameter | Type           | Default  |
| --------- | -------------- | -------- |
| `name`    | string         | required |
| `version` | string or null |          |

**Answer:** `200`, object.

### GET /sims/{name}/files/{path}

The text of one file of a version.

| Parameter | Type           | Default  |
| --------- | -------------- | -------- |
| `name`    | string         | required |
| `path`    | string         | required |
| `version` | string or null |          |

**Answer:** `200`, `text/plain`.

### POST /sims/examples/packers

Adds the example simulation `packers`, to try the server with. The status is 409 when there is a simulation with that name.

**Answer:** `202`, [Uploaded](#uploaded).

______________________________________________________________________

## Runs

### POST /runs

Starts a run. A `request_key` that was used before gives the run it started, with the status 200, so a caller can safely send its request again.

**Request:** [RunRequest](#runrequest).

**Answer:** `201`, [RunStarted](#runstarted).

### GET /runs

Runs, newest first. `status` is one status or several, such as `failed,lost`, and `active` stands for every one of a run that has not ended. `ended_after` leaves out the runs that ended before it or have not ended, and `before` is the last run of the page before.

| Parameter     | Type              | Default |
| ------------- | ----------------- | ------- |
| `simulation`  | string or null    |         |
| `status`      | string or null    |         |
| `schedule_id` | integer or null   |         |
| `ended_after` | time or null      |         |
| `limit`       | integer, 1 to 500 | `50`    |
| `before`      | string or null    |         |

**Answer:** `200`, a list of [RunSummary](#runsummary).

### GET /runs/{run_id}

Everything about a run, with its current values while it is active.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `run_id`  | string | required |

**Answer:** `200`, [RunDetail](#rundetail).

### POST /runs/{run_id}/stop

Stops a run once its sinks have written their records, or cancels one that is still queued. The status is 202 while the run stops, and 200 for a cancelled one.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `run_id`  | string | required |

**Answer:** `200`, [RunStatus](#runstatus).

### PATCH /runs/{run_id}/params

Changes parameters of a run while it runs. The status is 202 when the run has not answered for each value in time.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `run_id`  | string | required |

**Request:** [ParamsRequest](#paramsrequest).

**Answer:** `200`, [ParamsResult](#paramsresult).

### GET /runs/{run_id}/changes

The parameter changes a run applied, oldest first.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `run_id`  | string | required |

**Answer:** `200`, a list of [ParamChange](#paramchange).

### GET /runs/{run_id}/graph

The model as a graph, each part with its present parameters, readings and state, during the run and after it.

| Parameter | Type   | Default  |
| --------- | ------ | -------- |
| `run_id`  | string | required |

**Answer:** `200`, [RunGraph](#rungraph).

### GET /runs/{run_id}/telemetry

The telemetry over the whole run, shortened, during the run and after it.

| Parameter | Type                     | Default  |
| --------- | ------------------------ | -------- |
| `run_id`  | string                   | required |
| `path_id` | a list of string or null |          |
| `format`  | `json` or `csv`          | `json`   |

**Answer:** `200`, [TelemetryHistory](#telemetryhistory).

### GET /runs/{run_id}/records

The newest records the server holds of a run, which are a sample: the run's sinks have them all.

| Parameter | Type               | Default                 |
| --------- | ------------------ | ----------------------- |
| `run_id`  | string             | required                |
| `types`   | string             | `event,telemetry,label` |
| `limit`   | integer, 1 or more | `5000`                  |
| `format`  | `json` or `csv`    | `json`                  |

**Answer:** `200`, a list of [LiveRecord](#liverecord).

### GET /runs/{run_id}/log

The last lines of what the run printed and logged.

| Parameter | Type               | Default  |
| --------- | ------------------ | -------- |
| `run_id`  | string             | required |
| `tail`    | integer, 1 or more | `200`    |

**Answer:** `200`, `text/plain`.

### GET /runs/{run_id}/stream

A run's records, changes and statuses as server-sent events, from the oldest the server holds or from the one after `Last-Event-ID`. It ends with the run.

| Parameter       | Type                      | Default                               |
| --------------- | ------------------------- | ------------------------------------- |
| `run_id`        | string                    | required                              |
| `types`         | string                    | `event,telemetry,label,change,status` |
| `last-event-id` | integer or null, a header |                                       |

**Answer:** `200`, `text/event-stream`.

______________________________________________________________________

## Schedules

### GET /schedules

Every schedule by name, with its next due time and its last run.

**Answer:** `200`, a list of [ScheduleDetail](#scheduledetail).

### POST /schedules

Adds a schedule, which starts runs at the times its cron expression names.

**Request:** [ScheduleRequest](#schedulerequest).

**Answer:** `201`, [ScheduleDetail](#scheduledetail).

### GET /schedules/{schedule_id}

One schedule.

| Parameter     | Type    | Default  |
| ------------- | ------- | -------- |
| `schedule_id` | integer | required |

**Answer:** `200`, [ScheduleDetail](#scheduledetail).

### PATCH /schedules/{schedule_id}

Changes the given fields of a schedule. When it is enabled, or its `cron` or `timezone` changes, its next due time is found from now, so enabling a schedule starts no run it missed while it was disabled.

| Parameter     | Type    | Default  |
| ------------- | ------- | -------- |
| `schedule_id` | integer | required |

**Request:** [ScheduleChange](#schedulechange).

**Answer:** `200`, [ScheduleDetail](#scheduledetail).

### DELETE /schedules/{schedule_id}

Deletes a schedule and cancels its queued runs. Its active runs go on.

| Parameter     | Type    | Default  |
| ------------- | ------- | -------- |
| `schedule_id` | integer | required |

**Answer:** `204`, with no body.

______________________________________________________________________

## Objects You Send

### EvaluationRequest

An evaluation of an AI agent to start. The same seed plants the same fault.

| Field        | Type                       | Default  |
| ------------ | -------------------------- | -------- |
| `simulation` | string                     | required |
| `version`    | string or null             |          |
| `seed`       | integer or null, 0 or more |          |
| `actor`      | string or null             |          |
| `reason`     | string or null             |          |

### ParamsRequest

A change of parameters of an active run.

| Field    | Type           | Default  |
| -------- | -------------- | -------- |
| `params` | object         | required |
| `actor`  | string or null |          |
| `reason` | string or null |          |

### RunRequest

A run to start.

| Field                | Type                       | Default  |
| -------------------- | -------------------------- | -------- |
| `simulation`         | string                     | required |
| `version`            | string or null             |          |
| `params`             | object                     |          |
| `until`              | number or null, above 0    |          |
| `factor`             | number or null, 0 or more  |          |
| `seed`               | integer or null, 0 or more |          |
| `logical_start_time` | string or null             |          |
| `go_live_at`         | string or null             |          |
| `actor`              | string or null             |          |
| `reason`             | string or null             |          |
| `request_key`        | string or null             |          |

### ScheduleChange

The fields of a schedule to change. One that is left out stays as it is.

| Field                | Type                                   | Default |
| -------------------- | -------------------------------------- | ------- |
| `name`               | string or null                         |         |
| `simulation`         | string or null                         |         |
| `version`            | string or null                         |         |
| `cron`               | string or null                         |         |
| `timezone`           | string or null                         |         |
| `params`             | object or null                         |         |
| `until`              | number or null, above 0                |         |
| `factor`             | number or null, 0 or more              |         |
| `seed`               | integer or null, 0 or more             |         |
| `logical_start_time` | string or null                         |         |
| `go_live_at`         | string or null                         |         |
| `overlap`            | `skip` or `allow` or `replace` or null |         |
| `catchup`            | `none` or `latest` or `all` or null    |         |
| `max_catchup`        | integer or null                        |         |
| `enabled`            | boolean or null                        |         |

### ScheduleRequest

A schedule to add.

| Field                | Type                           | Default  |
| -------------------- | ------------------------------ | -------- |
| `name`               | string, up to 100 characters   | required |
| `simulation`         | string                         | required |
| `version`            | string or null                 |          |
| `cron`               | string                         | required |
| `timezone`           | string                         | `UTC`    |
| `params`             | object                         |          |
| `until`              | number or null, above 0        |          |
| `factor`             | number or null, 0 or more      |          |
| `seed`               | integer or null, 0 or more     |          |
| `logical_start_time` | string or null                 |          |
| `go_live_at`         | string or null                 |          |
| `overlap`            | `skip` or `allow` or `replace` | `skip`   |
| `catchup`            | `none` or `latest` or `all`    | `latest` |
| `max_catchup`        | integer, 1 to 1000             | `10`     |
| `enabled`            | boolean                        | `true`   |
| `actor`              | string or null                 |          |

### SecretChange

A secret to add or to change.

| Field         | Type             | Default  |
| ------------- | ---------------- | -------- |
| `value`       | string or null   |          |
| `simulations` | a list of string | required |
| `actor`       | string or null   |          |

______________________________________________________________________

## Objects You Get

### AppliedValue

A value the run has stored, which can differ from the one asked for.

| Field       | Type      |
| ----------- | --------- |
| `old`       | any value |
| `requested` | any value |
| `new`       | any value |
| `sim_ts`    | number    |

### Busiest

The resource of a run with the highest mean utilisation, in percent, and how many wait for it now.

| Field          | Type   |
| -------------- | ------ |
| `name`         | string |
| `utilization`  | number |
| `queue_length` | number |

### EvaluationAnswer

What the agent said: the fault, when it began, and the simulation time of the answer.

| Field      | Type           |
| ---------- | -------------- |
| `fault`    | string         |
| `began_at` | number or null |
| `sim_ts`   | number         |

### EvaluationCall

A call of the agent. `answer` is the answer as JSON, or why it was refused.

| Field       | Type    |
| ----------- | ------- |
| `called_at` | time    |
| `tool`      | string  |
| `arguments` | object  |
| `answer`    | string  |
| `refused`   | boolean |

### EvaluationDetail

An evaluation with its task and every call of the agent, oldest first.

| Field           | Type                                          |
| --------------- | --------------------------------------------- |
| `evaluation_id` | string                                        |
| `simulation`    | string                                        |
| `version`       | string                                        |
| `seed`          | integer                                       |
| `status`        | string                                        |
| `fault`         | string                                        |
| `fault_at`      | number or null                                |
| `answer`        | [EvaluationAnswer](#evaluationanswer) or null |
| `measured`      | number or null                                |
| `score`         | number or null                                |
| `parts`         | an object of number or null                   |
| `calls`         | integer                                       |
| `created_at`    | time                                          |
| `ended_at`      | time or null                                  |
| `task`          | string                                        |
| `history`       | a list of [EvaluationCall](#evaluationcall)   |

### EvaluationStarted

An evaluation that was started. `path` is the address of the agent's tools on this server, and `token` opens only them and is not shown again. The id is also that of its run.

| Field           | Type           |
| --------------- | -------------- |
| `evaluation_id` | string         |
| `seed`          | integer        |
| `path`          | string         |
| `token`         | string         |
| `warning`       | string or null |

### EvaluationSummary

An evaluation. `status` is `waiting to start`, `open`, `answered`, `expired` or `void`. `score` is from 0 to 1, and null while there is none; `parts` are its parts, each 0 or 1. `fault_at` is in seconds from the start of the run.

| Field           | Type                                          |
| --------------- | --------------------------------------------- |
| `evaluation_id` | string                                        |
| `simulation`    | string                                        |
| `version`       | string                                        |
| `seed`          | integer                                       |
| `status`        | string                                        |
| `fault`         | string                                        |
| `fault_at`      | number or null                                |
| `answer`        | [EvaluationAnswer](#evaluationanswer) or null |
| `measured`      | number or null                                |
| `score`         | number or null                                |
| `parts`         | an object of number or null                   |
| `calls`         | integer                                       |
| `created_at`    | time                                          |
| `ended_at`      | time or null                                  |

### GraphEdge

A link between two nodes.

| Field         | Type           |
| ------------- | -------------- |
| `source`      | string         |
| `target`      | string         |
| `kind`        | string         |
| `probability` | number or null |

### LastRun

The newest run of a schedule.

| Field        | Type         |
| ------------ | ------------ |
| `run_id`     | string       |
| `status`     | string       |
| `started_at` | time or null |

### Limits

What the MCP tools may do with a parameter: its lowest and highest value, the most that one change moves it, the seconds between two changes, and its unit.

| Field      | Type           |
| ---------- | -------------- |
| `min`      | number or null |
| `max`      | number or null |
| `max_step` | number or null |
| `pace`     | number         |
| `unit`     | string or null |

### LiveRecord

A record of the run's stream.

| Field  | Type    |
| ------ | ------- |
| `seq`  | integer |
| `type` | string  |
| `data` | object  |

### LiveState

What an active run holds now.

| Field       | Type                 |
| ----------- | -------------------- |
| `values`    | object               |
| `telemetry` | object               |
| `records`   | an object of integer |
| `dropped`   | integer              |

### Member

One of a family of resources, stores or containers, such as `desk[3]`, or a named unit of a resource, such as `clerks.ana`.

| Field      | Type                          |
| ---------- | ----------------------------- |
| `name`     | string                        |
| `readings` | a list of [Reading](#reading) |

### ParamChange

A change of a parameter that a run applied. With a `key`, one key of a mapping variable changed, and the two values are those of the key; `removed` is true when the change removed it.

| Field        | Type           |
| ------------ | -------------- |
| `change_id`  | integer        |
| `applied_at` | time           |
| `sim_ts`     | number         |
| `path`       | string         |
| `old_value`  | any value      |
| `new_value`  | any value      |
| `source`     | string         |
| `actor`      | string or null |
| `reason`     | string or null |
| `key`        | string or null |
| `removed`    | boolean        |

### ParamsResult

What became of each value of a change.

| Field      | Type                                       |
| ---------- | ------------------------------------------ |
| `applied`  | an object of [AppliedValue](#appliedvalue) |
| `rejected` | an object of string                        |
| `pending`  | a list of string                           |

### Pattern

What the `pattern` block of a version says about it, and the parameters that the MCP tools may change.

| Field         | Type                           |
| ------------- | ------------------------------ |
| `description` | string                         |
| `tags`        | a list of string               |
| `adjustable`  | an object of [Limits](#limits) |

### Reading

The latest value of a telemetry name. `path` is null when the value is made of several.

| Field         | Type           |
| ------------- | -------------- |
| `path`        | string or null |
| `label`       | string         |
| `unit`        | string         |
| `description` | string         |
| `value`       | number         |

### RecentRun

One of the newest runs of a simulation.

| Field      | Type         |
| ---------- | ------------ |
| `run_id`   | string       |
| `number`   | integer      |
| `status`   | string       |
| `ended_at` | time or null |

### RegistryPath

A parameter of a version. A `null` value is no limit. `label`, `unit` and `description` name it in words, and `nodes` are the graph's nodes it belongs to.

| Field         | Type             |
| ------------- | ---------------- |
| `path`        | string           |
| `value`       | any value        |
| `type`        | string           |
| `nullable`    | boolean          |
| `label`       | string           |
| `unit`        | string           |
| `description` | string           |
| `nodes`       | a list of string |

### RejectedFolder

A folder in the storage that is not a simulation, and why.

| Field    | Type   |
| -------- | ------ |
| `folder` | string |
| `error`  | string |

### Result

What a run measured beside what the queueing formulas estimated. The estimate is null when there is none, or when the run did not keep the values of its version.

| Field         | Type           |
| ------------- | -------------- |
| `label`       | string         |
| `unit`        | string         |
| `description` | string         |
| `estimate`    | number or null |
| `measured`    | number         |

### RunDetail

Everything about a run; `live` only while it is active.

| Field                  | Type                            |
| ---------------------- | ------------------------------- |
| `run_id`               | string                          |
| `status`               | string                          |
| `number`               | integer                         |
| `simulation`           | string                          |
| `version`              | string                          |
| `version_number`       | integer                         |
| `schedule_name`        | string or null                  |
| `error_line`           | string or null                  |
| `busiest`              | [Busiest](#busiest) or null     |
| `not_responding_since` | time or null                    |
| `sim_ts`               | number or null                  |
| `until`                | number or null                  |
| `started_by`           | string                          |
| `actor`                | string or null                  |
| `reason`               | string or null                  |
| `schedule_id`          | integer or null                 |
| `scheduled_for`        | time or null                    |
| `created_at`           | time                            |
| `started_at`           | time or null                    |
| `ended_at`             | time or null                    |
| `params`               | object                          |
| `factor`               | number or null                  |
| `seed`                 | integer or null                 |
| `logical_start_time`   | string or null                  |
| `go_live_at`           | string or null                  |
| `exit_code`            | integer or null                 |
| `error`                | string or null                  |
| `stop_requested_at`    | time or null                    |
| `batches_left`         | integer or null                 |
| `changes_not_stored`   | integer                         |
| `live`                 | [LiveState](#livestate) or null |

### RunGraph

The graph of a run with the present values, or the last ones of a run that has ended. `parameters` and `readings` are those that belong to no node, and `sim_ts` is the simulation time of the values.

| Field        | Type                                    |
| ------------ | --------------------------------------- |
| `sim_ts`     | number or null                          |
| `active`     | boolean                                 |
| `nodes`      | a list of [RunNode](#runnode)           |
| `edges`      | a list of [GraphEdge](#graphedge)       |
| `parameters` | a list of [RegistryPath](#registrypath) |
| `readings`   | a list of [Reading](#reading)           |
| `numbers`    | a list of [RunNumber](#runnumber)       |

### RunNode

A part of the model in a run. A family is one node, whose readings are those of its members together. The named units of a resource are its members too. Only a resource has a state.

| Field        | Type                                                                |
| ------------ | ------------------------------------------------------------------- |
| `id`         | string                                                              |
| `kind`       | string                                                              |
| `label`      | string                                                              |
| `opaque`     | boolean                                                             |
| `parameters` | a list of [RegistryPath](#registrypath)                             |
| `readings`   | a list of [Reading](#reading)                                       |
| `members`    | a list of [Member](#member)                                         |
| `state`      | `ok` or `busy` or `overloaded` or `queue growing` or `down` or null |
| `results`    | a list of [Result](#result)                                         |

### RunNumber

One of the numbers that say how a run is going, with the part it is about.

| Field   | Type           |
| ------- | -------------- |
| `label` | string         |
| `value` | number         |
| `unit`  | string         |
| `note`  | string         |
| `node`  | string or null |

### RunStarted

A run that was started, with its number among the runs of its simulation.

| Field    | Type    |
| -------- | ------- |
| `run_id` | string  |
| `status` | string  |
| `number` | integer |

### RunStatus

A run's id and its status.

| Field    | Type   |
| -------- | ------ |
| `run_id` | string |
| `status` | string |

### RunSummary

A run as the list shows it. `error_line` is the last line of its error, and `busiest` is there only while the run is active.

| Field                  | Type                        |
| ---------------------- | --------------------------- |
| `run_id`               | string                      |
| `status`               | string                      |
| `number`               | integer                     |
| `simulation`           | string                      |
| `version`              | string                      |
| `version_number`       | integer                     |
| `schedule_name`        | string or null              |
| `error_line`           | string or null              |
| `busiest`              | [Busiest](#busiest) or null |
| `not_responding_since` | time or null                |
| `sim_ts`               | number or null              |
| `until`                | number or null              |
| `started_by`           | string                      |
| `actor`                | string or null              |
| `reason`               | string or null              |
| `schedule_id`          | integer or null             |
| `scheduled_for`        | time or null                |
| `created_at`           | time                        |
| `started_at`           | time or null                |
| `ended_at`             | time or null                |

### ScheduleDetail

A schedule.

| Field                | Type                        |
| -------------------- | --------------------------- |
| `schedule_id`        | integer                     |
| `name`               | string                      |
| `simulation`         | string                      |
| `version`            | string or null              |
| `cron`               | string                      |
| `timezone`           | string                      |
| `params`             | object                      |
| `until`              | number or null              |
| `factor`             | number or null              |
| `seed`               | integer or null             |
| `logical_start_time` | string or null              |
| `go_live_at`         | string or null              |
| `overlap`            | string                      |
| `catchup`            | string                      |
| `max_catchup`        | integer                     |
| `enabled`            | boolean                     |
| `last_due_at`        | time or null                |
| `next_run_at`        | time or null                |
| `last_error`         | string or null              |
| `last_run`           | [LastRun](#lastrun) or null |
| `created_by`         | string or null              |
| `created_at`         | time                        |
| `updated_at`         | time                        |

### Secret

A secret without its value, which the server never gives back.

| Field         | Type             |
| ------------- | ---------------- |
| `name`        | string           |
| `simulations` | a list of string |
| `created_at`  | time or null     |
| `updated_at`  | time or null     |
| `updated_by`  | string or null   |

### SecretList

The secrets by name.

| Field        | Type                        |
| ------------ | --------------------------- |
| `secrets`    | a list of [Secret](#secret) |
| `can_change` | boolean                     |
| `reason`     | string or null              |

### SecretSaved

What was saved.

| Field         | Type             |
| ------------- | ---------------- |
| `name`        | string           |
| `simulations` | a list of string |
| `hidden`      | boolean          |

### SeriesPoints

A telemetry value over the run: its last reading in each interval. A built-in statistic has its name in words and the graph's node it belongs to; telemetry the model publishes itself has only its path.

| Field         | Type                            |
| ------------- | ------------------------------- |
| `interval`    | number                          |
| `points`      | a list of a list of two numbers |
| `label`       | string or null                  |
| `unit`        | string                          |
| `description` | string                          |
| `node`        | string or null                  |

### SimulationDetail

A simulation with one of its versions, the current one by default. `pattern` is null when the version has no such block.

| Field             | Type                                        |
| ----------------- | ------------------------------------------- |
| `name`            | string                                      |
| `kind`            | string                                      |
| `current_version` | string                                      |
| `version_number`  | integer                                     |
| `recent_runs`     | a list of [RecentRun](#recentrun)           |
| `next_run_at`     | time or null                                |
| `parse_status`    | string                                      |
| `parse_error`     | string or null                              |
| `sim_id`          | string or null                              |
| `updated_at`      | time                                        |
| `deleted_at`      | time or null                                |
| `version`         | string                                      |
| `entry_file`      | string                                      |
| `files`           | a list of string                            |
| `factor`          | number or null                              |
| `until`           | number or null                              |
| `registry_paths`  | a list of [RegistryPath](#registrypath)     |
| `has_graph`       | boolean                                     |
| `pattern`         | [Pattern](#pattern) or null                 |
| `versions`        | a list of [VersionSummary](#versionsummary) |

### SimulationList

Every simulation, and the folders that are none.

| Field      | Type                                              |
| ---------- | ------------------------------------------------- |
| `sims`     | a list of [SimulationSummary](#simulationsummary) |
| `rejected` | a list of [RejectedFolder](#rejectedfolder)       |

### SimulationSummary

A simulation as the list shows it. `version_number` counts its versions from 1, `recent_runs` are the newest ten, newest first, and `next_run_at` is when its next schedule is due.

| Field             | Type                              |
| ----------------- | --------------------------------- |
| `name`            | string                            |
| `kind`            | string                            |
| `current_version` | string                            |
| `version_number`  | integer                           |
| `recent_runs`     | a list of [RecentRun](#recentrun) |
| `next_run_at`     | time or null                      |
| `parse_status`    | string                            |
| `parse_error`     | string or null                    |
| `sim_id`          | string or null                    |
| `updated_at`      | time                              |
| `deleted_at`      | time or null                      |

### TelemetryHistory

The shortened telemetry of a run.

| Field           | Type                                       |
| --------------- | ------------------------------------------ |
| `omitted_paths` | integer                                    |
| `series`        | an object of [SeriesPoints](#seriespoints) |

### Uploaded

The version an upload made. `known` is true when the server had these files before, so the upload made that earlier version the current one again.

| Field            | Type    |
| ---------------- | ------- |
| `name`           | string  |
| `version`        | string  |
| `version_number` | integer |
| `known`          | boolean |

### VersionSummary

A version of a simulation. `number` counts them from 1 in the order the server first saw them, and the current one is the one whose files are in the storage.

| Field          | Type    |
| -------------- | ------- |
| `version`      | string  |
| `number`       | integer |
| `is_current`   | boolean |
| `detected_at`  | time    |
| `parse_status` | string  |
