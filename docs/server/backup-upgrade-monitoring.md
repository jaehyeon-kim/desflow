# Backup, Upgrade, Monitoring

This page covers the operation of the server: backup and restore, upgrades, the health check, a notification for each failed run, the log, and metrics in Grafana.

---

## Back Up and Restore

### SQLite

Without PostgreSQL, everything the server keeps is in its work folder, `~/.desflow`, or `/data` in the [image](docker.md):

| In the work folder | What it holds |
|---|---|
| `desflow.db` | the versions, the runs with their logs and changes, the schedules and the encrypted secrets |
| `storage` | the files of the simulations, and the files that the runs wrote |
| `secret.key` | the key that opens the [secrets](secrets.md#storage-and-encryption-key) |

To back it up, stop the server and copy the whole folder. Stopping it also [stops the runs](runs.md#stop-a-run) that are active, so do it when no run is active. While the server runs, its last changes can be in files beside `desflow.db`, so a copy of that file alone can miss them. To restore, put the copy in the place of the folder before you start the server.

`DESFLOW_WORK_DIR`, `DESFLOW_DATABASE_URL` and `DESFLOW_STORAGE_URI` put these parts somewhere else, as [Settings](settings.md) shows. Copy what they name too.

### PostgreSQL and Docker Compose

**For a backup every night,** nothing has to stop. Dump the database first and copy the storage after it:

```bash title="docs/snippets/server/commands.sh:compose-backup"
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose exec -T server tar --create --file - --directory /data storage > storage.tar
```

The dump then names only files that the copy holds, because the server writes a file before the database names it. A run that is active at that moment is `lost` in the restored copy. Keep the two files and `.env` on another machine. **With a database and a bucket of your own** the order is the same: first the backup of the database, then the copy of the bucket.

**To restore on a new machine,** put `compose.yaml`, `.env`, `desflow.dump` and `storage.tar` in one folder there. These commands need a machine that has no volumes of this stack yet:

```bash title="docs/snippets/server/commands.sh:compose-restore"
docker compose up --detach --wait postgres
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
docker compose up --detach
```

---

## Upgrade

You can go from any version to a newer one directly. An older version does not open the database that a newer one has brought up to date, so make a copy first. The steps depend on how you installed the server.

### Installed with uv or pip

Stop the server with Ctrl+C, copy its folder and upgrade. When you have set `DESFLOW_WORK_DIR`, copy that folder instead, and also what `DESFLOW_DATABASE_URL` and `DESFLOW_STORAGE_URI` name:

```bash title="docs/snippets/server/commands.sh:serve-upgrade"
cp -R ~/.desflow ~/desflow-copy
uv tool upgrade desflow
desflow serve
```

With pip, the second line is `pip install --upgrade desflow`. To go back, install the old version, such as `uv tool install "desflow[server]==1.5.0"`, and put the copy in the place of `~/.desflow`.

### One Container

Stop the container and copy its volume first, so that you can go back. Name the copy after the version it is from, because a volume that exists keeps its old files:

```bash title="docs/snippets/server/commands.sh:docker-copy"
docker stop desflow
docker run --rm --volume desflow:/data --volume desflow-1.13.0:/copy --user root \
  ghcr.io/jaehyeon-kim/desflow:1.13.0 cp -a /data/. /copy
```

Remove the container with `docker rm desflow`, then start one of the new tag with the same volume. The server brings its database up to date when it starts. To go back, start the old tag with the volume `desflow-1.13.0`. The server changes that volume from then on, so copy it once more if you want to keep the backup.

### PostgreSQL and Workers

1. Stop the workers and the server. PostgreSQL goes on, because the backup reads from it.
2. Back up three things: the database, the storage folder or bucket, and the key in `DESFLOW_SECRET_KEYS`. Without the key, the secrets in the backup cannot be read.
3. Start the server of the new version, which brings the database up to date.
4. Start the workers of the same version.

In Docker Compose, every user then has to log in again, because the key that signs the logins of browsers is in the old container.

With the [Compose file](docker.md#start-with-docker-compose), and the version you want in place of `NEW`:

```bash title="docs/snippets/server/commands.sh:compose-upgrade"
docker compose stop server worker
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --create --file - --directory /data storage > storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:NEW/' .env
docker compose up --detach
```

**To go back,** restore the backup first, because an older version does not open the database after that. These commands delete the database and the storage of the new version, with everything that was added since the backup:

```bash title="docs/snippets/server/commands.sh:compose-back"
docker compose stop server worker
docker compose exec -T postgres dropdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres createdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint rm server -rf /data/storage
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:OLD/' .env
docker compose up --detach
```

---

## Health Check

`GET /api/v1/health` is the one route that answers without a login, so a monitor can use it. Let it ask this route and not a page, because each request for a page without a cookie starts a new browser session in the server's memory:

```bash title="docs/snippets/server/commands.sh:health"
curl http://127.0.0.1:8090/api/v1/health
```

```json
{"status":"ok"}
```

The status code is `200`, or `503` when the database or the storage cannot be reached or the scheduler has not looked for due schedules for 30 seconds. With the login, the answer also says which part does not work, how many runs are active and how many `workers` there are.

**It stays `200` when all [workers](team-access-and-workers.md#run-simulations-on-workers) are gone,** because the server itself works. The runs then wait. To be told, watch the metric `desflow.workers`, as [Alert Rule](#alert-rule) shows.

---

## Failure Notification

With `DESFLOW_FAILURE_URL`, the server sends a `POST` with JSON to that address for each run that ends as `failed` or `lost`:

| Field | Meaning |
|---|---|
| `text` | one sentence for a person, under the name that chat tools read |
| `run_id`, `simulation`, `version`, `status`, `exit_code` | the run and how it ended |
| `schedule`, `scheduled_for` | the schedule that started it, or `null` |
| `started_at`, `ended_at` | its times |

The notice does not hold the run's log, because a log can contain data that should not leave the server. A run that somebody asked to stop sends none. When the address does not answer, the server tries again for an hour. The same notice can come twice if the server stops while it sends one, and the `run_id` shows it.

---

## Server Log

The server writes its own log to the terminal in which `desflow serve` runs. With Docker, `docker logs desflow` shows it. It holds the start and the stop, the runs that were lost, and the errors of the server itself. A simulation that fails does not write there: its error and its log are on the page of the [run](runs.md), and [a notice](#failure-notification) can tell you. A refused login is not logged, so look for those in the log of the proxy.

---

## Metrics in Grafana

The server's own pages show each run. To monitor the server beside your other systems, let it send its metrics to an OpenTelemetry receiver, such as an OpenTelemetry Collector, Grafana Alloy or Prometheus.

![A Grafana dashboard of a desflow server: one active run, one failed run in the last hour, the records it publishes a second, and the queue of the packers, which grows until a third packer is added](../assets/server/grafana.png)

### Send the Metrics

Install the `otel` extra beside `server`, and name the receiver when you start the server:

```bash title="docs/snippets/server/commands.sh:serve-metrics"
pip install "desflow[server,otel]"
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
desflow serve
```

The [image](docker.md) has the extra already. In a container, `127.0.0.1` is the container itself, so name the receiver as the container reaches it, such as `--env OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318`. In the [Compose file](docker.md#start-with-docker-compose), add `OTEL_EXPORTER_OTLP_ENDPOINT: http://collector:4318` under the first `environment`, which the server and the workers share.

**Straight to Prometheus:** start Prometheus with `--web.enable-otlp-receiver`, because it takes no such metrics by default, and name its own path: `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9090/api/v1/otlp`. The server has no `/metrics` page that Prometheus could read.

The server sends the metrics every 15 seconds with OTLP over HTTP. [Settings](settings.md#opentelemetry-variables) has the variables, and [Server Metrics](#server-metrics) lists what it sends. With [workers](team-access-and-workers.md#run-simulations-on-workers), set the same variables for each worker: the server reports the state of all runs, and each worker the statistics of the runs it has.

A receiver that does not answer never holds up the server or a run. The log says that a send failed, and the next one is tried at its time.

### Server Metrics

The server sends these:

| Metric | Labels | Meaning |
|---|---|---|
| `desflow.runs.active` | `status` | runs that have not ended |
| `desflow.runs.ended` | `status` | runs that have ended since the server started, a counter |
| `desflow.runs.not_responding` | none | runs whose simulation has not moved for a while |
| `desflow.workers` | none | workers that report to the server |
| `desflow.scheduler.last_pass_age` | none | seconds since the scheduler last looked for due schedules |

What runs the simulations, the server or each worker, also sends:

| Metric | Labels | Meaning |
|---|---|---|
| `desflow.records.published` | none | events and telemetry that the runs have published, a counter |
| `desflow.records.dropped` | none | records left out of the server's pages because a run published too many, a counter. The run's own sinks still have them |
| `desflow.<kind>.<statistic>` | `simulation`, `run_id`, `name` | the latest value of each built-in statistic of an active run |

`<kind>` is `resource`, `unit`, `store`, `container`, `task` or `flow`, and `<statistic>` is a name from [Statistic Definitions](../run-a-study/measure-one-run/statistic-definitions.md), as in `desflow.resource.utilization` or `desflow.task.wait_mean`. `name` is the resource or task it belongs to, and for a named unit the resource and the unit, as in `packers.ana`. The series of a run end when the run ends. The [OpenTelemetry sink](../generate-and-send-data/write-records-out/http-and-opentelemetry.md#opentelemetry) of a model sends the same statistics, and telemetry of your own as `desflow.telemetry` with the labels `simulation`, `run_id` and `path`.

Prometheus writes these names with underscores, and adds the unit and, for a counter, `_total`: `desflow_task_wait_mean_seconds`, `desflow_resource_utilization_percent`, `desflow_runs_ended_total`.

Each run adds a series for every statistic of every part of its model. When you start thousands of runs a day, `DESFLOW_OTEL_RUN_METRICS=off` keeps the number of series small.

### Grafana Dashboard

**With a Grafana of your own:** import the [dashboard](https://github.com/jaehyeon-kim/desflow/blob/main/docs/snippets/server/grafana/desflow.json). It reads a Prometheus data source with the uid `prometheus`, so change that uid to yours.

**Without one:** [odctl](https://github.com/jaehyeon-kim/odctl) is a command that starts such services on your machine with Docker. Its `telemetry` profile starts Grafana with a receiver, Prometheus and a trace store. Two files add desflow to it, the dashboard and the alert rule below. Run this in the folder of your odctl workspace. If you have none, `odctl init` makes one in an empty folder:

```bash title="docs/snippets/server/commands.sh:grafana"
files=https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/server/grafana
curl --output .odctl/grafana/dashboards/desflow.json $files/desflow.json
curl --output .odctl/grafana/alerting/desflow.yaml $files/desflow.yaml
odctl up telemetry
```

When the profile runs already, use `odctl restart telemetry` in place of the last line. Grafana is at `http://127.0.0.1:3004`, with the user `user` and the password `password`, and the dashboard is named **desflow server**. On a server that runs its simulations itself, the **Workers** panel shows none.

### Alert Rule

This rule for Grafana fires when a run has ended as `failed` or `lost` in the last 5 minutes, and names the server. The commands above install it:

??? example "The alert rule"

    ```yaml title="docs/snippets/server/grafana/desflow.yaml"
    # An alert rule for Grafana: it fires when a run of a desflow server has
    # ended as failed or lost.
    # Grafana loads it at its start from its folder for alert rules.
    apiVersion: 1

    groups:
      - orgId: 1
        name: desflow
        folder: desflow
        # How often Grafana evaluates the rule
        interval: 1m
        rules:
          - uid: desflow-run-failed
            title: desflow run failed
            condition: C
            data:
              # The runs that failed or were lost in the last 5 minutes, for each server
              - refId: A
                relativeTimeRange: {from: 300, to: 0}
                datasourceUid: prometheus
                model:
                  refId: A
                  instant: true
                  expr: >-
                    sum by (service_instance_id)
                    (increase(desflow_runs_ended_total{status=~"failed|lost"}[5m]))
              - refId: B
                datasourceUid: __expr__
                model: {refId: B, type: reduce, expression: A, reducer: last}
              - refId: C
                datasourceUid: __expr__
                model:
                  refId: C
                  type: threshold
                  expression: B
                  conditions:
                    - evaluator: {type: gt, params: [0]}
            # A server that is stopped sends nothing, which is no failed run
            noDataState: OK
            execErrState: Error
            for: 0s
            labels: {severity: warning}
            annotations:
              summary: >-
                A run on the server {{ $labels.service_instance_id }} failed in the
                last 5 minutes
    ```

The rule says nothing when the server itself is down. For that, let your monitoring ask the route in [Health Check](#health-check). A run that fails in the first seconds after the server starts can be missed, because `increase()` needs an earlier value to compare with. The rule groups by the label `service_instance_id`, which the Prometheus of odctl adds. A Prometheus with its default settings calls it `instance`, so change the name in the rule there. Grafana shows the alert, and sends it on once you have set up a contact point.

**When all workers are gone,** no run fails: the new ones wait. For that, copy the rule with a `uid` and a `title` of its own, and use the expression `min by (service_instance_id) (desflow_workers)` with the evaluator `{type: lt, params: [1]}`. A server without workers does not send this metric.

To follow single entities, such as one order through each queue and task, add an [OpenTelemetry sink](../generate-and-send-data/write-records-out/http-and-opentelemetry.md#opentelemetry) to the model. It sends a trace of each entity.

---

## Full Files

??? example "Full files"

    ```json title="docs/snippets/server/grafana/desflow.json"
    {
      "uid": "desflow-server",
      "title": "desflow server",
      "description": "The runs of a desflow server, from the metrics it sends over OTLP.",
      "tags": [
        "desflow"
      ],
      "editable": true,
      "graphTooltip": 1,
      "refresh": "15s",
      "schemaVersion": 39,
      "time": {
        "from": "now-1h",
        "to": "now"
      },
      "timezone": "browser",
      "templating": {
        "list": [
          {
            "name": "simulation",
            "label": "Simulation",
            "type": "query",
            "datasource": {
              "type": "prometheus",
              "uid": "prometheus"
            },
            "query": {
              "query": "label_values(desflow_resource_utilization_percent, simulation)",
              "refId": "simulation"
            },
            "definition": "label_values(desflow_resource_utilization_percent, simulation)",
            "refresh": 2,
            "includeAll": true,
            "multi": true,
            "current": {
              "text": [
                "All"
              ],
              "value": [
                "$__all"
              ]
            }
          },
          {
            "name": "run",
            "label": "Run",
            "type": "query",
            "datasource": {
              "type": "prometheus",
              "uid": "prometheus"
            },
            "query": {
              "query": "label_values(desflow_resource_utilization_percent{simulation=~\"$simulation\"}, run_id)",
              "refId": "run"
            },
            "definition": "label_values(desflow_resource_utilization_percent{simulation=~\"$simulation\"}, run_id)",
            "refresh": 2,
            "includeAll": true,
            "multi": true,
            "current": {
              "text": [
                "All"
              ],
              "value": [
                "$__all"
              ]
            }
          }
        ]
      },
      "panels": [
        {
          "id": 1,
          "type": "row",
          "title": "Server",
          "collapsed": false,
          "gridPos": {
            "x": 0,
            "y": 0,
            "w": 24,
            "h": 1
          },
          "panels": []
        },
        {
          "id": 2,
          "type": "stat",
          "title": "Running",
          "description": "Runs that have not ended.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 0,
            "y": 1,
            "w": 5,
            "h": 4
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "thresholds"
              }
            },
            "overrides": []
          },
          "options": {
            "colorMode": "value",
            "graphMode": "none",
            "reduceOptions": {
              "calcs": [
                "lastNotNull"
              ],
              "fields": "",
              "values": false
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "sum(desflow_runs_active)",
              "legendFormat": "",
              "refId": "A"
            }
          ]
        },
        {
          "id": 3,
          "type": "stat",
          "title": "Not responding",
          "description": "Runs whose simulation has not moved for a while.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 5,
            "y": 1,
            "w": 5,
            "h": 4
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  },
                  {
                    "color": "red",
                    "value": 1
                  }
                ]
              },
              "color": {
                "mode": "thresholds"
              }
            },
            "overrides": []
          },
          "options": {
            "colorMode": "value",
            "graphMode": "none",
            "reduceOptions": {
              "calcs": [
                "lastNotNull"
              ],
              "fields": "",
              "values": false
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "sum(desflow_runs_not_responding)",
              "legendFormat": "",
              "refId": "A"
            }
          ]
        },
        {
          "id": 4,
          "type": "stat",
          "title": "Failed, last hour",
          "description": "Runs that ended as failed or lost in the last hour.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 10,
            "y": 1,
            "w": 5,
            "h": 4
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  },
                  {
                    "color": "red",
                    "value": 1
                  }
                ]
              },
              "color": {
                "mode": "thresholds"
              }
            },
            "overrides": []
          },
          "options": {
            "colorMode": "value",
            "graphMode": "none",
            "reduceOptions": {
              "calcs": [
                "lastNotNull"
              ],
              "fields": "",
              "values": false
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "round(sum(increase(desflow_runs_ended_total{status=~\"failed|lost\"}[1h])))",
              "legendFormat": "",
              "refId": "A"
            }
          ]
        },
        {
          "id": 5,
          "type": "stat",
          "title": "Workers",
          "description": "Workers that report to the server. A server that runs the simulations itself has none.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 15,
            "y": 1,
            "w": 4,
            "h": 4
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "noValue": "None",
              "color": {
                "mode": "thresholds"
              }
            },
            "overrides": []
          },
          "options": {
            "colorMode": "value",
            "graphMode": "none",
            "reduceOptions": {
              "calcs": [
                "lastNotNull"
              ],
              "fields": "",
              "values": false
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "max(desflow_workers)",
              "legendFormat": "",
              "refId": "A"
            }
          ]
        },
        {
          "id": 6,
          "type": "stat",
          "title": "Schedules last checked",
          "description": "Time since the scheduler last looked for due schedules. It looks every few seconds.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 19,
            "y": 1,
            "w": 5,
            "h": 4
          },
          "fieldConfig": {
            "defaults": {
              "unit": "s",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  },
                  {
                    "color": "red",
                    "value": 60
                  }
                ]
              },
              "color": {
                "mode": "thresholds"
              }
            },
            "overrides": []
          },
          "options": {
            "colorMode": "value",
            "graphMode": "none",
            "reduceOptions": {
              "calcs": [
                "lastNotNull"
              ],
              "fields": "",
              "values": false
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "max(desflow_scheduler_last_pass_age_seconds)",
              "legendFormat": "",
              "refId": "A"
            }
          ]
        },
        {
          "id": 7,
          "type": "timeseries",
          "title": "Active runs",
          "description": "Runs that have not ended, by status.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 0,
            "y": 5,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "sum by (status) (desflow_runs_active)",
              "legendFormat": "{{status}}",
              "refId": "A"
            }
          ]
        },
        {
          "id": 8,
          "type": "timeseries",
          "title": "Records a second",
          "description": "Events and telemetry the runs publish, and those left out of the server's pages.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 12,
            "y": 5,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "sum(rate(desflow_records_published_total[$__rate_interval]))",
              "legendFormat": "published",
              "refId": "A"
            },
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "sum(rate(desflow_records_dropped_total[$__rate_interval]))",
              "legendFormat": "dropped",
              "refId": "B"
            }
          ]
        },
        {
          "id": 9,
          "type": "row",
          "title": "Statistics of the chosen runs",
          "collapsed": false,
          "gridPos": {
            "x": 0,
            "y": 13,
            "w": 24,
            "h": 1
          },
          "panels": []
        },
        {
          "id": 10,
          "type": "timeseries",
          "title": "Resources in use",
          "description": "The share of each resource's units in use.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 0,
            "y": 14,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "percent",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "desflow_resource_utilization_percent{simulation=~\"$simulation\", run_id=~\"$run\"}",
              "legendFormat": "{{name}} {{run_id}}",
              "refId": "A"
            }
          ]
        },
        {
          "id": 11,
          "type": "timeseries",
          "title": "Queue",
          "description": "Requests waiting for each resource.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 12,
            "y": 14,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "desflow_resource_queue_length{simulation=~\"$simulation\", run_id=~\"$run\"}",
              "legendFormat": "{{name}} {{run_id}}",
              "refId": "A"
            }
          ]
        },
        {
          "id": 12,
          "type": "timeseries",
          "title": "Mean wait",
          "description": "The mean wait of each task since the run started or its warm-up ended.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 0,
            "y": 22,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "s",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "desflow_task_wait_mean_seconds{simulation=~\"$simulation\", run_id=~\"$run\"}",
              "legendFormat": "{{name}} {{run_id}}",
              "refId": "A"
            }
          ]
        },
        {
          "id": 13,
          "type": "timeseries",
          "title": "In the model",
          "description": "Entities that have arrived and not yet left.",
          "datasource": {
            "type": "prometheus",
            "uid": "prometheus"
          },
          "gridPos": {
            "x": 12,
            "y": 22,
            "w": 12,
            "h": 8
          },
          "fieldConfig": {
            "defaults": {
              "unit": "short",
              "thresholds": {
                "mode": "absolute",
                "steps": [
                  {
                    "color": "green",
                    "value": null
                  }
                ]
              },
              "color": {
                "mode": "palette-classic"
              },
              "custom": {
                "drawStyle": "line",
                "lineWidth": 1,
                "fillOpacity": 10,
                "showPoints": "auto",
                "axisSoftMin": 0
              }
            },
            "overrides": []
          },
          "options": {
            "legend": {
              "displayMode": "list",
              "placement": "bottom",
              "showLegend": true
            },
            "tooltip": {
              "mode": "multi",
              "sort": "desc"
            }
          },
          "targets": [
            {
              "datasource": {
                "type": "prometheus",
                "uid": "prometheus"
              },
              "expr": "desflow_flow_in_system{simulation=~\"$simulation\", run_id=~\"$run\"}",
              "legendFormat": "{{name}} {{run_id}}",
              "refId": "A"
            }
          ]
        }
      ]
    }
    ```

    ```yaml title="docs/snippets/server/grafana/desflow.yaml"
    # An alert rule for Grafana: it fires when a run of a desflow server has
    # ended as failed or lost.
    # Grafana loads it at its start from its folder for alert rules.
    apiVersion: 1

    groups:
      - orgId: 1
        name: desflow
        folder: desflow
        # How often Grafana evaluates the rule
        interval: 1m
        rules:
          - uid: desflow-run-failed
            title: desflow run failed
            condition: C
            data:
              # The runs that failed or were lost in the last 5 minutes, for each server
              - refId: A
                relativeTimeRange: {from: 300, to: 0}
                datasourceUid: prometheus
                model:
                  refId: A
                  instant: true
                  expr: >-
                    sum by (service_instance_id)
                    (increase(desflow_runs_ended_total{status=~"failed|lost"}[5m]))
              - refId: B
                datasourceUid: __expr__
                model: {refId: B, type: reduce, expression: A, reducer: last}
              - refId: C
                datasourceUid: __expr__
                model:
                  refId: C
                  type: threshold
                  expression: B
                  conditions:
                    - evaluator: {type: gt, params: [0]}
            # A server that is stopped sends nothing, which is no failed run
            noDataState: OK
            execErrState: Error
            for: 0s
            labels: {severity: warning}
            annotations:
              summary: >-
                A run on the server {{ $labels.service_instance_id }} failed in the
                last 5 minutes
    ```
