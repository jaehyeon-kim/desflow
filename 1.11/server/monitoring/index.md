# Monitoring

The server's own pages show each run. To watch the server beside your other systems, and to be told when a run fails, let it send its metrics to an OpenTelemetry receiver, such as an OpenTelemetry Collector, Grafana Alloy or Prometheus.

______________________________________________________________________

## Send the Metrics

Install the `otel` extra beside `server`, and name the receiver when you start the server:

```bash
pip install "desflow[server,otel]>=1.7"
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
desflow serve
```

The server sends the metrics every 15 seconds with OTLP over HTTP. It reads the usual variables of OpenTelemetry:

| Variable                      | Meaning                                                                                                                  |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the receiver's address. Without it, or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` for metrics alone, the server sends nothing |
| `OTEL_EXPORTER_OTLP_HEADERS`  | headers of each request, such as `Authorization=Bearer%20...`                                                            |
| `OTEL_METRIC_EXPORT_INTERVAL` | the time between two sends, in milliseconds                                                                              |
| `OTEL_SERVICE_NAME`           | the name of the service, in place of `desflow-server` or `desflow-worker`                                                |
| `OTEL_RESOURCE_ATTRIBUTES`    | further labels, such as `deployment.environment.name=test`                                                               |

`DESFLOW_OTEL_RUN_METRICS=off` leaves out the statistics of the runs. With [workers](https://jaehyeon.me/desflow/latest/server/workers/index.md), set the same variables for each worker: the server reports the state of all runs, and each worker the statistics of the runs it has.

A receiver that does not answer never holds up the server or a run. The log says that a send failed, and the next one is tried at its time.

______________________________________________________________________

## See Them in Grafana

The `telemetry` profile of [odctl](https://github.com/jaehyeon-kim/odctl) starts Grafana with a receiver, Prometheus and a trace store on your machine. Two files add desflow to it, the [dashboard](https://github.com/jaehyeon-kim/desflow/blob/v1.11.0/docs/snippets/server/grafana/desflow.json) and the alert rule below. Run this in the folder of your odctl workspace. If you have none, `odctl init` makes one in an empty folder:

```bash
files=https://raw.githubusercontent.com/jaehyeon-kim/desflow/v1.11.0/docs/snippets/server/grafana
curl --output .odctl/grafana/dashboards/desflow.json $files/desflow.json
curl --output .odctl/grafana/alerting/desflow.yaml $files/desflow.yaml
odctl up telemetry
```

When the profile runs already, use `odctl restart telemetry` in place of the last line. Grafana is at `http://127.0.0.1:3004`, with the user `user` and the password `password`, and the dashboard is named **desflow server**. On a server that runs its simulations itself, the **Workers** panel shows none. For a Grafana of your own, import the same file. It reads a Prometheus data source with the uid `prometheus`, so change that uid to yours.

______________________________________________________________________

## Get an Alert When a Run Fails

This rule fires when a run has ended as `failed` or `lost` in the last 5 minutes, and names the server:

```yaml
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

A run that fails in the first seconds after the server starts can be missed, because `increase()` needs an earlier value to compare with. The rule groups by the label `service_instance_id`, which the Prometheus of odctl adds. A Prometheus with its default settings calls it `instance`, so change the name in the rule there. Grafana shows the alert, and sends it on once you have set up a contact point. To be told without Grafana, give the server a `DESFLOW_FAILURE_URL`, as [Get a Notice When a Run Fails](https://jaehyeon.me/desflow/latest/server/settings-and-security/#get-a-notice-when-a-run-fails) shows.

______________________________________________________________________

## Metrics

The server sends:

| Metric                            | Labels   | Meaning                                                   |
| --------------------------------- | -------- | --------------------------------------------------------- |
| `desflow.runs.active`             | `status` | runs that have not ended                                  |
| `desflow.runs.ended`              | `status` | runs that have ended since the server started, a counter  |
| `desflow.runs.not_responding`     | none     | runs whose simulation has not moved for a while           |
| `desflow.workers`                 | none     | workers that report to the server                         |
| `desflow.scheduler.last_pass_age` | none     | seconds since the scheduler last looked for due schedules |

What runs the simulations, the server or each worker, also sends:

| Metric                       | Labels                         | Meaning                                                                                                                 |
| ---------------------------- | ------------------------------ | ----------------------------------------------------------------------------------------------------------------------- |
| `desflow.records.published`  | none                           | events and telemetry that the runs have published, a counter                                                            |
| `desflow.records.dropped`    | none                           | records left out of the server's pages because a run published too many, a counter. The run's own sinks still have them |
| `desflow.<kind>.<statistic>` | `simulation`, `run_id`, `name` | the latest value of each built-in statistic of an active run                                                            |

`<kind>` is `resource`, `unit`, `store`, `container`, `task` or `flow`, and `<statistic>` is a name from [Statistic Names](https://jaehyeon.me/desflow/latest/reference/statistics/index.md), as in `desflow.resource.utilization` or `desflow.task.wait_mean`. `name` is the resource or task it belongs to, and for a named unit the resource and the unit, as in `clerks.ana`. The series of a run end when the run ends. The [OpenTelemetry sink](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/#opentelemetry) of a model sends the same statistics, and telemetry of your own as `desflow.telemetry` with the labels `simulation`, `run_id` and `path`.

Prometheus writes these names with underscores, and adds the unit and, for a counter, `_total`: `desflow_task_wait_mean_seconds`, `desflow_resource_utilization_percent`, `desflow_runs_ended_total`.

Each run adds a series for every statistic of every part of its model. When you start thousands of runs a day, `DESFLOW_OTEL_RUN_METRICS=off` keeps the number of series small.

______________________________________________________________________

## Traces of the Entities

These metrics say how a run is doing. To follow single entities, such as one order through each queue and task, add an OpenTelemetry sink to the model. It sends a trace of each entity, whether a server runs the model or `desflow run` does: see [OpenTelemetry](https://jaehyeon.me/desflow/latest/user-guide/live-runs-and-connectors/egress/#opentelemetry).
