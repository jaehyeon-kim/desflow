# HTTP and OpenTelemetry

These [sinks](egress.md) send records to a web service of your own, or traces and metrics to a tool such as Grafana.

---

## HTTP

Your service gets the records as it would from a real system. Install the extra with `pip install "desflow[http]"`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    - type: Http
      config:
        url: http://127.0.0.1:8080/orders
        headers: {Authorization: "Bearer ${ORDERS_TOKEN:-none}"}
      when: events
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    app.add_egress(
        HttpEgress(
            "http://127.0.0.1:8080/orders",
            headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
        ),
        when=lambda record: record["stream_type"] == "event",
    )
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    orders_service = HttpEgress(
        "http://127.0.0.1:8080/orders",
        headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
    )
    env.setup_egress(
        [orders_service], predicates=[lambda record: record["stream_type"] == "event"]
    )
    ```

One request holds a whole group of records as a JSON list. With `batch: false`, each record is a request of its own, up to 8 at the same time (`max_in_flight`).

**What if the service answers with an error?**

| Answer | What happens |
|---|---|
| 429, 500 and above, no answer, or no connection | it is sent again, after 1 second, then 2, 4 and so on up to a minute. A `Retry-After` is followed, up to 30 seconds |
| a redirect, or any other 400 and above | it is not sent again. The log says how many records were lost |

At the end of the run, a busy service is tried for 25 more seconds. One that cannot be reached gets one more try.

- **A record can arrive twice.** The service may have got it although the answer was lost.
- **Records can arrive in another order** when several requests run at once. Use groups, or `max_in_flight: 1`.

---

## OpenTelemetry

See the run in the tools that you use for real systems. The receiver can be an OpenTelemetry Collector or Grafana Alloy. Install the extra with `pip install "desflow[otel]"`:

=== "YAML"

    ```yaml title="docs/snippets/yaml_build/connectors.yaml:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    - type: Otlp
      config: {endpoint: http://127.0.0.1:4318, run_id: shop-1}
    ```

=== "Builder"

    ```python title="docs/snippets/pages/connectors.py:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    app.add_egress(OtlpEgress("http://127.0.0.1:4318", run_id="shop-1"))
    ```

=== "Low-level"

    ```python title="docs/snippets/pages/connectors_low_level.py:otlp-egress"
    # Metrics of the statistics, to an OpenTelemetry receiver
    env.setup_egress([OtlpEgress("http://127.0.0.1:4318", run_id="shop-1")])
    ```

It gets two things:

- **A trace for each order.** You see where its time went: here it waited, there it was packed. The trace is complete when the order has left. One that is still in the shop at the end is marked `unfinished`.
- **A metric for each statistic**, such as `desflow.task.wait_mean`, with the labels `simulation`, `run_id` and `name`. Your own readings are `desflow.telemetry`, with the label `path`.

Events are not sent. A low-level model has no entities, so it sends only metrics.

**Set `run_id` to tell runs apart.** Two runs with the same one write the same traces. Without it, each run gets a random one, which is in the log.

**Prometheus refuses old times.** The times are those of the simulation. For metrics, start the run now and use `factor: 1`. Traces in Grafana Tempo have no such limit.

A receiver that is down does not stop the run. The sink drops what it cannot send, and the log counts it. To watch the desflow server itself, see [Watch the Server in Grafana](../../server/backup-upgrade-monitoring.md#watch-the-server-in-grafana).
