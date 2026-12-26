# Data and decisions from outside a run

Use these when a model runs beside another system. Only messages need a paced run (`factor` above 0, or a `go_live_at`): a `stream`, and changes from Kafka or Redis. Everything else here also works at `factor: 0`.

## Entities from messages

An ingress entry with an `arrival` starts one entity of that arrival from each message. The arrival has a `stream` in place of a `dist`:

```yaml
ingress:
  - type: Kafka
    arrival: orders
    config: {topic: shop-orders, bootstrap_servers: 127.0.0.1:9092}
arrivals:
  orders:
    stream: {fields: [order_id, items], time: placed_at, max_lateness: 5 min, on_late: drop}
    key: {gen: attr, name: order_id}
    spawn: pack_order
```

- `Kafka` and `Redis` take an `arrival`. Without one, a message is a parameter change with `path` and `value`.
- The entity starts when the message is read. `time` only decides whether it is late, and `max_lateness` and `on_late` need it.
- Wrong: `factor: 0` with a `stream`. The run is refused, because its clock does not wait for messages.
- In the Builder: `add_ingress(KafkaIngress(topic, servers, arrival="orders"))` and `add_arrival_stream("orders", ...)`. In Low-level: `message = yield env.stream("orders")`.

## Entities from recorded rows

`replay` takes a `path`, a `path` with a `filesystem` (`type: s3`, `gcs` or `azure`), or a PostgreSQL `query` with a `dsn` and an `ORDER BY` on the time. `fraction: 0.1` keeps a tenth of the rows. `on_end` is `stop`, `loop` or `switch`, and `switch` needs a `dist` or a `stream` beside `replay`.

## A decision from a program

A task's `decide` asks a source under `decisions` and stores the answer in an attribute, before the service time and `next`:

```yaml
decisions:
  reviewer: {type: python, function: !python logic.review}
tasks:
  review_order:
    resource: reviewers
    decide:
      from: reviewer
      send: {amount: {gen: attr, name: amount}}
      into: verdict
      timeout: 1 min
      default: accept
    next:
      when: [{condition: "attr.verdict == 'accept'", task: pack_order}]
```

- The function takes the request and reads `request["send"]["amount"]`. It may be async.
- `type: kafka` needs `bootstrap_servers`, `request_topic` and `answer_topic`. The answer is `{"id": <id of the request>, "value": ...}`.
- `type: log` with the `path` of an earlier run's records repeats its decisions.
- In the Builder: `add_decision("reviewer", PythonDecisions(review))`, and the task takes `decide={...}` with the same keys, where a value read for each entity is `generator({"gen": "attr", "name": "amount"})`. In Low-level: `env.setup_decisions({"reviewer": PythonDecisions(review)})`, then `answer = yield env.decide("reviewer", {"amount": amount}, key=key, task="review", default="accept")`.
- The wait counts in the task's service time, and the task holds its resource. At `factor: 0` the source's `wait_limit` (60 real seconds) takes the place of `timeout`.

## One entry of a mapping

A scenario step, a Kafka or Redis message and `registry.update` take a `key` beside the `path` of a variable that holds a mapping: `{at: 1 min, path: Shop.variables.prices, key: tea, value: 2.5}`. A null value removes the entry. Wrong: sending the whole mapping to change one entry. `sumprod(a, b)` and `prod(list)` work in every expression.

## HTTP and OpenTelemetry

- `{type: Http, config: {url: https://example.com/orders}}` sends each batch as one JSON array (extra `http`). `batch: false` sends each record on its own. A record can arrive twice.
- `{type: Otlp, config: {endpoint: http://127.0.0.1:4318, run_id: run-1}}` sends a trace of each entity and the statistics as metrics (extra `otel`). Times are simulation times, so Prometheus needs a run whose clock is near now.
- To monitor a server, install `desflow[server,otel]` and set `OTEL_EXPORTER_OTLP_ENDPOINT`. No sink is needed.
