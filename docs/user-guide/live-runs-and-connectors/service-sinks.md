# HTTP and OpenTelemetry

These [sinks](egress.md) send records to a web service of your own, or traces and metrics to a tool such as Grafana.

---

## HTTP

This sink sends records to an HTTP address with POST requests. Install the extra with `pip install "desflow[http]"`:

=== "YAML"

    ```yaml title="docs/snippets/full/service-sinks/http_sink.yaml:http-egress"
    # Each batch is one POST request whose body is a JSON array of records
    - type: Http
      config:
        url: http://127.0.0.1:8080/orders
        headers: {Authorization: "Bearer ${ORDERS_TOKEN:-none}"}
      when: events
    ```

=== "Builder"

    ```python title="docs/snippets/full/service-sinks/http_sink.py:http-egress"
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

    ```python title="docs/snippets/full/service-sinks/http_sink_low_level.py:http-egress"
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

**Errors of the service:**

| Answer | What happens |
|---|---|
| 429, 500 and above, no answer, or no connection | it is sent again, after 1 second, then 2, 4 and so on up to a minute. A `Retry-After` is followed, up to 30 seconds |
| a redirect, or any other 400 and above | it is not sent again. The log says how many records were lost |

At the end of the run, a busy service is tried for 25 more seconds. One that cannot be reached gets one more try.

- **A record can arrive twice.** The service may have got it although the answer was lost.
- **Records can arrive in another order** when several requests run at once. Use groups, or `max_in_flight: 1`.

---

## OpenTelemetry

This sink sends traces and metrics of the run over OTLP. The receiver can be an OpenTelemetry Collector or Grafana Alloy. Install the extra with `pip install "desflow[otel]"`:

=== "YAML"

    ```yaml title="docs/snippets/full/service-sinks/otlp_sink.yaml:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    - type: Otlp
      config: {endpoint: http://127.0.0.1:4318, run_id: shop-1}
    ```

=== "Builder"

    ```python title="docs/snippets/full/service-sinks/otlp_sink.py:otlp-egress"
    # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
    app.add_egress(OtlpEgress("http://127.0.0.1:4318", run_id="shop-1"))
    ```

=== "Low-level"

    ```python title="docs/snippets/full/service-sinks/otlp_sink_low_level.py:otlp-egress"
    # Metrics of the statistics, to an OpenTelemetry receiver
    env.setup_egress([OtlpEgress("http://127.0.0.1:4318", run_id="shop-1")])
    ```

It gets two things:

- **A trace for each order.** Its spans show the waiting and service time of each task. The trace is complete when the order has left. One that is still in the shop at the end is marked `unfinished`.
- **A metric for each statistic**, such as `desflow.task.wait_mean`, with the labels `simulation`, `run_id` and `name`. Your own readings are `desflow.telemetry`, with the label `path`.

Events are not sent. A low-level model has no entities, so it sends only metrics.

**Set `run_id` to tell runs apart.** Two runs with the same one write the same traces. Without it, each run gets a random one, which is in the log.

**Prometheus refuses old times.** The times are those of the simulation. For metrics, start the run now and use `factor: 1`. Traces in Grafana Tempo have no such limit.

A receiver that is down does not stop the run. The sink drops what it cannot send, and the log counts it. To watch the desflow server itself, see [Metrics in Grafana](../../server/backup-upgrade-monitoring.md#metrics-in-grafana).

---

## Full Files

??? example "HTTP"

    === "YAML"

        ```yaml title="docs/snippets/full/service-sinks/http_sink.yaml"
        # A shop that sends its events to a web service.
        #
        # Needs the http extra, and a service of your own that takes POST requests at
        # http://127.0.0.1:8080/orders. ORDERS_TOKEN sets the token.
        #
        # Run it with: desflow run http_sink.yaml
        # See its records first: desflow run http_sink.yaml --sample 5
        simulation: {sim_id: Shop, factor: 0, random_seed: 42}

        egress:
          # Each batch is one POST request whose body is a JSON array of records
          - type: Http
            config:
              url: http://127.0.0.1:8080/orders
              headers: {Authorization: "Bearer ${ORDERS_TOKEN:-none}"}
            when: events

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/service-sinks/http_sink.py"
        """A shop that sends its events to a web service, builder API.

        Needs the http extra, and a service of your own that takes POST requests at
        http://127.0.0.1:8080/orders. ORDERS_TOKEN sets the token.

        Run it with: python http_sink.py
        See its records first: desflow run http_sink.py --sample 5
        """

        import os

        from desflow import HttpEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

        # Each batch is one POST request whose body is a JSON array of records
        app.add_egress(
            HttpEgress(
                "http://127.0.0.1:8080/orders",
                headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
            ),
            when=lambda record: record["stream_type"] == "event",
        )


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/service-sinks/http_sink_low_level.py"
        """A shop that sends its events to a web service, low-level API.

        Needs the http extra, and a service of your own that takes POST requests at
        http://127.0.0.1:8080/orders. ORDERS_TOKEN sets the token.

        Run it with: python http_sink_low_level.py
        See its records first: desflow run http_sink_low_level.py --sample 5
        """

        import itertools
        import os

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            HttpEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=0)
            # Each batch is one POST request whose body is a JSON array of records
            orders_service = HttpEgress(
                "http://127.0.0.1:8080/orders",
                headers={"Authorization": f"Bearer {os.environ.get('ORDERS_TOKEN', 'none')}"},
            )
            env.setup_egress(
                [orders_service], predicates=[lambda record: record["stream_type"] == "event"]
            )
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```

??? example "OpenTelemetry"

    === "YAML"

        ```yaml title="docs/snippets/full/service-sinks/otlp_sink.yaml"
        # A shop that sends traces and metrics to an OpenTelemetry receiver.
        #
        # Needs the otel extra, and a receiver at http://127.0.0.1:4318, such as the one that
        # odctl up telemetry starts. Runs for a minute in real time.
        #
        # Run it with: desflow run otlp_sink.yaml
        # See its records first: desflow run otlp_sink.yaml --sample 5
        simulation: {sim_id: Shop, factor: 1, random_seed: 42}

        egress:
          # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
          - type: Otlp
            config: {endpoint: http://127.0.0.1:4318, run_id: shop-1}

        stats: {level: basic, interval: 10}

        resources:
          packers: {current_cap: 1, max_cap: 5}

        services:
          packing: {dist: constant, value: 1.5}

        arrivals:
          # An order every 2 seconds on average
          orders: {dist: exponential, rate: 0.5, spawn: pack_order}

        tasks:
          pack_order:
            service: packing
            resource: packers
            payload:
              event_type: order_packed
              order_id: {gen: sequence, start: 1}

        run: {until: 60}
        ```

    === "Builder"

        ```python title="docs/snippets/full/service-sinks/otlp_sink.py"
        """A shop that sends traces and metrics to an OpenTelemetry receiver, builder API.

        Needs the otel extra, and a receiver at http://127.0.0.1:4318, such as the one that
        odctl up telemetry starts. Runs for a minute in real time.

        Run it with: python otlp_sink.py
        See its records first: desflow run otlp_sink.py --sample 5
        """

        from desflow import OtlpEgress, SimulationContext

        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_resource("packers", current_cap=1, max_cap=5)
        app.add_service("packing", dist="constant", value=1.5)
        # An order every 2 seconds on average
        app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
        app.with_stats("basic", interval=10)

        # Traces of the entities and metrics of the statistics, to an OpenTelemetry receiver
        app.add_egress(OtlpEgress("http://127.0.0.1:4318", run_id="shop-1"))


        @app.task(service_id="packing", resource_id="packers")
        def pack_order(task_id):
            return {"event_type": "order_packed", "order_id": task_id + 1}


        if __name__ == "__main__":
            app.run(until=60)
            print("Lost records:", app.env.lost_records)
        ```

    === "Low-level"

        ```python title="docs/snippets/full/service-sinks/otlp_sink_low_level.py"
        """A shop that sends traces and metrics to an OpenTelemetry receiver, low-level API.

        Needs the otel extra, and a receiver at http://127.0.0.1:4318, such as the one that
        odctl up telemetry starts. Runs for a minute in real time.

        Run it with: python otlp_sink_low_level.py
        See its records first: desflow run otlp_sink_low_level.py --sample 5
        """

        import itertools

        from desflow import (
            CapacityConfig,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            OtlpEgress,
            Sampler,
            SimParameter,
            SimulationContext,
        )

        PARAMS = SimParameter(
            sim_id="Shop",
            # An order every 2 seconds on average
            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
            service={
                "packing": DistributionConfig(dist="constant", value=1.5),
            },
            resources={"packers": CapacityConfig(current_cap=1, max_cap=5)},
        )


        def pack_order(env, sampler, packers, task_id):
            """One order: it waits for a packer, is packed, and reports each step."""
            key = f"orders-{task_id + 1}"
            path = "Shop.service.packing"

            def publish(value):
                env.publish_event(key, value, task="pack_order", instance=task_id)

            step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
            publish({**step, "status": "queued"})
            env.stats.task_queued("pack_order", task_id)
            with packers.request() as request:
                yield request
                publish({**step, "status": "started"})
                env.stats.task_started("pack_order", task_id)
                yield env.timeout(sampler.sample(env.registry.get_config(path)))
                publish({"event_type": "order_packed", "order_id": task_id + 1})
                env.stats.task_finished("pack_order", task_id)


        def orders(env, sampler, packers):
            gap = env.registry.get_config("Shop.arrival.orders")
            for task_id in itertools.count():
                yield env.timeout(sampler.sample(gap))
                env.process(pack_order(env, sampler, packers, task_id))


        def model(env, sampler):
            """Builds the shop in the environment it is given, and returns its arrivals."""
            env.registry.register_sim_parameter(PARAMS)
            packers = DynamicResource(env, "Shop", "packers")
            return [env.process(orders(env, sampler, packers))]


        # The desflow commands run this context, which has no sink of its own
        app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
        app.add_low_level(model)

        if __name__ == "__main__":
            env = DynamicRealtimeEnvironment(factor=1)
            # Metrics of the statistics, to an OpenTelemetry receiver
            env.setup_egress([OtlpEgress("http://127.0.0.1:4318", run_id="shop-1")])
            env.setup_stats("Shop", "basic", interval=10)
            model(env, Sampler(seed=42))
            try:
                env.run(until=60)
            finally:
                env.teardown()
            print("Lost records:", env.lost_records)
        ```
