# Kestra

This page runs a desflow study every night as a Kestra flow, and keeps its report as an output file. The flow fails when the shop misses its target. Kestra runs the flow on its own server, so this page starts one in Docker.

---

## Before You Start

- [Integrations](index.md#example-model) shows the shop and its study.
- You need Docker. Kestra installs desflow inside the task's container, so your machine needs no Python package.
- Put `kestra_flow.yaml` in a folder and run the commands below from it.

---

## Steps

### Write the Flow

Kestra runs the task `check_shop` in a new `python:3.13-slim` container:

- `beforeCommands` installs desflow with pip.
- `inputFiles` writes the study and the shop into the task's folder, so the flow needs no other file.
- `commands` runs the study. The command ends with 1 when the check fails, which fails the task.
- `outputFiles` keeps the report in Kestra's storage after the container is removed. The task `read_report` logs it.

=== "YAML"

    ```yaml title="docs/snippets/orchestrators/kestra_flow.yaml"
    # A Kestra flow that checks every night whether the shop still meets its target. The
    # first task installs desflow in a python:3.13-slim container, writes the study and
    # the shop into its working folder and keeps the report as an output file. The second
    # logs the report.
    # pip install puts the desflow command on the container's PATH; the task's
    # `dependencies` list installs packages for Python code, without their commands.
    id: shop_check
    namespace: desflow.examples

    triggers:
      # Every night at 02:00
      - id: nightly
        type: io.kestra.plugin.core.trigger.Schedule
        cron: "0 2 * * *"

    tasks:
      - id: check_shop
        type: io.kestra.plugin.scripts.python.Commands
        containerImage: python:3.13-slim
        beforeCommands:
          - pip install --quiet desflow
        inputFiles:
          shop_check.yaml: |
            experiment: packers

            question: Do three packers keep the mean wait under 1 second?

            model: shop.yaml

            until: 1 h

            warmup: 3 min

            replications: 20

            seed: 42

            measures: [tasks.pack.wait_mean]

            variants:
              three: {Shop.resources.packers.current_cap: 3}

            checks:
              # The upper end of the interval must be under 1 second
              - {measure: tasks.pack.wait_mean, variant: three, max: 1}

            output: results/packers
          shop.yaml: |
            # The shop of the Integrations pages. An order comes every 2 seconds on average,
            # and a packer needs 3 seconds. factor: 0 runs it as fast as it can, not at
            # wall-clock speed.
            simulation: {sim_id: Shop, factor: 0, random_seed: 42}

            resources:
              packers: {current_cap: 2, max_cap: 5}

            services:
              packing: {dist: normal, mean: 3 s, std: 0.5 s}

            arrivals:
              orders: {dist: exponential, rate: 0.5, spawn: pack}

            tasks:
              pack:
                service: packing
                resource: packers
                payload: {event_type: order_packed}
        commands:
          # Exits 1 when the check fails, which fails the task
          - desflow experiment shop_check.yaml
        outputFiles:
          - results/packers/report.md

      - id: read_report
        type: io.kestra.plugin.core.log.Log
        message: "{{ read(outputs.check_shop.outputFiles['results/packers/report.md']) }}"
    ```

=== "Builder"

    The flow is the same but for its first task, which writes `shop.py`:

    ```yaml title="docs/snippets/orchestrators/kestra_flow_builder.yaml:task"
    - id: check_shop
      type: io.kestra.plugin.scripts.python.Commands
      containerImage: python:3.13-slim
      beforeCommands:
        - pip install --quiet desflow
      inputFiles:
        shop_check.yaml: |
          experiment: packers

          question: Do three packers keep the mean wait under 1 second?

          model: !python shop.shop

          until: 1 h

          warmup: 3 min

          replications: 20

          seed: 42

          measures: [tasks.pack.wait_mean]

          variants:
            three: {Shop.resources.packers.current_cap: 3}

          checks:
            # The upper end of the interval must be under 1 second
            - {measure: tasks.pack.wait_mean, variant: three, max: 1}

          output: results/packers
        shop.py: |
          """The shop of the Integrations section, builder API. An order comes every 2 seconds on
          average. factor=0 runs it as fast as it can, not at wall-clock speed.
          """

          from desflow import SimulationContext


          def shop(packers: int = 2) -> SimulationContext:
              """The shop with this many packers."""
              app = (
                  SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                  .add_resource("packers", current_cap=packers, max_cap=5)
                  .add_service("packing", dist="normal", mean=3, std=0.5)
                  .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
              )

              @app.task(service_id="packing", resource_id="packers")
              def pack(task_id):
                  return {"event_type": "order_packed"}

              return app
      commands:
        # Exits 1 when the check fails, which fails the task
        - desflow experiment shop_check.yaml
      outputFiles:
        - results/packers/report.md
    ```

=== "Low-level"

    The flow is the same but for its first task, which writes `shop_low_level.py`:

    ```yaml title="docs/snippets/orchestrators/kestra_flow_low_level.yaml:task"
    - id: check_shop
      type: io.kestra.plugin.scripts.python.Commands
      containerImage: python:3.13-slim
      beforeCommands:
        - pip install --quiet desflow
      inputFiles:
        shop_check.yaml: |
          experiment: packers

          question: Do three packers keep the mean wait under 1 second?

          model: {function: !python shop_low_level.model, sim_id: Shop}

          until: 1 h

          warmup: 3 min

          replications: 20

          seed: 42

          measures: [tasks.pack.wait_mean]

          variants:
            three: {Shop.resources.packers.current_cap: 3}

          checks:
            # The upper end of the interval must be under 1 second
            - {measure: tasks.pack.wait_mean, variant: three, max: 1}

          output: results/packers
        shop_low_level.py: |
          """The shop of the Integrations section, low-level API. An order comes every 2 seconds
          on average. factor=0 runs it as fast as it can, not at wall-clock speed.
          """

          import itertools

          from desflow import (
              CapacityConfig,
              DistributionConfig,
              DynamicResource,
              SimParameter,
          )

          SERVICE = "Shop.service.packing"


          def pack(env, sampler, packers, task_id):
              """One order, which reports each step to the statistics."""
              env.stats.task_queued("pack", task_id)
              with packers.request() as request:
                  yield request
                  env.stats.task_started("pack", task_id)
                  yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
                  env.publish_event(
                      f"orders-{task_id + 1}",
                      {"event_type": "order_packed"},
                      task="pack",
                      instance=task_id,
                  )
                  env.stats.task_finished("pack", task_id)


          def orders(env, sampler, packers):
              gap = env.registry.get_config("Shop.arrival.orders")
              for task_id in itertools.count():
                  yield env.timeout(sampler.sample(gap))
                  env.process(pack(env, sampler, packers, task_id))


          def model(env, sampler, packers=2):
              """Builds the shop in the environment it is given."""
              env.registry.register_sim_parameter(
                  SimParameter(
                      sim_id="Shop",
                      arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
                      service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
                      resources={"packers": CapacityConfig(current_cap=packers, max_cap=5)},
                  )
              )
              env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
      commands:
        # Exits 1 when the check fails, which fails the task
        - desflow experiment shop_check.yaml
      outputFiles:
        - results/packers/report.md
    ```

The trigger `nightly` starts the flow every night at 02:00, as long as Kestra is running.

### Start Kestra

This starts Kestra in one container, with a login for its API and its web page:

```bash title="docs/snippets/orchestrators/commands.sh:kestra-start"
# Kestra 2.0.10 on http://localhost:8080, published on the loopback address, with
# a login: the user name must be an email address, and the password at least 8
# characters with an upper-case letter, a lower-case letter and a digit. The
# Docker socket and /tmp let it start task containers.
docker run --pull=always --rm -d --name kestra -p 127.0.0.1:8080:8080 --user=root \
  -e 'KESTRA_CONFIGURATION=kestra:
  server:
    basic-auth:
      username: admin@example.com
      password: Desflow-shop-1' \
  -v /var/run/docker.sock:/var/run/docker.sock -v /tmp:/tmp \
  kestra/kestra:v2.0.10-slim server local --no-tutorials
```

`server local` keeps Kestra's data inside the container and installs the plugins a flow uses when it first needs them, so the first run of the flow downloads the Python script plugin. `--no-tutorials` leaves out Kestra's own example flows, whose plugins would otherwise be installed first and delay the flow.

### Run the Flow Once

These commands create the flow through Kestra's API, then run it and wait until it ends:

```bash title="docs/snippets/orchestrators/commands.sh:kestra-run"
LOGIN=admin@example.com:Desflow-shop-1
# Create the flow, then run it and wait until it ends
curl -sf -u "$LOGIN" -X POST -H "Content-Type: application/x-yaml" \
  --data-binary @kestra_flow.yaml http://localhost:8080/api/v1/main/flows > /dev/null
curl -sf -u "$LOGIN" -X POST \
  "http://localhost:8080/api/v1/main/executions/desflow.examples/shop_check?wait=true" |
  python3 -c 'import json, sys; e = json.load(sys.stdin); print(e["id"], e["state"]["current"])'
```

---

## Check the Result

The last command prints the execution's id and its state, which is `SUCCESS` when both tasks succeed. The id differs on each run:

```text
2wANPoP5mcql0TtBrQBXIq SUCCESS
```

Kestra's web page at http://localhost:8080 shows the execution. The log of `read_report` holds the report, with the line of the check:

```text
| three | `tasks.pack.wait_mean` | the upper end | max 1 | 0.2728 | passed |
```

To see the flow fail, change `max: 1` in the flow to `max: 0.1`, and create it again under another `id`.

Stop Kestra when you are done. `--rm` removes the container, with the flow and its executions:

```bash title="docs/snippets/orchestrators/commands.sh:kestra-stop"
docker stop kestra
```

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/orchestrators/kestra_flow.yaml"
        # A Kestra flow that checks every night whether the shop still meets its target. The
        # first task installs desflow in a python:3.13-slim container, writes the study and
        # the shop into its working folder and keeps the report as an output file. The second
        # logs the report.
        # pip install puts the desflow command on the container's PATH; the task's
        # `dependencies` list installs packages for Python code, without their commands.
        id: shop_check
        namespace: desflow.examples

        triggers:
          # Every night at 02:00
          - id: nightly
            type: io.kestra.plugin.core.trigger.Schedule
            cron: "0 2 * * *"

        tasks:
          - id: check_shop
            type: io.kestra.plugin.scripts.python.Commands
            containerImage: python:3.13-slim
            beforeCommands:
              - pip install --quiet desflow
            inputFiles:
              shop_check.yaml: |
                experiment: packers

                question: Do three packers keep the mean wait under 1 second?

                model: shop.yaml

                until: 1 h

                warmup: 3 min

                replications: 20

                seed: 42

                measures: [tasks.pack.wait_mean]

                variants:
                  three: {Shop.resources.packers.current_cap: 3}

                checks:
                  # The upper end of the interval must be under 1 second
                  - {measure: tasks.pack.wait_mean, variant: three, max: 1}

                output: results/packers
              shop.yaml: |
                # The shop of the Integrations pages. An order comes every 2 seconds on average,
                # and a packer needs 3 seconds. factor: 0 runs it as fast as it can, not at
                # wall-clock speed.
                simulation: {sim_id: Shop, factor: 0, random_seed: 42}

                resources:
                  packers: {current_cap: 2, max_cap: 5}

                services:
                  packing: {dist: normal, mean: 3 s, std: 0.5 s}

                arrivals:
                  orders: {dist: exponential, rate: 0.5, spawn: pack}

                tasks:
                  pack:
                    service: packing
                    resource: packers
                    payload: {event_type: order_packed}
            commands:
              # Exits 1 when the check fails, which fails the task
              - desflow experiment shop_check.yaml
            outputFiles:
              - results/packers/report.md

          - id: read_report
            type: io.kestra.plugin.core.log.Log
            message: "{{ read(outputs.check_shop.outputFiles['results/packers/report.md']) }}"
        ```

    === "Builder"

        ```yaml title="docs/snippets/orchestrators/kestra_flow_builder.yaml"
        # A Kestra flow that checks every night whether the shop still meets its target. The first
        # task installs desflow in a python:3.13-slim container, writes the study and the shop into
        # its working folder and keeps the report as an output file. The second logs the report.
        # pip install puts the desflow command on the container's PATH; the task's
        # `dependencies` list installs packages for Python code, without their commands.
        id: shop_check
        namespace: desflow.examples

        triggers:
          # Every night at 02:00
          - id: nightly
            type: io.kestra.plugin.core.trigger.Schedule
            cron: "0 2 * * *"

        tasks:
          - id: check_shop
            type: io.kestra.plugin.scripts.python.Commands
            containerImage: python:3.13-slim
            beforeCommands:
              - pip install --quiet desflow
            inputFiles:
              shop_check.yaml: |
                experiment: packers

                question: Do three packers keep the mean wait under 1 second?

                model: !python shop.shop

                until: 1 h

                warmup: 3 min

                replications: 20

                seed: 42

                measures: [tasks.pack.wait_mean]

                variants:
                  three: {Shop.resources.packers.current_cap: 3}

                checks:
                  # The upper end of the interval must be under 1 second
                  - {measure: tasks.pack.wait_mean, variant: three, max: 1}

                output: results/packers
              shop.py: |
                """The shop of the Integrations section, builder API. An order comes every 2 seconds on
                average. factor=0 runs it as fast as it can, not at wall-clock speed.
                """

                from desflow import SimulationContext


                def shop(packers: int = 2) -> SimulationContext:
                    """The shop with this many packers."""
                    app = (
                        SimulationContext(sim_id="Shop", factor=0, random_seed=42)
                        .add_resource("packers", current_cap=packers, max_cap=5)
                        .add_service("packing", dist="normal", mean=3, std=0.5)
                        .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
                    )

                    @app.task(service_id="packing", resource_id="packers")
                    def pack(task_id):
                        return {"event_type": "order_packed"}

                    return app
            commands:
              # Exits 1 when the check fails, which fails the task
              - desflow experiment shop_check.yaml
            outputFiles:
              - results/packers/report.md

          - id: read_report
            type: io.kestra.plugin.core.log.Log
            message: "{{ read(outputs.check_shop.outputFiles['results/packers/report.md']) }}"
        ```

    === "Low-level"

        ```yaml title="docs/snippets/orchestrators/kestra_flow_low_level.yaml"
        # A Kestra flow that checks every night whether the shop still meets its target. The first
        # task installs desflow in a python:3.13-slim container, writes the study and the shop into
        # its working folder and keeps the report as an output file. The second logs the report.
        # pip install puts the desflow command on the container's PATH; the task's
        # `dependencies` list installs packages for Python code, without their commands.
        id: shop_check
        namespace: desflow.examples

        triggers:
          # Every night at 02:00
          - id: nightly
            type: io.kestra.plugin.core.trigger.Schedule
            cron: "0 2 * * *"

        tasks:
          - id: check_shop
            type: io.kestra.plugin.scripts.python.Commands
            containerImage: python:3.13-slim
            beforeCommands:
              - pip install --quiet desflow
            inputFiles:
              shop_check.yaml: |
                experiment: packers

                question: Do three packers keep the mean wait under 1 second?

                model: {function: !python shop_low_level.model, sim_id: Shop}

                until: 1 h

                warmup: 3 min

                replications: 20

                seed: 42

                measures: [tasks.pack.wait_mean]

                variants:
                  three: {Shop.resources.packers.current_cap: 3}

                checks:
                  # The upper end of the interval must be under 1 second
                  - {measure: tasks.pack.wait_mean, variant: three, max: 1}

                output: results/packers
              shop_low_level.py: |
                """The shop of the Integrations section, low-level API. An order comes every 2 seconds
                on average. factor=0 runs it as fast as it can, not at wall-clock speed.
                """

                import itertools

                from desflow import (
                    CapacityConfig,
                    DistributionConfig,
                    DynamicResource,
                    SimParameter,
                )

                SERVICE = "Shop.service.packing"


                def pack(env, sampler, packers, task_id):
                    """One order, which reports each step to the statistics."""
                    env.stats.task_queued("pack", task_id)
                    with packers.request() as request:
                        yield request
                        env.stats.task_started("pack", task_id)
                        yield env.timeout(sampler.sample(env.registry.get_config(SERVICE)))
                        env.publish_event(
                            f"orders-{task_id + 1}",
                            {"event_type": "order_packed"},
                            task="pack",
                            instance=task_id,
                        )
                        env.stats.task_finished("pack", task_id)


                def orders(env, sampler, packers):
                    gap = env.registry.get_config("Shop.arrival.orders")
                    for task_id in itertools.count():
                        yield env.timeout(sampler.sample(gap))
                        env.process(pack(env, sampler, packers, task_id))


                def model(env, sampler, packers=2):
                    """Builds the shop in the environment it is given."""
                    env.registry.register_sim_parameter(
                        SimParameter(
                            sim_id="Shop",
                            arrival={"orders": DistributionConfig(dist="exponential", rate=0.5)},
                            service={"packing": DistributionConfig(dist="normal", mean=3, std=0.5)},
                            resources={"packers": CapacityConfig(current_cap=packers, max_cap=5)},
                        )
                    )
                    env.process(orders(env, sampler, DynamicResource(env, "Shop", "packers")))
            commands:
              # Exits 1 when the check fails, which fails the task
              - desflow experiment shop_check.yaml
            outputFiles:
              - results/packers/report.md

          - id: read_report
            type: io.kestra.plugin.core.log.Log
            message: "{{ read(outputs.check_shop.outputFiles['results/packers/report.md']) }}"
        ```
