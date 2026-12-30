# Upgrading to 1.0

This page is for a model, a script or a pipeline that runs on desflow 0.28.0. For an older version, work through the Upgrading sections of the [Changelog](https://jaehyeon.me/desflow/latest/about/changelog/index.md) up to 0.28.0 first.

1.0 follows SimPy's rules for time, ties and failures, so a seeded model can publish other records than it did on 0.28.0, and some YAML forms now mean something else. From 1.0 the [Compatibility Policy](https://jaehyeon.me/desflow/latest/about/compatibility/index.md) applies, and a 1.x release no longer changes a result without listing it.

To move a model to 1.0:

1. Install desflow 1.0 and uninstall `dynamic-des` if it is still installed, as [Removed Names](#removed-names) says.
1. Run `desflow check` on every blueprint. It names each key or value that 1.0 refuses, with its line.
1. Run the model's tests, such as `desflow test`, and compare its stored results. Where a test fails, find the change that explains it in the [full list](https://github.com/jaehyeon-kim/desflow/blob/v1.0.0/docs/about/upgrading-to-1.0.md). `desflow test --fix` writes the new values once you accept them.

Most models meet only these four changes:

| Change                                                                  | To keep the old behaviour                    |
| ----------------------------------------------------------------------- | -------------------------------------------- |
| A seeded run draws other random numbers                                 | nothing keeps them: record the results again |
| A run in real time that falls behind the wall clock stops with an error | `simulation: {strict: false}`                |
| A failure that nobody handles stops the run                             | `run: {on_unhandled_failure: continue}`      |
| A signal fires once                                                     | `once: false` on a signal that fires again   |

[Upgrading to 1.0 in the docs of 1.0](https://github.com/jaehyeon-kim/desflow/blob/v1.0.0/docs/about/upgrading-to-1.0.md) has every change, by subject.

## Removed Names

- **`dynamic_des` and `ddes`.** 0.28.0 kept the import name `dynamic_des` and the `ddes` command, each with a warning. 1.0 removes both: `import dynamic_des` raises `ModuleNotFoundError`, and no `ddes` command is installed. Import `desflow` and run `desflow`. Uninstall `dynamic-des`; its last release installs a desflow below 1.0.
- **`**registry_kwargs` of `ConfluentAvroSerializer` and `ConfluentAvroDeserializer`.** 0.26.0 deprecated the confluent-kafka keys. 1.0 removes them, and a call that passes one raises `TypeError`. Pass the named argument instead: `basic.auth.user.info` (`user:password`) becomes `auth=("user", "password")`, `ssl.ca.location` becomes `verify=`, `ssl.certificate.location`, `ssl.key.location` and `ssl.key.password` become `cert=`, and `max.retries` becomes `max_retries=`. The `bearer.auth.*` keys with the source `STATIC_TOKEN` become `headers={"Authorization": "Bearer <token>", "target-sr-cluster": "<logical cluster>"}`, with `"Confluent-Identity-Pool-Id": "<pool>"` when `bearer.auth.identity.pool.id` was set. Delete `cache.capacity` and `cache.latest.ttl.sec`, which had no effect. [Connect to a Secured Schema Registry](https://jaehyeon.me/desflow/latest/generate-and-send-data/kafka/connect-to-secure-kafka/#connect-to-a-secured-schema-registry) shows the arguments.
- **`desflow.core.distributions`.** The module is gone. `DISTRIBUTIONS` is in `desflow.models.distributions` in 1.0, a module path that 1.x does not promise to keep. `desflow dist` lists the families from the command line.
- **Modules of `desflow.core` that declare and run a model.** `desflow.core.context`, `desflow.core.signals`, `desflow.core.task`, `desflow.core.flow`, `desflow.core.scenario`, `desflow.core.breakdowns` and `desflow.core.internal` are gone, and so is `desflow.blueprint.cli`, and importing one raises `ModuleNotFoundError`. Their code is in `desflow.builder` and `desflow.cli`, module paths that 1.x does not promise to keep. The 0.28.0 API Reference showed `SimulationContext`, `Signal`, `SignalFailed`, `TaskFailed`, `Router`, `Transfer`, `run_scenario` and `run_breakdowns` at these paths. Import each from `desflow`: an import of `SignalFailed` from `desflow.core.signals` becomes `from desflow import SignalFailed`. Their loggers moved too, as the full list says.
