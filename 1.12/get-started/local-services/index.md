# External Services and Simulation Server

Most examples need only desflow. Two things can run beside it on your machine:

- **Kafka, a database or an object store,** for a model that writes to one. [odctl](https://github.com/jaehyeon-kim/odctl) starts it in Docker, with one command.
- **[Simulation server](https://jaehyeon.me/desflow/latest/server/index.md),** to start, watch and change runs in a browser. It is part of desflow and needs neither Docker nor odctl.

## Install odctl

odctl needs Docker. Install it once:

```bash
# With uv
uv tool install "odctl>=1.0,<2"

# Or with pip
pip install "odctl>=1.0,<2"
```

## Start the Services of an Example

A **profile** is a named group of services that odctl starts together. Start the profile, run the example, then stop the profile. `--volumes` also deletes the data that the services stored:

| Example                                                                                                                                                                                                            | Start                                         | Stop                                                                  |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------- | --------------------------------------------------------------------- |
| the [retail data set](https://jaehyeon.me/desflow/latest/examples/ready-made-data-sets/shops-and-customers/#retail-records-to-three-sinks)                                                                         | `odctl up kafka-lite` and `odctl up postgres` | `odctl down kafka-lite --volumes` and `odctl down postgres --volumes` |
| [kafka](https://jaehyeon.me/desflow/latest/examples/complete-models/kafka-digital-twin/index.md), [backfill-live](https://jaehyeon.me/desflow/latest/examples/complete-models/parquet-history-kafka-live/index.md) | `odctl up kafka-lite`                         | `odctl down kafka-lite --volumes`                                     |
| [postgres](https://jaehyeon.me/desflow/latest/examples/complete-models/postgresql/index.md), [related-records](https://jaehyeon.me/desflow/latest/examples/complete-models/orders-with-their-items/index.md)       | `odctl up postgres`                           | `odctl down postgres --volumes`                                       |
| [redis](https://jaehyeon.me/desflow/latest/examples/complete-models/redis/index.md)                                                                                                                                | `odctl up valkey`                             | `odctl down valkey --volumes`                                         |
| [parquet](https://jaehyeon.me/desflow/latest/examples/complete-models/fast-forward-to-parquet/index.md) with `PARQUET_FILESYSTEM=s3`                                                                               | `odctl up storage`                            | `odctl down storage --volumes`                                        |
| [iceberg](https://jaehyeon.me/desflow/latest/examples/complete-models/fast-forward-to-iceberg/index.md)                                                                                                            | `odctl up catalog`                            | `odctl down catalog --volumes`                                        |

`desflow examples get <name>` prints the profile together with the command that runs the example, so you do not have to look it up here. Redis examples use the profile `valkey`, because odctl runs Valkey, which speaks the Redis protocol.

## Connect to a Service

The examples already hold these addresses. You need them when you write a model of your own:

| Profile      | Service                                              | Address                                                                                 |
| ------------ | ---------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `kafka-lite` | Kafka, one broker, with the Karapace schema registry | `127.0.0.1:9092`; schema registry `http://127.0.0.1:8081`                               |
| `kafka-full` | Kafka, three brokers, with the same schema registry  | `127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094`; schema registry `http://127.0.0.1:8081` |
| `postgres`   | PostgreSQL, database `odctl`                         | `postgresql://user:password@127.0.0.1:5432/odctl`                                       |
| `valkey`     | Valkey (Redis protocol)                              | `redis://user:password@127.0.0.1:6379/0`                                                |
| `storage`    | S3-compatible object store, bucket `odctl-dev`       | `http://127.0.0.1:8333`, access key `user`, secret key `password`                       |
| `catalog`    | Iceberg REST catalog, warehouse `s3://warehouse/`    | `http://127.0.0.1:8181`                                                                 |

Write `127.0.0.1` and not `localhost`. macOS turns `localhost` into the IPv6 address `::1` first, and nothing listens there.

`odctl list -d` shows every profile and every port it publishes.

## Start the Simulation Server

The server needs the `server` extra:

**uv:**

```bash
uv tool install "desflow[server]"
```

**pip:**

```bash
pip install "desflow[server]"
```

Start it, and stop it later with Ctrl+C:

```bash
desflow serve
```

Open `http://127.0.0.1:8090` and log in with the user `user` and the password `password`. [First Run](https://jaehyeon.me/desflow/latest/server/first-run/index.md) then uploads a simulation, runs it and changes it while it runs.

A simulation on the server reaches the services above at the same addresses. To run the server itself in Docker, see [Docker](https://jaehyeon.me/desflow/latest/server/docker/index.md).
