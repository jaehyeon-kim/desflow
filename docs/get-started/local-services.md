# Services on Your Machine

Most examples need only desflow. An example that writes to Kafka, a database or an object store needs that service running first. [odctl](https://github.com/jaehyeon-kim/odctl) starts it for you in Docker, with one command.

## Install odctl

odctl needs Docker. Install it once:

```bash
# With uv
uv tool install "odctl>=1.0,<2"

# Or with pip
pip install "odctl>=1.0,<2"
```

## Start What an Example Needs

A **profile** is a named group of services that odctl starts together. Start the profile, run the example, then stop the profile. `--volumes` also deletes the data that the services stored:

| Example | Start | Stop |
|---|---|---|
| the [retail data set](../gallery/data-generation/data-sets.md#retail-records-go-to-postgresql-kafka-and-parquet) | `odctl up kafka-lite` and `odctl up postgres` | `odctl down kafka-lite --volumes` and `odctl down postgres --volumes` |
| kafka, backfill-live | `odctl up kafka-lite` | `odctl down kafka-lite --volumes` |
| postgres, related-records | `odctl up postgres` | `odctl down postgres --volumes` |
| redis | `odctl up valkey` | `odctl down valkey --volumes` |
| parquet with `PARQUET_FILESYSTEM=s3` | `odctl up storage` | `odctl down storage --volumes` |
| iceberg | `odctl up catalog` | `odctl down catalog --volumes` |
| every example that `desflow examples` marks `(no service)` | nothing needed | |

`desflow examples get <name>` prints the profile together with the command that runs the example, so you do not have to look it up here. Redis examples use the profile `valkey`, because odctl runs Valkey, which speaks the Redis protocol.

## Connect to a Service

The examples already hold these addresses. You need them when you write a model of your own:

| Profile | Service | Address |
|---|---|---|
| `kafka-lite` | Kafka, one broker, with the Karapace schema registry | `127.0.0.1:9092`; schema registry `http://127.0.0.1:8081` |
| `kafka-full` | Kafka, three brokers, with the same schema registry | `127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094`; schema registry `http://127.0.0.1:8081` |
| `postgres` | PostgreSQL, database `odctl` | `postgresql://user:password@127.0.0.1:5432/odctl` |
| `valkey` | Valkey (Redis protocol) | `redis://user:password@127.0.0.1:6379/0` |
| `storage` | S3-compatible object store, bucket `odctl-dev` | `http://127.0.0.1:8333`, access key `user`, secret key `password` |
| `catalog` | Iceberg REST catalog, warehouse `s3://warehouse/` | `http://127.0.0.1:8181` |

Write `127.0.0.1` and not `localhost`. macOS turns `localhost` into the IPv6 address `::1` first, and nothing listens there.

`odctl list -d` shows every profile and every port it publishes.
