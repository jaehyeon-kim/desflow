# Connector Classes

Sinks, sources, message formats, and the Kafka helper. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## Connectors (Egress)

### desflow.connectors.egress.base.BaseEgress

Base class for all egress providers in the simulation.

Egress providers act as asynchronous bridges that consume processed simulation data (telemetry and events) from a thread-safe internal queue and transmit it to external destinations such as Kafka, databases, or the console.

Attributes:

| Name           | Type   | Description                                                                                                                                                                  |
| -------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `envelope`     | `bool` | False when the provider was added with envelope=False: it writes each event's value alone, and the environment sends it no telemetry record and no queued or started record. |
| `active_tasks` | `int`  | The writes in progress. Raise it before a write and lower it after: the end of the run waits until it is 0.                                                                  |
| `lost_records` | `int`  | The records of this run that the sink gave up on. Add to it when a write fails for good, so that the run fails.                                                              |

#### Methods:

##### run

```python
run(egress_queue)
```

Listens to the internal queue and pushes data to an external sink.

This method should contain an asynchronous loop that polls the provided queue and handles the networking/I/O logic specific to the destination system.

Parameters:

| Name           | Type    | Description                                                            | Default    |
| -------------- | ------- | ---------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing batches of dictionaries to be exported. | *required* |

Raises:

| Type                  | Description                                    |
| --------------------- | ---------------------------------------------- |
| `NotImplementedError` | If the subclass does not override this method. |

Source code in `src/desflow/connectors/egress/base.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Listens to the internal queue and pushes data to an external sink.

    This method should contain an asynchronous loop that polls the
    provided queue and handles the networking/I/O logic specific
    to the destination system.

    Args:
        egress_queue: A thread-safe queue containing batches of
            dictionaries to be exported.

    Raises:
        NotImplementedError: If the subclass does not override this method.
    """
    raise NotImplementedError("Subclasses must implement the run method.")
```

### desflow.connectors.egress.kafka.KafkaEgress

```python
KafkaEgress(
    bootstrap_servers,
    telemetry_topic="sim-telemetry",
    event_topic="sim-events",
    topic_router=None,
    topic_serializers=None,
    default_serializer=None,
    include_stream_type=False,
    topic_policy=None,
    topics=None,
    serializer=None,
    ssl=None,
    sasl_oauth_token_provider=None,
    own_process=True,
    **kwargs,
)
```

Bases: `BaseEgress`

Sends the events and the telemetry of a run to Kafka topics.

When the connection is lost it connects again, after a wait that grows with each try.

By default, data is routed to the `telemetry_topic` or `event_topic` based on its `stream_type`. If a `topic_router` callable is provided, topic selection is delegated to that function instead, allowing for advanced multiplexing (e.g., splitting ML vs. UI events).

Without a `topic_router`, the event and telemetry topics are created at start when they do not exist, with one partition and a replication factor of one. With a router the topics are left to the caller, because only the router knows which ones it uses.

Note

By default `stream_type` is treated as routing metadata and is left out of the published message, because the topic already identifies the stream. `ParquetStorageEgress` keeps `stream_type` as a column, so a downstream filter written against Parquet files matches nothing when it is pointed at a Kafka topic. Set `include_stream_type=True` to keep the field in the message and make both paths carry it.

An event whose `value` holds `__topic__` is sent to the topic it names, and the key is removed from the message. This replaces a `topic_router` for the common case. A `topic_router` wins over `__topic__`, and telemetry always goes to `telemetry_topic`. `topic_policy` and `topics` create the topics, `serializer` and `topics.<topic>.serializer` set the serializers from a mapping, `ssl` and `sasl_oauth_token_provider` build the connection settings from a mapping, and an entry added with `envelope=False` sends the event's value alone as the message. An event whose value is null is then sent as a tombstone: a message with the record's key and a null value, which a compacted topic reads as a delete of that key.

Attributes:

| Name                  | Type                                     | Description                                                 |
| --------------------- | ---------------------------------------- | ----------------------------------------------------------- |
| `bootstrap_servers`   | `str`                                    | Comma-separated list of Kafka brokers.                      |
| `telemetry_topic`     | `str`                                    | The default topic name for telemetry data.                  |
| `event_topic`         | `str`                                    | The default topic name for lifecycle events.                |
| `topic_router`        | `Callable`                               | Optional external logic to determine the topic.             |
| `topic_serializers`   | `Optional[Dict[str, MessageSerializer]]` | Optional mapping of topics to specific serializers.         |
| `default_serializer`  | `Optional[MessageSerializer]`            | Fallback serializer if a topic is not in topic_serializers. |
| `include_stream_type` | `bool`                                   | Whether the published message keeps the stream_type field.  |
| `producer_config`     | `dict`                                   | Configuration dictionary passed to AIOKafkaProducer.        |

Examples:

Defining a custom topic router to split machine learning events from standard telemetry:

```python
def custom_topic_router(data: dict) -> str:
    stream_type = data.get("stream_type")
    if stream_type == "telemetry":
        return "sim-telemetry"

    value = data.get("value", {})
    if isinstance(value, dict):
        event_type = value.get("event_type")
        if event_type == "prediction_request":
            return "shop-predictions"
        elif event_type == "ground_truth":
            return "shop-groundtruth"

    return "shop-lifecycle"

# Pass it to the egress connector
egress = KafkaEgress(
    bootstrap_servers="127.0.0.1:9092",
    topic_router=custom_topic_router
)
```

Initializes the KafkaEgress with topic and connection settings.

Parameters:

| Name                        | Type                                        | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Default           |
| --------------------------- | ------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------- |
| `bootstrap_servers`         | `str`                                       | Comma-separated list of Kafka brokers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | *required*        |
| `telemetry_topic`           | `str`                                       | Destination topic for telemetry stream.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `'sim-telemetry'` |
| `event_topic`               | `str`                                       | Destination topic for event stream.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `'sim-events'`    |
| `topic_router`              | `Optional[Callable[[dict], str]]`           | Optional callable to dynamically route payloads to specific topics.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`            |
| `topic_serializers`         | `Optional[Dict[str, MessageSerializer]]`    | Mapping of target topics to their specific MessageSerializer implementations.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `None`            |
| `default_serializer`        | `Optional[MessageSerializer]`               | The fallback serializer to use if a topic lacks a specific mapping. Defaults to JsonSerializer.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | `None`            |
| `include_stream_type`       | `bool`                                      | Keep stream_type in the published message. Defaults to False, which is the wire format every existing deployment already reads. Turn it on when the same consumer code has to work against both a Kafka topic and Parquet files, since the Parquet writer keeps the field. An Avro serializer only carries the field if the registered schema declares it: both ConfluentAvroSerializer and GlueAvroSerializer encode field by field from the schema, so an undeclared stream_type is dropped without an error rather than failing the send. The Protobuf serializers drop it in the same way. The JSON Schema serializers send it, and refuse the record when the schema does not allow other properties. | `False`           |
| `topic_policy`              | `Any`                                       | How the sink treats its topics when the run starts: a mode word (create, drop_and_create or manual) or a mapping of mode, partitions, replication_factor and topic_configs (a mapping of topic setting to value). create, the default, creates a missing topic with one partition, a replication factor of 1 and no settings, and leaves an existing topic as it is. drop_and_create deletes the topic and creates it again, so each run starts empty. manual creates nothing. The policy covers the event topic and the telemetry topic, and any topic named in topics that sets none of its own.                                                                                                         | `None`            |
| `topics`                    | `Optional[Mapping[str, Mapping[str, Any]]]` | Settings per topic, a mapping of topic name to a mapping with the keys of topic_policy and serializer. A topic named here is created by the sink according to its policy, also when events choose it with __topic__ or a topic_router routes to it.                                                                                                                                                                                                                                                                                                                                                                                                                                                        | `None`            |
| `serializer`                | `Any`                                       | The serializer for every topic that topics or topic_serializers gives none, in place of default_serializer: a mapping {type, ...} that build_serializer builds, or a serializer object. The mapping's type is confluent_avro, confluent_json_schema, confluent_protobuf, glue_avro, glue_json_schema or glue_protobuf; the other keys are those of build_serializer.                                                                                                                                                                                                                                                                                                                                       | `None`            |
| `ssl`                       | `Optional[Mapping[str, Any]]`               | The keys cafile, certfile, keyfile and password, passed to aiokafka.helpers.create_ssl_context. The result is the producer's ssl_context; set security_protocol to SSL or SASL_SSL as well.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `None`            |
| `sasl_oauth_token_provider` | `Any`                                       | {type: aws_msk_iam, region: <region>} builds the token provider for Amazon MSK IAM, which needs the package aws-msk-iam-sasl-signer-python; a token provider object is used as it is. Set security_protocol to SASL_SSL and sasl_mechanism to OAUTHBEARER as well.                                                                                                                                                                                                                                                                                                                                                                                                                                         | `None`            |
| `own_process`               | `bool`                                      | Whether the sink moves to a process of its own when the run makes records fast: 20,000 of them within 2 seconds, or as many that wait for the sink. The model and the sink then use a processor each. It stays in the run's process when the computer has one processor, on Windows, and when a setting is a function or an object, such as a topic_router or a serializer that is not given as a mapping. False keeps it there always.                                                                                                                                                                                                                                                                    | `True`            |
| `**kwargs`                  | `Any`                                       | Additional overrides for the AIOKafkaProducer configuration.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `{}`              |

Raises:

| Type          | Description                                                                                                               |
| ------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `ValueError`  | If a policy, serializer, ssl or token provider setting is malformed, or serializer and default_serializer are both given. |
| `ImportError` | If sasl_oauth_token_provider asks for aws_msk_iam and aws-msk-iam-sasl-signer-python is not installed.                    |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(
    self,
    bootstrap_servers: str,
    telemetry_topic: str = "sim-telemetry",
    event_topic: str = "sim-events",
    topic_router: Optional[Callable[[dict], str]] = None,
    topic_serializers: Optional[Dict[str, MessageSerializer]] = None,
    default_serializer: Optional[MessageSerializer] = None,
    include_stream_type: bool = False,
    topic_policy: Any = None,
    topics: Optional[Mapping[str, Mapping[str, Any]]] = None,
    serializer: Any = None,
    ssl: Optional[Mapping[str, Any]] = None,
    sasl_oauth_token_provider: Any = None,
    own_process: bool = True,
    **kwargs: Any,
):
    """
    Initializes the KafkaEgress with topic and connection settings.

    Args:
        bootstrap_servers: Comma-separated list of Kafka brokers.
        telemetry_topic: Destination topic for telemetry stream.
        event_topic: Destination topic for event stream.
        topic_router: Optional callable to dynamically route payloads to specific topics.
        topic_serializers: Mapping of target topics to their specific `MessageSerializer` implementations.
        default_serializer: The fallback serializer to use if a topic lacks a specific mapping. Defaults to `JsonSerializer`.
        include_stream_type: Keep `stream_type` in the published message. Defaults to
            False, which is the wire format every existing deployment already reads.
            Turn it on when the same consumer code has to work against both a Kafka
            topic and Parquet files, since the Parquet writer keeps the field.
            An Avro serializer only carries the field if the registered schema
            declares it: both `ConfluentAvroSerializer` and `GlueAvroSerializer`
            encode field by field from the schema, so an undeclared `stream_type`
            is dropped without an error rather than failing the send.
            The Protobuf serializers drop it in the same way. The JSON Schema
            serializers send it, and refuse the record when the schema does not
            allow other properties.
        topic_policy: How the sink treats its topics when the run starts: a mode word
            (`create`, `drop_and_create` or `manual`) or a mapping of `mode`,
            `partitions`, `replication_factor` and `topic_configs` (a mapping of
            topic setting to value). `create`, the default, creates a missing
            topic with one partition, a replication factor of 1 and no settings,
            and leaves an existing topic as it is. `drop_and_create` deletes the
            topic and creates it again, so each run starts empty. `manual`
            creates nothing. The policy covers the event topic and the telemetry
            topic, and any topic named in `topics` that sets none of its own.
        topics: Settings per topic, a mapping of topic name to a mapping with the
            keys of `topic_policy` and `serializer`. A topic named here is
            created by the sink according to its policy, also when events choose
            it with `__topic__` or a `topic_router` routes to it.
        serializer: The serializer for every topic that `topics` or
            `topic_serializers` gives none, in place of `default_serializer`: a
            mapping `{type, ...}` that `build_serializer` builds, or a serializer
            object. The mapping's `type` is `confluent_avro`,
            `confluent_json_schema`, `confluent_protobuf`, `glue_avro`,
            `glue_json_schema` or `glue_protobuf`; the other keys are those of
            `build_serializer`.
        ssl: The keys `cafile`, `certfile`, `keyfile` and `password`, passed to
            `aiokafka.helpers.create_ssl_context`. The result is the producer's
            `ssl_context`; set `security_protocol` to `SSL` or `SASL_SSL` as well.
        sasl_oauth_token_provider: `{type: aws_msk_iam, region: <region>}` builds
            the token provider for Amazon MSK IAM, which needs the package
            `aws-msk-iam-sasl-signer-python`; a token provider object is used as
            it is. Set `security_protocol` to `SASL_SSL` and `sasl_mechanism` to
            `OAUTHBEARER` as well.
        own_process: Whether the sink moves to a process of its own when the run
            makes records fast: 20,000 of them within 2 seconds, or as many that
            wait for the sink. The model and the sink then use a processor each.
            It stays in the run's process when the computer has one processor, on
            Windows, and when a setting is a function or an object, such as a
            `topic_router` or a serializer that is not given as a mapping. False
            keeps it there always.
        **kwargs: Additional overrides for the AIOKafkaProducer configuration.

    Raises:
        ValueError: If a policy, serializer, `ssl` or token provider setting is
            malformed, or `serializer` and `default_serializer` are both given.
        ImportError: If `sasl_oauth_token_provider` asks for `aws_msk_iam` and
            `aws-msk-iam-sasl-signer-python` is not installed.
    """
    self.own_process = own_process
    # What the sink of another process is built from
    self._arguments: Dict[str, Any] = {
        "bootstrap_servers": bootstrap_servers,
        "telemetry_topic": telemetry_topic,
        "event_topic": event_topic,
        "topic_router": topic_router,
        "topic_serializers": topic_serializers,
        "default_serializer": default_serializer,
        "include_stream_type": include_stream_type,
        "topic_policy": topic_policy,
        "topics": topics,
        "serializer": serializer,
        "ssl": ssl,
        "sasl_oauth_token_provider": sasl_oauth_token_provider,
        "own_process": False,
        **kwargs,
    }
    self.telemetry_topic = telemetry_topic
    self.event_topic = event_topic
    self.topic_router = topic_router
    self.include_stream_type = include_stream_type

    self.topic_policy = read_topic_policy(topic_policy)
    self.topics: Dict[str, Dict[str, Any]] = {}
    # Initialize serializers in a backward-compatible way
    self.topic_serializers = dict(topic_serializers or {})
    if serializer is not None and default_serializer is not None:
        raise ValueError("give serializer or default_serializer, not both")
    if isinstance(serializer, Mapping):
        serializer = build_serializer(serializer)
    self.default_serializer = serializer or default_serializer or JsonSerializer()
    for name, settings in (topics or {}).items():
        if settings is not None and not isinstance(settings, Mapping):
            raise ValueError(
                f"topics.{name} must be a mapping of partitions, "
                f"replication_factor, topic_configs and serializer, got "
                f"{settings!r}"
            )
        settings = dict(settings or {})
        per_topic = settings.pop("serializer", None)
        read_topic_policy(settings, f"topics.{name}")
        self.topics[str(name)] = settings
        if per_topic is not None:
            if name in self.topic_serializers:
                raise ValueError(
                    f"topics.{name}.serializer and topic_serializers both give "
                    f"a serializer for '{name}'"
                )
            self.topic_serializers[str(name)] = (
                build_serializer(per_topic)
                if isinstance(per_topic, Mapping)
                else per_topic
            )

    kwargs = with_security(kwargs, ssl, sasl_oauth_token_provider)

    # High-performance defaults for 100k/sec
    self.producer_config = {
        "bootstrap_servers": bootstrap_servers,
        "linger_ms": 10,  # Batch messages for 10ms before sending
        "compression_type": "lz4",  # Fast compression for high volume
        "max_batch_size": 131072,  # 128KB batch size
        **kwargs,
    }
    self._built = self._settings()
```

#### Attributes

##### held_records

```python
held_records
```

The records the sink has taken and the broker has not confirmed.

#### Methods:

##### run

```python
run(egress_queue)
```

The main execution loop that consumes the egress queue and publishes to Kafka.

This method maintains a persistent connection to Kafka. If the connection is lost, it implements an exponential backoff retry strategy. It polls the internal `egress_queue` for batches of data, determines the target topic based on the 'stream_type', and performs asynchronous sends using the configured serializers, which run in a worker thread. A record that its serializer refuses, with a `SerializationError`, a value error or a `SchemaRegistryError` with a 4xx status other than a throttled call, is skipped with a warning that names its key and the reason, and the rest of the batch is sent. A record that Kafka refuses (larger than `max_request_size`, or for a topic Kafka does not have or refuses) is skipped the same way, and a `topic_router` that returns None drops its record. Any other error of a send or a delivery, such as a broker that restarts, restarts the producer, and the records of the batch the broker has not confirmed are sent again first; a record that was on its way at the error can arrive twice. A registry that fails for a time (a 5xx status, a throttled call, a timeout or a lost connection) keeps the batch, which is tried again after a longer wait. A registry that refuses the sink's credentials or access (a 401 or 403 status, or the Glue error `AccessDeniedException`) ends the task with that error, and nothing of that batch is sent.

Parameters:

| Name           | Type    | Description                                                                                           | Default    |
| -------------- | ------- | ----------------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing lists of dictionaries or Pydantic models generated by the EgressMixIn. | *required* |

Raises:

| Type                  | Description                                               |
| --------------------- | --------------------------------------------------------- |
| `SchemaRegistryError` | If the registry refuses the sink's credentials or access. |

Note

The loop exits gracefully upon receiving an `asyncio.CancelledError`, ensuring the Kafka producer is stopped correctly.

Source code in `src/desflow/connectors/egress/kafka.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    The main execution loop that consumes the egress queue and publishes to Kafka.

    This method maintains a persistent connection to Kafka. If the connection
    is lost, it implements an exponential backoff retry strategy. It polls
    the internal `egress_queue` for batches of data, determines the target
    topic based on the 'stream_type', and performs asynchronous sends using
    the configured serializers, which run in a worker thread. A record that its
    serializer refuses, with a `SerializationError`, a value error or a
    `SchemaRegistryError` with a 4xx status other than a throttled call, is
    skipped with a warning that names its key and the reason, and the rest of
    the batch is sent. A record that Kafka refuses (larger than
    `max_request_size`, or for a topic Kafka does not have or refuses) is
    skipped the same way, and a `topic_router` that returns None drops its
    record. Any other error of a send or a delivery, such as a broker that
    restarts, restarts the producer, and the records of the batch the broker has
    not confirmed are sent again first; a record that was on its way at the error
    can arrive twice. A registry that fails for a time (a 5xx status, a
    throttled call, a timeout or a lost connection) keeps the batch, which is
    tried again after a longer wait. A registry that refuses the sink's
    credentials or access (a 401 or 403 status, or the Glue error
    `AccessDeniedException`) ends the task with that error, and nothing of that
    batch is sent.

    Args:
        egress_queue: A thread-safe queue containing lists of dictionaries
            or Pydantic models generated by the EgressMixIn.

    Raises:
        SchemaRegistryError: If the registry refuses the sink's credentials or
            access.

    Note:
        The loop exits gracefully upon receiving an `asyncio.CancelledError`,
        ensuring the Kafka producer is stopped correctly.
    """
    # A broker that is down at the start refuses the topic policy. It is applied
    # again once the producer connects and before the first batch is sent, never
    # after that: a `drop_and_create` would delete the records of the run.
    topics_failed = False
    # The records of a batch that a broker error interrupted, sent again first
    unsent: List[Message] = []
    self._unsent, self._sending, self._encoding = unsent, None, 0
    self._returned = deque()
    # The process the sink moves to, and the records taken since `since`
    worker: Optional[Worker] = None
    # The error that ended the sink there: that one ends on what no wait fixes
    ended: Optional[BaseException] = None
    may_move, since = self._may_work_apart(), time.monotonic()
    self._took = 0
    if not self._topics_are_made and (self.topic_router is None or self.topics):
        topics_failed = await asyncio.to_thread(self._create_topics)

    backoff = 1.0
    max_backoff = 60.0

    while True:
        try:
            producer = AIOKafkaProducer(**self.producer_config)
            try:
                # Started inside the try, so a failed start also closes the
                # producer: aiokafka leaves it open otherwise.
                await producer.start()
                logger.info("Kafka Egress producer connected successfully.")
                backoff = 1.0  # Reset backoff on successful connection
                # aiokafka tries a send again by itself and says nothing for 40 s,
                # so from here on the run waits as for a broker that is away
                self._away = True
                delay = FIRST_DELAY
                for attempt in range(TOPIC_POLICY_RETRIES):
                    if not topics_failed:
                        break
                    topics_failed = await asyncio.to_thread(self._create_topics)
                    if topics_failed and attempt < TOPIC_POLICY_RETRIES - 1:
                        await asyncio.sleep(delay)
                        delay = next_delay(delay)
                if topics_failed:
                    # The sink sends to the topics as they are, as it did when
                    # one try failed. The policy is not tried again, so a
                    # reconnect never runs a `drop_and_create` after a record
                    # was sent.
                    logger.warning(
                        "The topic policy of the Kafka sink failed %d times; "
                        "sending to the topics as they are.",
                        TOPIC_POLICY_RETRIES + 1,
                    )
                    topics_failed = False

                sending = self._sending = _Sending(self, producer)
                while True:
                    with self._writing():
                        try:
                            idle = await self._send_next(
                                egress_queue, sending, unsent
                            )
                            if may_move:
                                behind = egress_queue.qsize() * self._size
                                fast = self._took >= _MANY_RECORDS
                                now = time.monotonic()
                                if behind >= _MANY_RECORDS or (
                                    fast and now - since <= _FAST_SECONDS
                                ):
                                    worker = self._start_worker()
                                    may_move = False
                                elif fast:
                                    since, self._took = now, 0
                            if worker is not None:
                                worker.hear()
                                if worker.gone:
                                    logger.info(
                                        "The Kafka sink stays in the run's "
                                        "process: %s",
                                        worker.error,
                                    )
                                    worker.end()
                                    worker = None
                                elif worker.ready:
                                    await sending.flush()
                                    self._hold(False)
                                    break
                        except (Exception, asyncio.CancelledError) as error:
                            self._keep(sending, unsent, error)
                            raise
                    if idle:
                        # Yield to the loop if the queue is empty
                        await asyncio.sleep(0.001)
            finally:
                await producer.stop()
            if worker is not None:
                moved, worker = worker, None
                try:
                    await self._relay(egress_queue, moved)
                finally:
                    ended = moved.error

        except asyncio.CancelledError:
            if worker is not None:
                worker.end()
            logger.info("Kafka Egress shut down requested. Exiting loop.")
            self._warn_dropped(unsent, *self._returned)
            self._hold(False)
            break
        except Exception as e:
            if e is ended or refuses_access(e):
                self._hold(False)
                raise
            logger.error(
                f"Kafka Egress connection failed: {e}. Retrying in {backoff} seconds..."
            )
            try:
                await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                if worker is not None:
                    worker.end()
                self._warn_dropped(unsent, *self._returned)
                self._hold(False)
                raise
            backoff = min(backoff * 2, max_backoff)
```

### desflow.connectors.egress.local.ConsoleEgress

```python
ConsoleEgress(format='log')
```

Bases: `BaseEgress`

Local egress provider that outputs simulation data to the console.

This connector serves as a debugging and local development tool. The `log` format logs each batch, distinguishing telemetry metrics from discrete events by prefixes. The `json` format writes each record to stdout as one JSON line, with its `stream_type`, for a pipe such as `jq`.

Chooses how records are written.

Parameters:

| Name     | Type                     | Description                                                                                                                                                        | Default |
| -------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------- |
| `format` | `Literal['log', 'json']` | log logs each batch at INFO level, one prefixed line per record. json writes one JSON line per record to stdout at any log level, because it is output, not a log. | `'log'` |

Raises:

| Type         | Description                        |
| ------------ | ---------------------------------- |
| `ValueError` | If format is neither log nor json. |

Source code in `src/desflow/connectors/egress/local.py`

```python
def __init__(self, format: Literal["log", "json"] = "log"):
    """
    Chooses how records are written.

    Args:
        format: `log` logs each batch at INFO level, one prefixed line per
            record. `json` writes one JSON line per record to stdout at any
            log level, because it is output, not a log.

    Raises:
        ValueError: If `format` is neither `log` nor `json`.
    """
    if format not in _FORMATS:
        raise ValueError(f"format must be log or json, got {format!r}")
    self.format = format
```

#### Methods:

##### run

```python
run(egress_queue)
```

Continuously polls the egress queue and writes each batch.

This method implements an asynchronous polling loop. It extracts batches from the internal queue. With the `json` format it writes each batch to stdout in one write, one JSON line per record as published. With the `log` format it writes each batch with one log call at INFO level, one line per record, each line starting with a prefix:

- \[TEL\]: Telemetry data (e.g., resource utilization, queue lengths).
- \[EVT\]: Event data (e.g., task lifecycle transitions).
- \[LBL\]: Ground-truth records, on a sink added with `when: labels`.

One call per batch rather than per record costs far less (issue #24), so the logging format's prefix, such as the time and level, appears on the first line of each batch only.

Parameters:

| Name           | Type    | Description                                                                                  | Default    |
| -------------- | ------- | -------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing lists of dictionaries (batches) generated by the EgressMixIn. | *required* |

Note

If the queue is empty, the method yields control to the asyncio event loop for a short duration to prevent CPU pinning.

Source code in `src/desflow/connectors/egress/local.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Continuously polls the egress queue and writes each batch.

    This method implements an asynchronous polling loop. It extracts batches
    from the internal queue. With the `json` format it writes each batch to
    stdout in one write, one JSON line per record as published. With the
    `log` format it writes each batch with one log call at INFO
    level, one line per record, each line starting with a prefix:
    - [TEL]: Telemetry data (e.g., resource utilization, queue lengths).
    - [EVT]: Event data (e.g., task lifecycle transitions).
    - [LBL]: Ground-truth records, on a sink added with `when: labels`.

    One call per batch rather than per record costs far less (issue #24), so
    the logging format's prefix, such as the time and level, appears on the
    first line of each batch only.

    Args:
        egress_queue: A thread-safe queue containing lists of dictionaries
            (batches) generated by the EgressMixIn.

    Note:
        If the queue is empty, the method yields control to the asyncio
        event loop for a short duration to prevent CPU pinning.
    """
    self._stdout_closed = False
    self._stopped = False
    self.active_tasks = 0
    turn = _turns.setdefault(asyncio.get_running_loop(), asyncio.Lock())
    try:
        while True:
            if not egress_queue.qsize():
                # Yield to the event loop
                await asyncio.sleep(0.1)
                continue
            # In a thread, because a reader that has paused, such as `less`, holds
            # the write, and the other sinks share this loop. It counts as in
            # progress before it takes a batch, so the end of the run waits for it
            self.active_tasks = 1
            try:
                async with turn:
                    await run_in_daemon_thread(self._write_waiting, egress_queue)
            finally:
                self.active_tasks = 0
    finally:
        self._stopped = True
```

### desflow.connectors.egress.postgres.PostgresEgress

```python
PostgresEgress(
    connection_dsn,
    table_name=None,
    upsert_keys=None,
    tables=None,
    table_policy="create",
    **kwargs,
)
```

Bases: `BaseEgress`

Asynchronous egress provider for persisting simulation data to PostgreSQL.

This connector handles long-term storage of simulation results or continuous generation of relational CDC data, performing bulk inserts of batched data into a specified PostgreSQL table using asyncpg.

Batches that wait in the queue are written together in one transaction, with COPY where the table takes it. When that write fails, they are written one at a time, so only the batch with the bad record is lost.

By default a record whose key already exists is skipped (`ON CONFLICT DO NOTHING`). Name the key columns in `upsert_keys` to update the existing row instead, which a simulation needs when it changes rows it wrote earlier, such as an order moving from processing to shipped.

A payload field `__table__` names the table of that event, and is removed from the row. An entry writes the events of its own `table_name` and ignores the others, so one entry per table, all fed by the same events, splits a stream into tables. Names are compared as PostgreSQL reads them: `Orders` and `public.orders` are the table `orders`. A sink warns once about a `__table__` that no PostgresEgress of the process writes, which is usually a misspelt name. An entry with `upsert_keys` is keyed: it skips an event with a null or missing key column, and logs one warning at the end of each batch with the count. Before 1.0.0 such an event stopped the batch with an error.

An ISO time string bound for a timestamp or date column is converted to a `datetime` or `date` first, because asyncpg rejects the string itself.

Tables named in `tables` are created at start when they do not exist, so a run needs no separate schema step.

An event's row also carries the record's `key` as `event_id`, and its `task` and `instance`, unless the payload has fields of those names. A ground-truth record, sent to a sink added with `when: labels`, is written as `sim_ts`, `timestamp`, `path`, `old`, `new` and `label`, the last three as JSON text.

Examples:

Updating orders as their status changes:

```python
egress = PostgresEgress(
    "postgresql://user:password@127.0.0.1:5432/db",
    table_name="orders",
    upsert_keys=["order_id"],
)
```

Creating the table at start, in the shape a YAML file gives:

```python
egress = PostgresEgress(
    "postgresql://user:password@127.0.0.1:5432/db",
    tables={
        "orders": {
            "columns": {"order_id": "INT", "status": "TEXT"},
            "primary_key": ["order_id"],
        }
    },
)
```

Initializes the PostgresEgress with connection details.

Parameters:

| Name             | Type             | Description                                                                                                                                                                                                                                                                                   | Default                                                                                                                                                                                         |
| ---------------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connection_dsn` | `str`            | PostgreSQL connection string (DSN).                                                                                                                                                                                                                                                           | *required*                                                                                                                                                                                      |
| `table_name`     | \`str            | None\`                                                                                                                                                                                                                                                                                        | Target table for simulation records. Defaults to the one table in tables when it names exactly one, and to "simulation_data" when tables is not given.                                          |
| `upsert_keys`    | \`list[str]      | str                                                                                                                                                                                                                                                                                           | None\`                                                                                                                                                                                          |
| `tables`         | \`dict[str, Any] | None\`                                                                                                                                                                                                                                                                                        | Optional tables to create at start when they do not exist. Each table name maps to columns, a mapping of column name to SQL type, and an optional primary_key, a column name or a list of them. |
| `table_policy`   | `str`            | What the sink does about the tables in tables when the run starts. create, the default, creates the schema of a qualified name (CREATE SCHEMA IF NOT EXISTS) and the table when they do not exist. drop_and_create also drops the table first (DROP TABLE IF EXISTS). manual creates nothing. | `'create'`                                                                                                                                                                                      |
| `**kwargs`       | `Any`            | Additional connection pool arguments for asyncpg.                                                                                                                                                                                                                                             | `{}`                                                                                                                                                                                            |

Raises:

| Type         | Description                                                                                                                                                         |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If a tables entry is malformed, if table_policy is not one of its three words, or if tables names several tables and table_name does not say which one to write to. |

Source code in `src/desflow/connectors/egress/postgres.py`

```python
def __init__(
    self,
    connection_dsn: str,
    table_name: str | None = None,
    upsert_keys: list[str] | str | None = None,
    tables: dict[str, Any] | None = None,
    table_policy: str = "create",
    **kwargs: Any,
):
    """
    Initializes the PostgresEgress with connection details.

    Args:
        connection_dsn: PostgreSQL connection string (DSN).
        table_name: Target table for simulation records. Defaults to the one
            table in `tables` when it names exactly one, and to
            "simulation_data" when `tables` is not given.
        upsert_keys: Optional key columns, a list or one column name. When given, a record whose key
            already exists updates that row's other columns, and the columns
            need a unique index or constraint. When None, such a record is
            skipped.
        tables: Optional tables to create at start when they do not exist. Each
            table name maps to `columns`, a mapping of column name to SQL type,
            and an optional `primary_key`, a column name or a list of them.
        table_policy: What the sink does about the tables in `tables` when the
            run starts. `create`, the default, creates the schema of a qualified
            name (`CREATE SCHEMA IF NOT EXISTS`) and the table when they do not
            exist. `drop_and_create` also drops the table first
            (`DROP TABLE IF EXISTS`). `manual` creates nothing.
        **kwargs: Additional connection pool arguments for asyncpg.

    Raises:
        ValueError: If a `tables` entry is malformed, if `table_policy` is not one
            of its three words, or if `tables` names several tables and
            `table_name` does not say which one to write to.
    """
    if table_policy not in TABLE_POLICIES:
        raise ValueError(
            f"table_policy '{table_policy}' is not one of {', '.join(TABLE_POLICIES)}"
        )
    self.table_policy = table_policy
    self.tables: dict[str, tuple[dict[str, str], list[str]]] = {
        str(name): _table_spec(str(name), spec)
        for name, spec in (tables or {}).items()
    }
    if table_name is None:
        if len(self.tables) > 1:
            raise ValueError(
                f"tables names {sorted(self.tables)}; set table_name to the one "
                "this egress writes to"
            )
        table_name = next(iter(self.tables), "simulation_data")
    self.dsn = connection_dsn
    self.table_name = table_name
    if isinstance(upsert_keys, str):
        upsert_keys = [upsert_keys]
    self.upsert_keys = list(upsert_keys) if upsert_keys else None
    self.kwargs = kwargs
    self.pool: asyncpg.Pool | None = None
    self.valid_columns: set[str] = set()
    self.time_columns: dict[str, str] = {}
    # The schemas that `_writes` compares a routed name in, until the sink
    # connects and reads them from the database's `search_path`
    self.table_schema = "public"
    self.bare_schema = "public"
    # Whether `table_schema` and `bare_schema` are read from the database yet
    self._resolved = False
    self._unrouted_warned: set[str] = set()
    # Names that no table of this sink matched while another sink was starting
    self._unrouted_pending: set[str] = set()
    self._forget_table()
```

#### Methods:

##### run

```python
run(egress_queue)
```

Main execution loop for PostgreSQL data persistence.

If PostgreSQL does not answer at start, the sink retries with a back-off that grows to one minute, as the Kafka sinks do. An error that no wait fixes, such as a table definition the server refuses, ends the task at once.

Parameters:

| Name           | Type    | Description                                                | Default    |
| -------------- | ------- | ---------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing batches of simulation data. | *required* |

Raises:

| Type            | Description                                                                  |
| --------------- | ---------------------------------------------------------------------------- |
| `ValueError`    | If a column in upsert_keys is not in the table.                              |
| `PostgresError` | If the server refuses a setting, such as the password or a table definition. |

Source code in `src/desflow/connectors/egress/postgres.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Main execution loop for PostgreSQL data persistence.

    If PostgreSQL does not answer at start, the sink retries with a back-off that
    grows to one minute, as the Kafka sinks do. An error that no wait fixes, such
    as a table definition the server refuses, ends the task at once.

    Args:
        egress_queue: A thread-safe queue containing batches of simulation data.

    Raises:
        ValueError: If a column in `upsert_keys` is not in the table.
        asyncpg.PostgresError: If the server refuses a setting, such as the
            password or a table definition.
    """
    # Schemas read in an earlier run may have changed, so other sinks wait for
    # this one to read them again
    self._resolved = False
    PostgresEgress._writers.add(self)
    try:
        await connect_with_retry(
            self._init_pool,
            self._close_pool,
            "PostgresEgress",
            is_temporary_postgres_error,
        )
        await self._write_forever(egress_queue)
    finally:
        PostgresEgress._writers.discard(self)
        # A sink that ends before it read its schema no longer holds back the
        # names the other sinks kept
        for writer in list(PostgresEgress._writers):
            writer._check_unrouted()
        await self._close_pool()
```

### desflow.connectors.egress.redis.RedisEgress

```python
RedisEgress(url, stream_name='simulation_data', **kwargs)
```

Bases: `BaseEgress`

Sends the events and the telemetry of a run to Redis Streams.

This connector utilizes `redis.asyncio` for asynchronous I/O and publishes batched simulation results (events and telemetry) to Redis Streams (`XADD`) for real-time consumers. A batch of fewer than 100 records is one transaction (`MULTI`) of `XADD` commands. A larger one is added by a Lua script (`EVAL`), and such batches that wait are written in one transaction, up to 5,000 records. A server that refuses the script gets every batch as `XADD` commands.

By default, it uses a unified stream, but supports dynamic stream multiplexing by reading the `__stream__` key from the data payloads.

Attributes:

| Name          | Type    | Description                                                               |
| ------------- | ------- | ------------------------------------------------------------------------- |
| `url`         | `str`   | The connection URL for the Redis server (e.g., redis://127.0.0.1:6379/0). |
| `stream_name` | `str`   | The default target Redis Stream name.                                     |
| `client`      | \`Redis | None\`                                                                    |
| `**kwargs`    | \`Redis | None\`                                                                    |

Initializes the RedisEgress with topic and connection settings.

Parameters:

| Name          | Type  | Description                                            | Default             |
| ------------- | ----- | ------------------------------------------------------ | ------------------- |
| `url`         | `str` | Redis connection URL (e.g., redis://127.0.0.1:6379/0). | *required*          |
| `stream_name` | `str` | Target Redis Stream name.                              | `'simulation_data'` |
| `**kwargs`    | `Any` | Additional arguments for redis.from_url.               | `{}`                |

Source code in `src/desflow/connectors/egress/redis.py`

```python
def __init__(self, url: str, stream_name: str = "simulation_data", **kwargs: Any):
    """
    Initializes the RedisEgress with topic and connection settings.

    Args:
        url: Redis connection URL (e.g., redis://127.0.0.1:6379/0).
        stream_name: Target Redis Stream name.
        **kwargs: Additional arguments for `redis.from_url`.
    """
    self.url = url
    self.stream_name = stream_name
    self.kwargs = kwargs
    self.client: redis.Redis | None = None
    # Whether the server runs scripts, as far as is known
    self._scripts = True
```

#### Methods:

##### run

```python
run(egress_queue)
```

The main execution loop that consumes the egress queue and publishes to Redis.

This method maintains a connection to Redis and adds each batch with a script or with a pipeline of `XADD` commands. A `__stream__` that is not text is warned about and ignored. A `TypeError` from redis-py, which refuses a keyword setting such as a misspelt `socket_timeout` when it makes the connection, ends the task, because no wait fixes it. While Redis cannot be reached, the batches are kept and written again after a wait of one second, then longer, up to one minute. A batch whose answer was lost can then arrive twice. Any other error is logged and the sink goes on with the next batch. Once the run has ended, the first failure drops what waits.

Parameters:

| Name           | Type    | Description                                                                                           | Default    |
| -------------- | ------- | ----------------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing lists of dictionaries or Pydantic models generated by the EgressMixIn. | *required* |

Source code in `src/desflow/connectors/egress/redis.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    The main execution loop that consumes the egress queue and publishes to Redis.

    This method maintains a connection to Redis and adds each batch with a
    script or with a pipeline of `XADD` commands. A `__stream__` that is not
    text is warned about and ignored. A `TypeError` from redis-py, which refuses
    a keyword setting such as a misspelt `socket_timeout` when it makes the
    connection, ends the task, because no wait fixes it. While Redis cannot be
    reached, the batches are kept and written again after a wait of one second, then
    longer, up to one minute. A batch whose answer was lost can then arrive twice.
    Any other error is logged and the sink goes on with the next batch. Once the run
    has ended, the first failure drops what waits.

    Args:
        egress_queue: A thread-safe queue containing lists of dictionaries
            or Pydantic models generated by the EgressMixIn.
    """
    self._scripts = True
    try:
        await self._init_client()
        await self._write_forever(egress_queue)
    finally:
        await self._close_client()
```

### desflow.connectors.egress.storage.JsonlStorageEgress

```python
JsonlStorageEgress(
    default_path=None, filesystem=None, path_router=None
)
```

Bases: `BaseEgress`

Writes the events of a run to JSONL files, on a disk or in object storage.

This connector uses PyArrow's Virtual File System (VFS) to write data to local disks, S3-compatible storage such as AWS S3 or SeaweedFS, Google Cloud Storage or Azure Blob Storage. It writes a uniquely named file for every batch, so no two writes go to the same file and a file, once written, is never changed.

By default, events are appended to the `default_path` as flat rows: each event's `value` mapping is unpacked into top-level fields, and telemetry is left out. If a `path_router` callable is provided, destination logic is delegated to that function, allowing for advanced multiplexing (e.g., splitting logs vs. errors) or dynamically dropping specific records by returning `None`. Records are then written as the router leaves them.

An event whose `value` holds `__path__`, a file path such as `packed/orders.jsonl`, is written to that path, and the key is removed from the row. This replaces a `path_router` for the common case. A `path_router` wins over `__path__`, and a record with no `__path__` goes to `default_path`. The folder of each path is created. With `envelope=False` on the entry, the row is the event's `value` alone.

Attributes:

| Name           | Type                 | Description                                                                                                 |
| -------------- | -------------------- | ----------------------------------------------------------------------------------------------------------- |
| `default_path` | `Optional[str]`      | The fallback destination path if no router is provided.                                                     |
| `filesystem`   | `Optional[Any]`      | A PyArrow FileSystem instance, or the mapping it is built from when the run starts. Defaults to local disk. |
| `path_router`  | `Optional[Callable]` | Optional logic to dynamically route or drop payloads.                                                       |

Examples:

Routing errors to a specific file and dropping meaningless metrics:

```python
def custom_log_router(data: dict) -> str | None:
    # Drop lag metrics
    if data.get("path_id") == "system.simulation.lag_seconds":
        return None

    # Route errors to a separate JSONL file
    if data.get("status") == "error":
        return "data/error_logs.jsonl"

    return "data/standard_logs.jsonl"

egress = JsonlStorageEgress(path_router=custom_log_router)
```

Initializes the JsonlStorageEgress with routing and VFS settings.

Parameters:

| Name           | Type                                        | Description                                                                                                                                                                                                                                                                    | Default |
| -------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------- |
| `default_path` | `Optional[str]`                             | The target file path prefix (e.g., "data/logs.jsonl"), used when no router is given. Only events are written there, with their value mapping unpacked into top-level fields.                                                                                                   | `None`  |
| `filesystem`   | `Optional[Any]`                             | An instantiated PyArrow FileSystem (e.g., fs.S3FileSystem()), or a mapping such as {"type": "s3", "endpoint_override": ...} that is built into one when the run starts. If None, defaults to fs.LocalFileSystem(). The destination folder is created on the first write to it. | `None`  |
| `path_router`  | `Optional[Callable[[dict], Optional[str]]]` | A function taking a dict payload and returning a string path, or None to drop the record.                                                                                                                                                                                      | `None`  |

Raises:

| Type          | Description                                      |
| ------------- | ------------------------------------------------ |
| `ImportError` | If pyarrow is not installed (the parquet extra). |

Source code in `src/desflow/connectors/egress/storage.py`

```python
def __init__(
    self,
    default_path: Optional[str] = None,
    filesystem: Optional[Any] = None,
    path_router: Optional[Callable[[dict], Optional[str]]] = None,
):
    """
    Initializes the JsonlStorageEgress with routing and VFS settings.

    Args:
        default_path: The target file path prefix (e.g., "data/logs.jsonl"),
            used when no router is given. Only events are written there, with
            their `value` mapping unpacked into top-level fields.
        filesystem: An instantiated PyArrow FileSystem (e.g., `fs.S3FileSystem()`),
            or a mapping such as `{"type": "s3", "endpoint_override": ...}` that
            is built into one when the run starts. If None, defaults to
            `fs.LocalFileSystem()`. The destination folder is created on the
            first write to it.
        path_router: A function taking a dict payload and returning a string path,
            or None to drop the record.

    Raises:
        ImportError: If pyarrow is not installed (the `parquet` extra).
    """
    require_packages("JsonlStorageEgress", "parquet", "pyarrow")
    _check_filesystem(filesystem)
    self.default_path = default_path
    self.filesystem = filesystem
    self.path_router = path_router
    self._folders: set = set()
```

#### Methods:

##### run

```python
run(egress_queue)
```

The main execution loop that consumes the egress queue and writes JSONL chunks.

This loop continuously polls the internal `egress_queue` for data batches. When a batch is received, it offloads the synchronous PyArrow file I/O operations to a background thread to prevent blocking the asyncio event loop.

Parameters:

| Name           | Type    | Description                                                                                        | Default    |
| -------------- | ------- | -------------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing batches of dictionaries generated by the environment's EgressMixIn. | *required* |

Raises:

| Type          | Description                                |
| ------------- | ------------------------------------------ |
| `ImportError` | If the 'pyarrow' package is not installed. |

Note

The loop ends with an `asyncio.CancelledError`. Teardown waits for the write under way before it cancels the loop, unless the write takes longer than the stall limit.

Source code in `src/desflow/connectors/egress/storage.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    The main execution loop that consumes the egress queue and writes JSONL chunks.

    This loop continuously polls the internal `egress_queue` for data batches.
    When a batch is received, it offloads the synchronous PyArrow file I/O operations
    to a background thread to prevent blocking the asyncio event loop.

    Args:
        egress_queue: A thread-safe queue containing batches of dictionaries
            generated by the environment's EgressMixIn.

    Raises:
        ImportError: If the 'pyarrow' package is not installed.

    Note:
        The loop ends with an `asyncio.CancelledError`. Teardown waits for the
        write under way before it cancels the loop, unless the write takes
        longer than the stall limit.
    """
    try:
        from pyarrow import fs
    except ImportError:
        raise ImportError("pyarrow is required. pip install desflow[parquet]")

    self.filesystem = _build_filesystem(self.filesystem, fs)
    self._start_run()
    ahead = WriteAhead(
        self,
        egress_queue,
        self._prepare_batch,
        self._write_prepared,
        "JSONL Writer",
        "Processed",
        logger,
    )

    try:
        await ahead.run()
    except asyncio.CancelledError:
        # This triggers during env.teardown()
        logger.info(
            f"JsonlStorageEgress shut down requested. "
            f"Successfully wrote {ahead.written} total chunks to storage."
        )
```

### desflow.connectors.egress.storage.ParquetStorageEgress

```python
ParquetStorageEgress(
    default_path=None, filesystem=None, path_router=None
)
```

Bases: `BaseEgress`

Columnar Parquet writer for local disks or object storage.

It writes with `pyarrow` to local disks, S3-compatible object stores (AWS S3, SeaweedFS), Google Cloud Storage or Azure Blob Storage.

Each batch is a file of its own with a unique name, which a query engine such as Athena or Databricks reads together as one table. A file's columns come from every row of its batch; a column a later batch adds widens the path's schema, and each batch is cast to it, so a column keeps its type across chunks.

Without a `path_router`, events are written to `default_path` as flat rows: each event's `value` mapping becomes columns, and telemetry is left out. With a router, records are written as the router leaves them.

An event whose `value` holds `__path__`, a file path such as `orders/orders.parquet`, is written to that path, and the key is removed from the row. This replaces a `path_router` for the common case. A `path_router` wins over `__path__`, and a record with no `__path__` goes to `default_path`. The folder of each path is created. With `envelope=False` on the entry, the row is the event's `value` alone.

Attributes:

| Name           | Type                 | Description                                                                                            |
| -------------- | -------------------- | ------------------------------------------------------------------------------------------------------ |
| `default_path` | `Optional[str]`      | The fallback destination path.                                                                         |
| `filesystem`   | `Optional[Any]`      | A PyArrow FileSystem instance, or the mapping it is built from when the run starts. Defaults to local. |
| `path_router`  | `Optional[Callable]` | Optional logic to dynamically route or drop payloads.                                                  |
| `schemas`      | `Dict[str, Any]`     | Internal registry of inferred PyArrow schemas per file path.                                           |

Examples:

Splitting simulation events and telemetry into distinct Parquet datasets directly to S3:

```python
from pyarrow import fs

def datalake_router(data: dict) -> str | None:
    if data.get("stream_type") == "telemetry":
        return "simulation_data/telemetry.parquet"
    return "simulation_data/events.parquet"

# Connect directly to SeaweedFS or AWS S3
s3 = fs.S3FileSystem(endpoint_override="127.0.0.1:8333", scheme="http")

egress = ParquetStorageEgress(
    filesystem=s3,
    path_router=datalake_router
)
```

Initializes the ParquetStorageEgress with routing and VFS settings.

Parameters:

| Name           | Type                                        | Description                                                                                                                                                                                                                                                                    | Default |
| -------------- | ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------- |
| `default_path` | `Optional[str]`                             | The target file path prefix (e.g., "data/events.parquet"), used when no router is given. Only events are written there, with their value mapping unpacked into columns.                                                                                                        | `None`  |
| `filesystem`   | `Optional[Any]`                             | An instantiated PyArrow FileSystem (e.g., fs.S3FileSystem()), or a mapping such as {"type": "s3", "endpoint_override": ...} that is built into one when the run starts. If None, defaults to fs.LocalFileSystem(). The destination folder is created on the first write to it. | `None`  |
| `path_router`  | `Optional[Callable[[dict], Optional[str]]]` | A function taking a dict payload and returning a string path, or None to drop the record.                                                                                                                                                                                      | `None`  |

Raises:

| Type          | Description                                      |
| ------------- | ------------------------------------------------ |
| `ImportError` | If pyarrow is not installed (the parquet extra). |

Source code in `src/desflow/connectors/egress/storage.py`

```python
def __init__(
    self,
    default_path: Optional[str] = None,
    filesystem: Optional[Any] = None,
    path_router: Optional[Callable[[dict], Optional[str]]] = None,
):
    """
    Initializes the ParquetStorageEgress with routing and VFS settings.

    Args:
        default_path: The target file path prefix (e.g., "data/events.parquet"),
            used when no router is given. Only events are written there, with
            their `value` mapping unpacked into columns.
        filesystem: An instantiated PyArrow FileSystem (e.g., `fs.S3FileSystem()`),
            or a mapping such as `{"type": "s3", "endpoint_override": ...}` that
            is built into one when the run starts. If None, defaults to
            `fs.LocalFileSystem()`. The destination folder is created on the
            first write to it.
        path_router: A function taking a dict payload and returning a string path,
            or None to drop the record.

    Raises:
        ImportError: If pyarrow is not installed (the `parquet` extra).
    """
    require_packages("ParquetStorageEgress", "parquet", "pyarrow")
    _check_filesystem(filesystem)
    self.default_path = default_path
    self.filesystem = filesystem
    self.path_router = path_router
    self._folders: set = set()
    self.schemas: Dict[str, Any] = {}
    self._last_schema: Any = None
```

#### Methods:

##### run

```python
run(egress_queue)
```

The main execution loop that consumes the egress queue and writes Parquet chunks.

This loop continuously polls the internal `egress_queue` for data batches. When a batch is received, it offloads the synchronous PyArrow table conversion and file I/O operations to a background thread to prevent blocking the asyncio loop.

Parameters:

| Name           | Type    | Description                                                                                        | Default    |
| -------------- | ------- | -------------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing batches of dictionaries generated by the environment's EgressMixIn. | *required* |

Raises:

| Type          | Description                                |
| ------------- | ------------------------------------------ |
| `ImportError` | If the 'pyarrow' package is not installed. |

Note

The loop ends with an `asyncio.CancelledError`. Teardown waits for the write under way before it cancels the loop, unless the write takes longer than the stall limit.

Source code in `src/desflow/connectors/egress/storage.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    The main execution loop that consumes the egress queue and writes Parquet chunks.

    This loop continuously polls the internal `egress_queue` for data batches.
    When a batch is received, it offloads the synchronous PyArrow table conversion
    and file I/O operations to a background thread to prevent blocking the asyncio loop.

    Args:
        egress_queue: A thread-safe queue containing batches of dictionaries
            generated by the environment's EgressMixIn.

    Raises:
        ImportError: If the 'pyarrow' package is not installed.

    Note:
        The loop ends with an `asyncio.CancelledError`. Teardown waits for the
        write under way before it cancels the loop, unless the write takes
        longer than the stall limit.
    """
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyarrow import fs
    except ImportError:
        raise ImportError("pyarrow is required. pip install desflow[parquet]")

    self.filesystem = _build_filesystem(self.filesystem, fs)
    self._start_run()
    ahead = WriteAhead(
        self,
        egress_queue,
        self._prepare_batch,
        lambda prepared: self._write_prepared(prepared, pa, pq),
        "Parquet Writer",
        "Processed",
        logger,
    )

    try:
        await ahead.run()
    except asyncio.CancelledError:
        # This triggers during env.teardown()
        logger.info(
            f"ParquetStorageEgress shut down requested. "
            f"Successfully wrote {ahead.written} total chunks to storage."
        )
```

### desflow.connectors.egress.iceberg.IcebergStorageEgress

```python
IcebergStorageEgress(
    catalog,
    default_table=None,
    table_router=None,
    schemas=None,
    locations=None,
    upsert_keys=None,
    table_policy="create",
)
```

Bases: `BaseEgress`

Writes the events of a run to Apache Iceberg tables.

`ParquetStorageEgress` writes files and leaves registration to the caller. This connector appends straight into an Iceberg table instead, so one run can feed a stream sink and a queryable table in the same pass. Each flush of a provider's buffer becomes one Iceberg commit, and flushes that wait for an earlier commit are joined into one of up to 100,000 records. That is why the buffer size matters: every commit writes a manifest, a manifest list and a new `metadata.json`, and query planning degrades as the snapshot count grows. Give this provider a large `batch_size` on `add_egress` so the run produces a handful of snapshots rather than hundreds.

Without a `table_router`, events are written to `default_table` as flat rows: each event's `value` mapping becomes columns, and telemetry is left out. With a router, records are written as the router leaves them.

By default every record is appended. Name a table's key columns in `upsert_keys` to write it with PyIceberg's `upsert` instead: a record whose key exists updates that row, and a new key is inserted, so rerunning a seeded simulation over the same window does not duplicate rows. An upsert reads the matching rows before writing, so it is slower than an append, and it never deletes rows. It replaces the whole row, so every record must carry every column: a missing column is written as null. Within one flush, the last record for a key wins. An upsert flush is still one commit, but it can add up to three snapshots: an overwrite and two appends.

An event whose `value` holds `__table__`, a `namespace.table` identifier, is written to that table, and the key is removed from the row. This replaces a `table_router` for the common case. A `table_router` wins over `__table__`, and a record with no `__table__` goes to `default_table`. An entry with `upsert_keys` is keyed. It skips a record that has no destination, and a record with a null or missing key column of its table, and it logs one warning at the end of each flush with the counts skipped. Before 1.0.0 such a record stopped the batch with an error.

The catalog is supplied by the caller, either as a built `Catalog` or as a mapping of PyIceberg catalog properties that is passed to `load_catalog`. The supported catalogs, which the `iceberg` extra installs, each with the test that writes through it, are:

- Iceberg REST, in the integration tests against the odctl `catalog` profile;
- SQL on SQLite, in the unit tests;
- SQL on PostgreSQL, in the integration tests against the odctl `postgres` profile;
- Glue, in the integration tests against Floci, an AWS emulator.

A table without a schema in `schemas` is created with the columns of every row of its first batch, and a column a later batch adds is added to the table, as the Parquet writer widens its schema, except on a table with `upsert_keys`. Inference reads a whole number as a long, so a later fraction in that column is refused, and an ISO timestamp as a string. The fields that `as_doubles` reads as doubles, such as a telemetry `value`, are the exception. A table whose column takes fractions, or whose consumer expects a real timestamp, needs an explicit schema. A table with `upsert_keys` cannot gain a column, because PyIceberg's `upsert` compares the batch with the matching rows of the old data files, which lack it. When the table is not named in `schemas`, a batch that brings a column the table lacks is refused. A table named in `schemas` writes only the columns listed there and leaves any other field out, so name every column of an upsert table in `schemas`. An ISO string bound for a timestamp or date column of the table is converted to a `datetime` or `date` before the write, because PyArrow rejects the string itself.

Attributes:

| Name                 | Type                       | Description                                                                                                             |
| -------------------- | -------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `catalog`            | `Any`                      | An instantiated pyiceberg Catalog, or None until it is built from catalog_properties.                                   |
| `catalog_properties` | `Optional[Dict[str, Any]]` | The PyIceberg catalog properties given instead of a Catalog, or None.                                                   |
| `default_table`      | `Optional[str]`            | Fallback namespace.table when no router is given.                                                                       |
| `table_router`       | `Optional[Callable]`       | Logic returning namespace.table, or None to drop the record.                                                            |
| `schemas`            | `Dict[str, Any]`           | PyArrow schema per table identifier. Seeded with any explicit schemas, then filled in from the tables that get created. |
| `locations`          | `Dict[str, str]`           | Explicit storage location per table identifier.                                                                         |
| `upsert_keys`        | `Dict[str, list]`          | Key columns per table identifier, for the tables written with upsert rather than append.                                |

Examples:

Splitting events and telemetry into two tables on a REST catalog:

```python
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(
    "odctl", uri="http://127.0.0.1:8181", warehouse="s3://warehouse/"
)

def table_router(data: dict) -> str | None:
    if data.get("path_id") == "system.simulation.lag_seconds":
        return None  # drop
    if data.get("stream_type") == "telemetry":
        return "simulation.telemetry"
    return "simulation.events"

egress = IcebergStorageEgress(
    catalog=catalog,
    table_router=table_router,
    schemas={
        "simulation.events": pa.schema(
            [
                ("stream_type", pa.string()),
                ("sim_ts", pa.float64()),
                ("timestamp", pa.timestamp("us")),
                ("key", pa.string()),
            ]
        )
    },
)

app.add_egress(egress, batch_size=200_000)
```

Initializes the IcebergStorageEgress with a catalog and routing settings.

Parameters:

| Name            | Type                                        | Description                                                                                                                                                                                                                                                                                                                                                                                                           | Default    |
| --------------- | ------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `catalog`       | `Any`                                       | An instantiated pyiceberg Catalog, already configured with its URI, warehouse and credentials. A mapping of PyIceberg catalog properties (uri, warehouse, s3.endpoint and so on) is also accepted: the catalog is then built with PyIceberg's load_catalog on the first write, with an optional name key as the catalog name.                                                                                         | *required* |
| `default_table` | `Optional[str]`                             | The target namespace.table used when no router is given. Only events are written there, with their value mapping unpacked into columns.                                                                                                                                                                                                                                                                               | `None`     |
| `table_router`  | `Optional[Callable[[dict], Optional[str]]]` | A function taking a dict payload and returning a namespace.table identifier, or None to drop the record.                                                                                                                                                                                                                                                                                                              | `None`     |
| `schemas`       | `Optional[Dict[str, Any]]`                  | Optional PyArrow schema per table identifier. A table named here is created with that schema and every batch is cast to it, instead of the schema being inferred from the first batch. A schema can also be a mapping of column name to an Iceberg type name: string, int, long, float, double, boolean, timestamp, timestamptz, date or binary.                                                                      | `None`     |
| `locations`     | `Optional[Dict[str, str]]`                  | Optional storage location per table identifier. Pin this when a consumer reads the table by path, because a catalog with unique-table-location set otherwise appends a random suffix.                                                                                                                                                                                                                                 | `None`     |
| `upsert_keys`   | `Optional[Dict[str, Union[str, list]]]`     | Optional key columns per table identifier, a list or one column name. A table named here is written with upsert on those columns; any other table is appended to. An entry with upsert_keys is keyed: it skips a record that has no destination (no __table__, no router and no default_table), and a record with a null or missing key column of its table, and warns once at the end of each flush with the counts. | `None`     |
| `table_policy`  | `str`                                       | What the sink does about a table at its first write. create, the default, creates the namespace and the table when they do not exist. drop_and_create drops the table if it exists and creates it again, once per run. manual creates nothing and fails the write if the table does not exist.                                                                                                                        | `'create'` |

Raises:

| Type          | Description                                                                                                                                                                                  |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError`  | If table_policy is not one of its three words, or if none of default_table, table_router, schemas, locations and upsert_keys is given, since the connector would then have nowhere to write. |
| `ImportError` | If pyiceberg or pyarrow is not installed (the iceberg extra), or if upsert_keys is given and the installed pyiceberg is older than 0.9.0, which added Table.upsert.                          |

Source code in `src/desflow/connectors/egress/iceberg.py`

```python
def __init__(
    self,
    catalog: Any,
    default_table: Optional[str] = None,
    table_router: Optional[Callable[[dict], Optional[str]]] = None,
    schemas: Optional[Dict[str, Any]] = None,
    locations: Optional[Dict[str, str]] = None,
    upsert_keys: Optional[Dict[str, Union[str, list]]] = None,
    table_policy: str = "create",
):
    """
    Initializes the IcebergStorageEgress with a catalog and routing settings.

    Args:
        catalog: An instantiated pyiceberg `Catalog`, already configured with its
            URI, warehouse and credentials. A mapping of PyIceberg catalog
            properties (`uri`, `warehouse`, `s3.endpoint` and so on) is also
            accepted: the catalog is then built with PyIceberg's `load_catalog`
            on the first write, with an optional `name` key as the catalog name.
        default_table: The target `namespace.table` used when no router is given.
            Only events are written there, with their `value` mapping unpacked
            into columns.
        table_router: A function taking a dict payload and returning a
            `namespace.table` identifier, or None to drop the record.
        schemas: Optional PyArrow schema per table identifier. A table named here
            is created with that schema and every batch is cast to it, instead of
            the schema being inferred from the first batch. A schema can also be
            a mapping of column name to an Iceberg type name: string, int, long,
            float, double, boolean, timestamp, timestamptz, date or binary.
        locations: Optional storage location per table identifier. Pin this when a
            consumer reads the table by path, because a catalog with
            `unique-table-location` set otherwise appends a random suffix.
        upsert_keys: Optional key columns per table identifier, a list or one column name. A table named
            here is written with `upsert` on those columns; any other table is
            appended to. An entry with `upsert_keys` is keyed: it skips a record
            that has no destination (no `__table__`, no router and no
            `default_table`), and a record with a null or missing key column of its
            table, and warns once at the end of each flush with the counts.
        table_policy: What the sink does about a table at its first write.
            `create`, the default, creates the namespace and the table when they
            do not exist. `drop_and_create` drops the table if it exists and
            creates it again, once per run. `manual` creates nothing and fails
            the write if the table does not exist.

    Raises:
        ValueError: If `table_policy` is not one of its three words, or if none
            of `default_table`, `table_router`, `schemas`, `locations` and
            `upsert_keys` is given, since the connector would then have nowhere
            to write.
        ImportError: If pyiceberg or pyarrow is not installed (the `iceberg`
            extra), or if `upsert_keys` is given and the installed pyiceberg is
            older than 0.9.0, which added `Table.upsert`.
    """
    require_packages("IcebergStorageEgress", "iceberg", "pyiceberg", "pyarrow")
    if table_policy not in TABLE_POLICIES:
        raise ValueError(
            f"table_policy '{table_policy}' is not one of {', '.join(TABLE_POLICIES)}"
        )
    # An entry that names its tables routes by `__table__` alone
    names_tables = bool(schemas or locations or upsert_keys)
    if default_table is None and table_router is None and not names_tables:
        raise ValueError(
            "IcebergStorageEgress needs default_table or table_router, or "
            "tables named in schemas, locations or upsert_keys to route "
            "__table__ to; without one it has no table to write to"
        )
    self.table_policy = table_policy
    # A mapping of properties is loaded on the first write rather than here,
    # because a REST catalog contacts its server as soon as it is built.
    self.catalog_properties: Optional[Dict[str, Any]] = None
    self.catalog = catalog
    if isinstance(catalog, Mapping):
        self.catalog_properties = dict(catalog)
        self.catalog = None
    self.default_table = default_table
    self.table_router = table_router
    self.schemas: Dict[str, Any] = {
        identifier: _arrow_schema(identifier, schema)
        for identifier, schema in (schemas or {}).items()
    }
    # A table whose schema the caller gave keeps it; an inferred one gains the
    # columns later batches add
    self._pinned = set(self.schemas)
    self._declared_schemas = dict(self.schemas)
    self.locations: Dict[str, str] = dict(locations or {})
    self.upsert_keys: Dict[str, list] = {
        identifier: [keys] if isinstance(keys, str) else list(keys)
        for identifier, keys in (upsert_keys or {}).items()
    }
    if self.upsert_keys:
        from pyiceberg.table import Table

        # Table.upsert arrived in pyiceberg 0.9.0; the package floor is lower
        # because appending works on older releases.
        if not hasattr(Table, "upsert"):
            raise ImportError(
                "upsert_keys needs pyiceberg 0.9.0 or later: "
                'pip install "pyiceberg>=0.9.0"'
            )
    # Loaded tables, kept so a batch costs one append rather than a catalog
    # round trip as well. pyiceberg retries the commit if the handle is stale,
    # so another writer changing the table does not lose this one's records.
    # `run` empties it at the start of each run.
    self._tables: Dict[str, Any] = {}
```

#### Methods:

##### run

```python
run(egress_queue)
```

The main execution loop that consumes the egress queue and commits to Iceberg.

This loop continuously polls the internal `egress_queue` for data batches. When a batch is received, it offloads the synchronous PyArrow conversion and the Iceberg commit to a background thread, so the asyncio loop is not blocked while the catalog is written.

Parameters:

| Name           | Type    | Description                                                                                        | Default    |
| -------------- | ------- | -------------------------------------------------------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue containing batches of dictionaries generated by the environment's EgressMixIn. | *required* |

Raises:

| Type          | Description                                                                                                          |
| ------------- | -------------------------------------------------------------------------------------------------------------------- |
| `ImportError` | If the 'pyarrow' package is not installed.                                                                           |
| `ValueError`  | If PyIceberg refuses a catalog setting, such as an unknown catalog type. No wait fixes it, so the task ends at once. |

Note

The loop ends with an `asyncio.CancelledError`. Teardown waits for the commit under way before it cancels the loop, unless the commit takes longer than the stall limit.

Source code in `src/desflow/connectors/egress/iceberg.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    The main execution loop that consumes the egress queue and commits to Iceberg.

    This loop continuously polls the internal `egress_queue` for data batches.
    When a batch is received, it offloads the synchronous PyArrow conversion and
    the Iceberg commit to a background thread, so the asyncio loop is not blocked
    while the catalog is written.

    Args:
        egress_queue: A thread-safe queue containing batches of dictionaries
            generated by the environment's EgressMixIn.

    Raises:
        ImportError: If the 'pyarrow' package is not installed.
        ValueError: If PyIceberg refuses a catalog setting, such as an unknown
            catalog `type`. No wait fixes it, so the task ends at once.

    Note:
        The loop ends with an `asyncio.CancelledError`. Teardown waits for the
        commit under way before it cancels the loop, unless the commit takes
        longer than the stall limit.
    """
    try:
        import pyarrow as pa
    except ImportError:
        raise ImportError(
            "pyarrow is required to build the batches. pip install desflow[iceberg]"
        )

    self._start_run()
    ahead = WriteAhead(
        self,
        egress_queue,
        self._prepare_batch,
        lambda prepared: self._write_prepared(prepared, pa),
        "Iceberg Writer",
        "Committed",
        logger,
        in_thread=run_in_daemon_thread,
        joins=self._joins,
        join=self._join,
    )

    try:
        # A setting that PyIceberg refuses, such as an unknown catalog type, is
        # raised here at once. A catalog that cannot be reached yet is built
        # again at the first write. Both calls run in a daemon thread: PyIceberg's
        # REST client sets no time limit, and a catalog that never answers must not
        # keep the process from ending.
        await run_in_daemon_thread(self._check_catalog)
        await ahead.run()
    except asyncio.CancelledError:
        # This triggers during env.teardown()
        logger.info(
            f"IcebergStorageEgress shut down requested. "
            f"Successfully committed {ahead.written} total snapshots."
        )
```

### desflow.connectors.egress.memory.InMemoryEgress

```python
InMemoryEgress()
```

Bases: `BaseEgress`

Keeps a run's records in memory and returns them as `pyarrow` tables.

It suits a Python program that uses the records in the same process, for example to train or test a model, with no file or service. Each record is kept in one destination, named by its stream type: `events`, `telemetry`, and `labels` or `trace` on a sink added with `when="labels"` or `when="trace"`. The readings of `run.steps` and `run.segments` (`system.simulation.step` and `system.simulation.segment`) are telemetry with a mapping as their `value`, so they are kept apart, in `steps`, and the `telemetry` table holds every other telemetry record. A number in its `value` is a double, as a statistic's is; a value the model publishes itself keeps its own type, and a destination whose values cannot share one column raises `ValueError` when its table is built. An event, a label and a trace record become flat rows, with the `value` mapping unpacked into columns, as the Parquet sink writes them; a telemetry record keeps its `value`. With `envelope=False` on the entry, an event's row is its `value` alone.

The records are emptied when a run starts, so a context run twice holds only the second run. A YAML blueprint cannot name this sink, because `desflow run` has no program to hand the tables to: build the context with `SimulationContext.from_yaml()`, then attach it with `add_egress()`.

Examples:

```python
from desflow import InMemoryEgress, SimulationContext

sink = InMemoryEgress()
app = SimulationContext.from_yaml("shop.yaml").add_egress(sink)

if __name__ == "__main__":
    app.run(until=60)
    events = sink.table("events")
```

Creates an empty sink.

Raises:

| Type          | Description                                      |
| ------------- | ------------------------------------------------ |
| `ImportError` | If pyarrow is not installed (the parquet extra). |

Source code in `src/desflow/connectors/egress/memory.py`

```python
def __init__(self) -> None:
    """
    Creates an empty sink.

    Raises:
        ImportError: If pyarrow is not installed (the `parquet` extra).
    """
    require_packages("InMemoryEgress", "parquet", "pyarrow")
    self._rows: Dict[str, List[dict]] = {}
```

#### Methods:

##### run

```python
run(egress_queue)
```

Keeps each batch from the queue, by destination, until the run ends.

The records of the last run are emptied first.

Parameters:

| Name           | Type    | Description                                          | Default    |
| -------------- | ------- | ---------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue of batches from the environment. | *required* |

Source code in `src/desflow/connectors/egress/memory.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Keeps each batch from the queue, by destination, until the run ends.

    The records of the last run are emptied first.

    Args:
        egress_queue: A thread-safe queue of batches from the environment.
    """
    self._rows = {}
    while True:
        try:
            batch = egress_queue.get_nowait()
        except queue.Empty:
            await asyncio.sleep(0.1)
            continue
        self._keep(batch)
```

##### table

```python
table(name='events')
```

Returns the records of one destination as a table.

A key that first appears in a later record still gets its column, which holds null in the rows without it. The types are those the Parquet sink writes: a statistic's `value` is a double, a step or segment reading's `value` a struct, and `timestamp` is the record's ISO text.

Parameters:

| Name   | Type  | Description                                | Default    |
| ------ | ----- | ------------------------------------------ | ---------- |
| `name` | `str` | events, telemetry, steps, labels or trace. | `'events'` |

Returns:

| Type  | Description                                                                                                              |
| ----- | ------------------------------------------------------------------------------------------------------------------------ |
| `Any` | pyarrow.Table: One row per record, in the order they were published. A destination with no records gives an empty table. |

Raises:

| Type         | Description                                                                                                                                                                 |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If name is not a destination, or the records cannot form one table, such as a telemetry value of your own that is a mapping beside the statistics, whose value is a number. |

Source code in `src/desflow/connectors/egress/memory.py`

```python
def table(self, name: str = "events") -> Any:
    """
    Returns the records of one destination as a table.

    A key that first appears in a later record still gets its column, which
    holds null in the rows without it. The types are those the Parquet sink
    writes: a statistic's `value` is a double, a step or segment reading's
    `value` a struct, and `timestamp` is the record's ISO text.

    Args:
        name: `events`, `telemetry`, `steps`, `labels` or `trace`.

    Returns:
        pyarrow.Table: One row per record, in the order they were published. A
            destination with no records gives an empty table.

    Raises:
        ValueError: If `name` is not a destination, or the records cannot form
            one table, such as a telemetry value of your own that is a mapping
            beside the statistics, whose `value` is a number.
    """
    if name not in _NAMES:
        raise ValueError(
            f"InMemoryEgress has no destination {name!r}. Use one of "
            f"{', '.join(_NAMES)}"
        )
    import pyarrow as pa

    rows = list(self._rows.get(name, []))
    try:
        return rows_table(rows, pa)
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError) as exc:
        raise ValueError(
            f"InMemoryEgress cannot make the {name} table: "
            f"{str(exc).rstrip('.')}. One column cannot hold the values of its "
            f"records, such as a number in one record and a mapping in another"
        ) from None
```

##### tables

```python
tables()
```

Returns every destination that holds records, as tables.

Returns:

| Type             | Description                                                                            |
| ---------------- | -------------------------------------------------------------------------------------- |
| `Dict[str, Any]` | Dict\[str, pyarrow.Table\]: The table of each destination, by name, as table makes it. |

Raises:

| Type         | Description                                            |
| ------------ | ------------------------------------------------------ |
| `ValueError` | If the records of a destination cannot form one table. |

Source code in `src/desflow/connectors/egress/memory.py`

```python
def tables(self) -> Dict[str, Any]:
    """
    Returns every destination that holds records, as tables.

    Returns:
        Dict[str, pyarrow.Table]: The table of each destination, by name, as
            `table` makes it.

    Raises:
        ValueError: If the records of a destination cannot form one table.
    """
    return {name: self.table(name) for name in list(self._rows)}
```

### desflow.connectors.egress.http.HttpEgress

```python
HttpEgress(
    url,
    method="POST",
    headers=None,
    params=None,
    batch=True,
    max_in_flight=8,
    timeout=10.0,
)
```

Bases: `BaseEgress`

Sends the records of a run to an HTTP address as JSON.

By default each batch is one request whose body is a JSON array of the records. With `batch=False` each record is a request of its own, whose body is the record.

A request is sent again when the server answers 429 or a status of 500 or above, when it does not answer within `timeout`, and when the connection fails. The wait before it doubles from one second to one minute, or is the server's `Retry-After`, up to 30 seconds. A request that timed out may have arrived, so a record can be delivered twice. A redirect and any other status of 400 or above are logged with the number of records, and the request is not sent again.

The sink finishes a batch before it takes the next one. With `batch=False` the requests of a batch run at the same time, so the records arrive in order only with `max_in_flight=1`.

The log names the server without the path, the parameters and the headers, because each of them can hold a secret.

Attributes:

| Name            | Type    | Description                                      |
| --------------- | ------- | ------------------------------------------------ |
| `url`           | `str`   | The address the records are sent to.             |
| `method`        | `str`   | The HTTP method.                                 |
| `batch`         | `bool`  | Whether a request holds a whole batch.           |
| `max_in_flight` | `int`   | The largest number of requests at the same time. |
| `timeout`       | `float` | Seconds a request waits for each step.           |

Examples:

```python
from desflow import HttpEgress, SimulationContext

app = SimulationContext.from_yaml("shop.yaml").add_egress(
    HttpEgress("http://127.0.0.1:8080/orders")
)
```

Initializes the sink. It makes no request.

Parameters:

| Name            | Type                          | Description                                                                                                     | Default    |
| --------------- | ----------------------------- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `url`           | `str`                         | The address, which starts with http:// or https://.                                                             | *required* |
| `method`        | `str`                         | POST, PUT or PATCH.                                                                                             | `'POST'`   |
| `headers`       | `Optional[Mapping[str, str]]` | Headers of every request, such as Authorization. The Content-Type is application/json unless they name another. | `None`     |
| `params`        | `Optional[Mapping[str, Any]]` | Query parameters of every request, added to those of url.                                                       | `None`     |
| `batch`         | `bool`                        | True sends each batch as one JSON array. False sends each record as a request of its own.                       | `True`     |
| `max_in_flight` | `int`                         | With batch=False, the largest number of requests at the same time.                                              | `8`        |
| `timeout`       | `float`                       | Seconds to wait for a connection, and then for each part of the request and of the answer.                      | `10.0`     |

Raises:

| Type         | Description                                |
| ------------ | ------------------------------------------ |
| `ValueError` | If an argument has a value it cannot take. |

Source code in `src/desflow/connectors/egress/http.py`

```python
def __init__(
    self,
    url: str,
    method: str = "POST",
    headers: Optional[Mapping[str, str]] = None,
    params: Optional[Mapping[str, Any]] = None,
    batch: bool = True,
    max_in_flight: int = 8,
    timeout: float = 10.0,
):
    """
    Initializes the sink. It makes no request.

    Args:
        url: The address, which starts with `http://` or `https://`.
        method: `POST`, `PUT` or `PATCH`.
        headers: Headers of every request, such as `Authorization`. The
            `Content-Type` is `application/json` unless they name another.
        params: Query parameters of every request, added to those of `url`.
        batch: True sends each batch as one JSON array. False sends each record
            as a request of its own.
        max_in_flight: With `batch=False`, the largest number of requests at the
            same time.
        timeout: Seconds to wait for a connection, and then for each part of the
            request and of the answer.

    Raises:
        ValueError: If an argument has a value it cannot take.
    """
    try:
        address = httpx.URL(url)
    except (httpx.InvalidURL, TypeError):
        address = None
    if (
        address is None
        or address.scheme not in ("http", "https")
        or not address.host
    ):
        raise ValueError(
            "url is an address that starts with http:// or https:// and names a host"
        )
    if not isinstance(method, str) or method.upper() not in (
        "POST",
        "PUT",
        "PATCH",
    ):
        raise ValueError(f"method is POST, PUT or PATCH, got {method!r}")
    if not isinstance(batch, bool):
        raise ValueError(f"batch is true or false, got {batch!r}")
    self.url = url
    self.method = method.upper()
    self.headers = {"Content-Type": "application/json"}
    given = checked_headers(headers)
    if any(name.lower() == "content-type" for name in given):
        self.headers = {}
    self.headers.update(given)
    self.params = dict(params or {})
    self.batch = batch
    self.max_in_flight = checked_whole(max_in_flight, "max_in_flight", 1)
    self.timeout = checked_poll(timeout, "timeout")
    port = f":{address.port}" if address.port is not None else ""
    self._server = f"{address.scheme}://{address.host}{port}"
    self._pause = _Pause()
```

#### Methods:

##### run

```python
run(egress_queue)
```

Sends each batch of the queue until the task is cancelled.

Parameters:

| Name           | Type    | Description                                          | Default    |
| -------------- | ------- | ---------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue of batches from the environment. | *required* |

Source code in `src/desflow/connectors/egress/http.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Sends each batch of the queue until the task is cancelled.

    Args:
        egress_queue: A thread-safe queue of batches from the environment.
    """
    self._pause = _Pause()
    address = httpx.URL(self.url)
    if self.params:
        address = address.copy_merge_params(self.params)
    # The blocking client in a thread takes about half the processor time of
    # httpx.AsyncClient, whose every request goes through the event loop many times
    with httpx.Client(
        headers=self.headers,
        timeout=self.timeout,
        limits=httpx.Limits(
            max_connections=self.max_in_flight,
            max_keepalive_connections=self.max_in_flight,
        ),
    ) as client:
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.1)
                continue
            with self._writing():
                try:
                    await self._send_batch(client, address, batch)
                except _GiveUp:
                    self._drop_backlog(egress_queue, "HttpEgress", True)
```

### desflow.connectors.egress.otlp.OtlpEgress

```python
OtlpEgress(
    endpoint="http://127.0.0.1:4318",
    headers=None,
    service_name="desflow",
    run_id=None,
    timeout=10.0,
)
```

Bases: `BaseEgress`

Sends a run to an OpenTelemetry receiver over HTTP, as traces and metrics.

The visit of each entity is a trace. Each task it went through is a span of the trace, with a span inside for each time it waited and each time it was served. A span is sent when it ends, so the trace of an entity is complete once it has left. An entity still in the model at the end of the run is sent with the status `unfinished`. Entities belong to the builder API and YAML, so a low-level model gives metrics only.

Each telemetry number is a gauge. A built-in statistic such as `Shop.stats.tasks.pack.wait_mean` is the metric `desflow.task.wait_mean` with the labels `simulation` and `name`, and any other path is the label `path` of `desflow.telemetry`. Events are not sent.

All times are those of the simulation. A receiver may refuse a time that is far from now, as Prometheus does for metrics.

A receiver that is down or busy is tried again for up to `timeout` seconds. The batch is then dropped, and so are those of the next 10 seconds, and the run goes on. The log names the number of records lost.

Attributes:

| Name           | Type            | Description                                   |
| -------------- | --------------- | --------------------------------------------- |
| `endpoint`     | `str`           | The receiver's address, without /v1/traces.   |
| `service_name` | `str`           | The service the traces and metrics belong to. |
| `run_id`       | `Optional[str]` | What tells this run from others.              |
| `timeout`      | `float`         | Seconds a batch may take.                     |

Examples:

```python
from desflow import OtlpEgress, SimulationContext

app = SimulationContext.from_yaml("shop.yaml").add_egress(
    OtlpEgress("http://127.0.0.1:4318")
)
```

Initializes the sink. It makes no request.

Parameters:

| Name           | Type                          | Description                                                                                                                                                 | Default                   |
| -------------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------- |
| `endpoint`     | `str`                         | The receiver's address, which starts with http:// or https://. /v1/traces and /v1/metrics are added to it.                                                  | `'http://127.0.0.1:4318'` |
| `headers`      | `Optional[Mapping[str, str]]` | Headers of every request, such as Authorization. Those of the OTEL_EXPORTER_OTLP_HEADERS variable are sent too, and a header given here wins.               | `None`                    |
| `service_name` | `str`                         | The service.name of the traces and metrics.                                                                                                                 | `'desflow'`               |
| `run_id`       | `Optional[str]`               | What tells this run from others. The ids of the traces are made from it, so two runs with one id write the same traces. A run without one gets a random id. | `None`                    |
| `timeout`      | `float`                       | Seconds a batch may take, with the tries after a failure.                                                                                                   | `10.0`                    |

Raises:

| Type         | Description                                |
| ------------ | ------------------------------------------ |
| `ValueError` | If an argument has a value it cannot take. |

Source code in `src/desflow/connectors/egress/otlp.py`

```python
def __init__(
    self,
    endpoint: str = "http://127.0.0.1:4318",
    headers: Optional[Mapping[str, str]] = None,
    service_name: str = "desflow",
    run_id: Optional[str] = None,
    timeout: float = 10.0,
):
    """
    Initializes the sink. It makes no request.

    Args:
        endpoint: The receiver's address, which starts with `http://` or
            `https://`. `/v1/traces` and `/v1/metrics` are added to it.
        headers: Headers of every request, such as `Authorization`. Those of
            the `OTEL_EXPORTER_OTLP_HEADERS` variable are sent too, and a
            header given here wins.
        service_name: The `service.name` of the traces and metrics.
        run_id: What tells this run from others. The ids of the traces are made
            from it, so two runs with one id write the same traces. A run without
            one gets a random id.
        timeout: Seconds a batch may take, with the tries after a failure.

    Raises:
        ValueError: If an argument has a value it cannot take.
    """
    try:
        parts = urlsplit(endpoint)
        host, port = parts.hostname, parts.port
    except (ValueError, TypeError, AttributeError):
        host = None
    if not host or parts.scheme not in ("http", "https"):
        raise ValueError(
            "endpoint is an address that starts with http:// or https:// and "
            "names a host"
        )
    if parts.query or parts.fragment:
        raise ValueError(
            "endpoint takes no ? or #, because /v1/traces and /v1/metrics are "
            "added to it"
        )
    for name, value in (("service_name", service_name), ("run_id", run_id)):
        if value is None and name == "run_id":
            continue
        if not isinstance(value, str) or not value:
            raise ValueError(f"{name} is text that is not empty, got {value!r}")
    self.endpoint = endpoint.rstrip("/")
    self.headers = checked_headers(headers)
    self.service_name = service_name
    self.run_id = run_id
    self.timeout = checked_poll(timeout, "timeout")
    self._server = f"{parts.scheme}://{host}{f':{port}' if port else ''}"
    self._run = run_id or ""
    self._lost = 0
    self._rest_until = 0.0
```

#### Methods:

##### run

```python
run(egress_queue)
```

Sends each batch of the queue until the task is cancelled.

Parameters:

| Name           | Type    | Description                                          | Default    |
| -------------- | ------- | ---------------------------------------------------- | ---------- |
| `egress_queue` | `Queue` | A thread-safe queue of batches from the environment. | *required* |

Source code in `src/desflow/connectors/egress/otlp.py`

```python
async def run(self, egress_queue: queue.Queue) -> None:
    """
    Sends each batch of the queue until the task is cancelled.

    Args:
        egress_queue: A thread-safe queue of batches from the environment.
    """
    self._run = self.run_id or uuid.uuid4().hex
    self._lost, self._rest_until = 0, 0.0
    logger.info("OtlpEgress sends this run with the run id %s.", self._run)
    self._resource = Resource(
        {"service.name": self.service_name, "service.instance.id": self._run}
    )
    hide_otlp_address(self.endpoint)
    spans = OTLPSpanExporter(
        f"{self.endpoint}/v1/traces", headers=self.headers, timeout=self.timeout
    )
    metrics = OTLPMetricExporter(
        f"{self.endpoint}/v1/metrics", headers=self.headers, timeout=self.timeout
    )
    try:
        while True:
            try:
                batch = egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.1)
                continue
            with self._writing():
                await self._send(spans, metrics, batch)
    finally:
        spans.shutdown()
        metrics.shutdown()
        if self._lost:
            logger.error(
                "OtlpEgress lost %d records of this run: %s did not take them.",
                self._lost,
                self._server,
            )
```

### desflow.SinkFaults

```python
SinkFaults(
    name,
    faults,
    sim_id="sim",
    seed=None,
    rng=None,
    evaluate=None,
)
```

The delivery faults of one sink, with what a run needs to apply them.

Attributes:

| Name       | Type                             | Description                                                                                                                                                                   |
| ---------- | -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`     | `str`                            | The sink's name in the paths of its rates and counters.                                                                                                                       |
| `faults`   | `Any`                            | The settings, as a mapping or a Faults: drop, repeat, delay, null_field, shift_time and change_value, each with its rate from 0 to 1, and where, streams and report_interval. |
| `sim_id`   | `str`                            | The simulation's id, the first part of the paths of its rates.                                                                                                                |
| `seed`     | `Optional[int]`                  | The seed of the faults' random sequence; None draws other faults in each run.                                                                                                 |
| `rng`      | `Optional[Generator]`            | The random sequence itself, in place of seed.                                                                                                                                 |
| `evaluate` | `Optional[Callable[[Any], Any]]` | Gives the value of a generator; None when no setting has one.                                                                                                                 |

#### Methods:

##### rate_path

```python
rate_path(fault)
```

The registry path of a fault's rate.

Parameters:

| Name    | Type  | Description              | Default    |
| ------- | ----- | ------------------------ | ---------- |
| `fault` | `str` | The fault, such as drop. | *required* |

Source code in `src/desflow/core/faults.py`

```python
def rate_path(self, fault: str) -> str:
    """The registry path of a fault's rate.

    Args:
        fault: The fault, such as `drop`.
    """
    return f"{self.sim_id}.faults.{self.name}.{fault}.rate"
```

### desflow.Faults

Bases: `_Settings`

The delivery faults of one sink. Each record gets one outcome at most, so the rates add up to 1 or less.

Attributes:

| Name              | Type                                   | Description                                                                                                        |
| ----------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `drop`            | `Optional[Drop]`                       | Records that never arrive.                                                                                         |
| `repeat`          | `Optional[Repeat]`                     | Records that arrive more than once.                                                                                |
| `delay`           | `Optional[Delay]`                      | Records that arrive late.                                                                                          |
| `null_field`      | `Optional[NullField]`                  | Records with fields set to null.                                                                                   |
| `shift_time`      | `Optional[ShiftTime]`                  | Records with a wrong timestamp.                                                                                    |
| `change_value`    | `Optional[ChangeValue]`                | Records followed by a changed copy.                                                                                |
| `where`           | `Union[str, Callable[..., Any], None]` | Which records can be faulted: an expression, or a function that takes the record. None is every record of streams. |
| `streams`         | `List[Literal['event', 'telemetry']]`  | The kinds of record that can be faulted.                                                                           |
| `report_interval` | `float`                                | The simulation seconds between two publications of the counters.                                                   |

#### Methods:

##### given

```python
given()
```

Each fault that is set, with its name, in the order of `FAULTS`.

Source code in `src/desflow/models/faults.py`

```python
def given(self) -> Iterator[Tuple[str, Any]]:
    """Each fault that is set, with its name, in the order of `FAULTS`."""
    for name in FAULTS:
        fault = getattr(self, name)
        if fault is not None:
            yield name, fault
```

### desflow.Drop

Bases: `_Settings`

Records that never arrive.

Attributes:

| Name   | Type    | Description                            |
| ------ | ------- | -------------------------------------- |
| `rate` | `float` | The share of the records, from 0 to 1. |

### desflow.Repeat

Bases: `_Settings`

Records that arrive more than once, one after another.

Attributes:

| Name    | Type    | Description                            |
| ------- | ------- | -------------------------------------- |
| `rate`  | `float` | The share of the records, from 0 to 1. |
| `times` | `int`   | How many extra copies of each arrive.  |

### desflow.Delay

Bases: `_Settings`

Records that arrive late, with the time they were made unchanged.

Attributes:

| Name      | Type      | Description                                                                                      |
| --------- | --------- | ------------------------------------------------------------------------------------------------ |
| `rate`    | `float`   | The share of the records, from 0 to 1.                                                           |
| `seconds` | `Seconds` | The simulation seconds each is held: a number above 0, a duration such as 5 min, or a generator. |

### desflow.NullField

Bases: `_Settings`

Records that arrive with fields of their value set to null.

Attributes:

| Name     | Type        | Description                            |
| -------- | ----------- | -------------------------------------- |
| `rate`   | `float`     | The share of the records, from 0 to 1. |
| `fields` | `List[str]` | The names of the fields.               |

### desflow.ShiftTime

Bases: `_Settings`

Records whose `timestamp` is wrong, with `sim_ts` unchanged.

Attributes:

| Name      | Type      | Description                                                                                       |
| --------- | --------- | ------------------------------------------------------------------------------------------------- |
| `rate`    | `float`   | The share of the records, from 0 to 1.                                                            |
| `seconds` | `Seconds` | How far the time moves, earlier when negative: a number, a duration such as -1 h, or a generator. |

### desflow.ChangeValue

Bases: `_Settings`

Records that are followed by a second one with the same key and other values.

Attributes:

| Name     | Type             | Description                                                 |
| -------- | ---------------- | ----------------------------------------------------------- |
| `rate`   | `float`          | The share of the records, from 0 to 1.                      |
| `fields` | `Dict[str, Any]` | The fields that differ, each with its value or a generator. |

## Serializers

### desflow.connectors.egress.kafka.MessageSerializer

Bases: `Protocol`

Protocol defining the interface for all Kafka egress serializers.

Any custom serializer passed to `KafkaEgress` must implement the `serialize` method according to this signature.

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given payload into a byte string for Kafka transmission.

Parameters:

| Name    | Type  | Description                                                                                                                                                                              | Default    |
| ------- | ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `topic` | `str` | The destination Kafka topic. This is often required by schema registries (like Avro) to resolve the correct schema subject, even if simpler serializers (like JSON) choose to ignore it. | *required* |
| `data`  | `Any` | The payload to serialize. This is typically a raw dictionary or a Pydantic model instance.                                                                                               | *required* |

Returns:

| Name    | Type    | Description                                                   |
| ------- | ------- | ------------------------------------------------------------- |
| `bytes` | `bytes` | The fully encoded byte string ready to be published to Kafka. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given payload into a byte string for Kafka transmission.

    Args:
        topic (str): The destination Kafka topic. This is often required by
            schema registries (like Avro) to resolve the correct schema subject,
            even if simpler serializers (like JSON) choose to ignore it.
        data (Any): The payload to serialize. This is typically a raw dictionary
            or a Pydantic model instance.

    Returns:
        bytes: The fully encoded byte string ready to be published to Kafka.
    """
    ...
```

### desflow.connectors.egress.kafka.JsonSerializer

Default fallback serializer providing backward compatibility via orjson.

This serializer converts dictionaries or Pydantic models into standard JSON byte strings.

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data to a JSON byte string.

Parameters:

| Name    | Type  | Description                                                                  | Default    |
| ------- | ----- | ---------------------------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic (unused by this serializer but required by protocol). | *required* |
| `data`  | `Any` | The payload to serialize (dictionary or Pydantic model).                     | *required* |

Returns:

| Name    | Type    | Description                   |
| ------- | ------- | ----------------------------- |
| `bytes` | `bytes` | The JSON-encoded byte string. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data to a JSON byte string.

    Args:
        topic (str): The target Kafka topic (unused by this serializer but required by protocol).
        data (Any): The payload to serialize (dictionary or Pydantic model).

    Returns:
        bytes: The JSON-encoded byte string.
    """
    payload = extract_dict(data)
    return orjson.dumps(payload)
```

### desflow.connectors.egress.kafka.ConfluentAvroSerializer

```python
ConfluentAvroSerializer(
    registry_url,
    schema_str,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded serializer for Confluent Schema Registry using fastavro and httpx.

This class converts simulation data into Avro-encoded byte strings in the Confluent wire format. It registers the schema under the subject `<topic>-value` on the first record of each topic, and reuses the schema id after that.

Initializes the Confluent Avro serializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                                                                | Default      |
| -------------- | ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                                                        | *required*   |
| `schema_str`   | `str`                         | The Avro schema defined as a JSON string (typically generated from a dataclasses-avroschema AvroBaseModel via .avro_schema(); a plain Pydantic model does not provide it). | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                                                       | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                                                        | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                                                      | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit.                                   | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                                                     | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                                                   | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.                                              | `UNSET`      |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'fastavro' or 'httpx' package is not installed. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    schema_str: str,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent Avro serializer. It makes no request to the registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        schema_str (str): The Avro schema defined as a JSON string (typically
            generated from a dataclasses-avroschema `AvroBaseModel` via
            `.avro_schema()`; a plain Pydantic model does not provide it).
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'fastavro' or 'httpx' package is not installed.
    """
    try:
        import fastavro  # noqa: F401
        import httpx  # noqa: F401

        from desflow.connectors._schema_registry import avro
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.wire import frame_confluent
    except ImportError:
        raise ImportError(
            "The 'fastavro' and 'httpx' packages are required to use "
            "ConfluentAvroSerializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._avro = avro
    self._frame = frame_confluent
    self._schema_str = avro.load_schema_str(schema_str)
    self._parsed = avro.parse_writer_schema(
        self._schema_str, (), self._client.subject_version
    )
    self._write = avro.make_writer(self._parsed)
    # Avro writes only the fields of the schema, so a record needs no copy to lose
    # a key that the schema does not have
    fields = self._parsed.get("fields", ()) if type(self._parsed) is dict else ()
    self._ignores_stream_type = bool(fields) and all(
        "stream_type" not in (field["name"], *field.get("aliases", ()))
        for field in fields
    )
    # The Confluent prefix of each topic whose schema is registered
    self._prefixes: Dict[str, bytes] = {}
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into an Avro byte string.

The first call for a topic registers the schema under `<topic>-value`, which makes a request to the registry.

Parameters:

| Name    | Type  | Description                                              | Default    |
| ------- | ----- | -------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic, used for schema subject naming.  | *required* |
| `data`  | `Any` | The payload to serialize (dictionary or Pydantic model). | *required* |

Returns:

| Name    | Type    | Description                                              |
| ------- | ------- | -------------------------------------------------------- |
| `bytes` | `bytes` | The Avro-encoded byte string, with the Confluent prefix. |

Raises:

| Type                  | Description                          |
| --------------------- | ------------------------------------ |
| `SchemaRegistryError` | If the registry refuses the schema.  |
| `TransportError`      | If no registry URL could be reached. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into an Avro byte string.

    The first call for a topic registers the schema under `<topic>-value`, which
    makes a request to the registry.

    Args:
        topic (str): The target Kafka topic, used for schema subject naming.
        data (Any): The payload to serialize (dictionary or Pydantic model).

    Returns:
        bytes: The Avro-encoded byte string, with the Confluent prefix.

    Raises:
        SchemaRegistryError: If the registry refuses the schema.
        httpx.TransportError: If no registry URL could be reached.
    """
    payload = extract_dict(data)
    prefix = self._prefixes.get(topic)
    if prefix is None:
        subject = f"{topic}-value"
        schema_id = self._client.register(subject, self._schema_str, "AVRO")
        prefix = self._prefixes[topic] = self._frame(schema_id, b"")
    return self._write(prefix, payload)
```

### desflow.connectors.egress.kafka.GlueAvroSerializer

```python
GlueAvroSerializer(
    registry_name, schema_str, **boto3_kwargs
)
```

Lazy-loaded serializer for AWS Glue Schema Registry using boto3.

This class converts simulation data into Avro-encoded byte strings, integrating directly with AWS Glue Schema Registry for schema validation.

Initializes the AWS Glue Avro serializer.

The constructor makes no call to Glue. The first `serialize` for a topic finds or registers the schema.

Parameters:

| Name             | Type  | Description                                                                                                                                                                | Default    |
| ---------------- | ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str` | The name of the AWS Glue Schema Registry.                                                                                                                                  | *required* |
| `schema_str`     | `str` | The Avro schema defined as a JSON string (typically generated from a dataclasses-avroschema AvroBaseModel via .avro_schema(); a plain Pydantic model does not provide it). | *required* |
| `**boto3_kwargs` | `Any` | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id).                                                            | `{}`       |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'boto3' or 'fastavro' package is not installed. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(self, registry_name: str, schema_str: str, **boto3_kwargs: Any):
    """
    Initializes the AWS Glue Avro serializer.

    The constructor makes no call to Glue. The first `serialize` for a topic finds
    or registers the schema.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        schema_str (str): The Avro schema defined as a JSON string (typically
            generated from a dataclasses-avroschema `AvroBaseModel` via
            `.avro_schema()`; a plain Pydantic model does not provide it).
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3' or 'fastavro' package is not installed.
    """
    try:
        import boto3  # noqa: F401
        import fastavro  # noqa: F401

        from desflow.connectors._schema_registry import avro
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
            no_references,
        )
        from desflow.connectors._schema_registry.wire import frame_glue
    except ImportError:
        raise ImportError(
            "The 'boto3' and 'fastavro' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._avro = avro
    self._frame = frame_glue
    # Glue finds a version by the exact definition string. Writing it through
    # json makes the spacing the same, so a schema written with other spacing is
    # the same version; one written with its keys in another order is not.
    self._definition = json.dumps(json.loads(schema_str))
    self._parsed = avro.parse_writer_schema(schema_str, (), no_references)
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into an Avro byte string using AWS Glue.

The first call for a topic finds or registers the schema under `<topic>-value`, which calls Glue.

Parameters:

| Name    | Type  | Description                                              | Default    |
| ------- | ----- | -------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic.                                  | *required* |
| `data`  | `Any` | The payload to serialize (dictionary or Pydantic model). | *required* |

Returns:

| Name    | Type    | Description                                         |
| ------- | ------- | --------------------------------------------------- |
| `bytes` | `bytes` | The Avro-encoded byte string, with the Glue prefix. |

Raises:

| Type                  | Description                                                        |
| --------------------- | ------------------------------------------------------------------ |
| `SchemaRegistryError` | If a Glue call fails or the new version does not become available. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into an Avro byte string using AWS Glue.

    The first call for a topic finds or registers the schema under
    `<topic>-value`, which calls Glue.

    Args:
        topic (str): The target Kafka topic.
        data (Any): The payload to serialize (dictionary or Pydantic model).

    Returns:
        bytes: The Avro-encoded byte string, with the Glue prefix.

    Raises:
        SchemaRegistryError: If a Glue call fails or the new version does not
            become available.
    """
    payload = extract_dict(data)
    version_id = self._client.version_for(
        f"{topic}-value", self._definition, "AVRO"
    )
    return self._frame(
        version_id, self._avro.encode_standard(self._parsed, payload)
    )
```

### desflow.connectors.egress.kafka.ConfluentJsonSchemaSerializer

```python
ConfluentJsonSchemaSerializer(
    registry_url,
    schema_str,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded serializer for Confluent Schema Registry using jsonschema and httpx.

This class converts simulation data into JSON in the Confluent wire format. It checks each record against the schema, registers the schema under the subject `<topic>-value` on the first record of each topic, and reuses the schema id after that.

Initializes the Confluent JSON Schema serializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                              | Default      |
| -------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                      | *required*   |
| `schema_str`   | `str`                         | The JSON Schema as a JSON string. A schema with no $schema is checked as Draft 2020-12, as confluent-kafka does.                         | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                     | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                      | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                    | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit. | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                   | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                 | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.            | `UNSET`      |

Raises:

| Type                 | Description                                              |
| -------------------- | -------------------------------------------------------- |
| `ImportError`        | If the 'jsonschema' or 'httpx' package is not installed. |
| `SerializationError` | If the schema is not valid JSON or not a valid schema.   |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    schema_str: str,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent JSON Schema serializer. It makes no request to the
    registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        schema_str (str): The JSON Schema as a JSON string. A schema with no
            `$schema` is checked as Draft 2020-12, as confluent-kafka does.
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'jsonschema' or 'httpx' package is not installed.
        SerializationError: If the schema is not valid JSON or not a valid schema.
    """
    try:
        import httpx  # noqa: F401
        import jsonschema  # noqa: F401

        from desflow.connectors._schema_registry import json_schema
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.wire import frame_confluent
    except ImportError:
        raise ImportError(
            "The 'jsonschema' and 'httpx' packages are required to use "
            "ConfluentJsonSchemaSerializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._json_schema = json_schema
    self._frame = frame_confluent
    self._schema_str = schema_str
    self._validator = json_schema.validator(json_schema.load(schema_str))
    self._write = json_schema.make_writer(self._validator)
    # The Confluent prefix of each topic whose schema is registered
    self._prefixes: Dict[str, bytes] = {}
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into a JSON byte string.

The first call for a topic registers the schema under `<topic>-value`, which makes a request to the registry.

Parameters:

| Name    | Type  | Description                                              | Default    |
| ------- | ----- | -------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic, used for schema subject naming.  | *required* |
| `data`  | `Any` | The payload to serialize (dictionary or Pydantic model). | *required* |

Returns:

| Name    | Type    | Description                                |
| ------- | ------- | ------------------------------------------ |
| `bytes` | `bytes` | The JSON bytes, with the Confluent prefix. |

Raises:

| Type                  | Description                              |
| --------------------- | ---------------------------------------- |
| `SerializationError`  | If the record does not match the schema. |
| `SchemaRegistryError` | If the registry refuses the schema.      |
| `TransportError`      | If no registry URL could be reached.     |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into a JSON byte string.

    The first call for a topic registers the schema under `<topic>-value`, which
    makes a request to the registry.

    Args:
        topic (str): The target Kafka topic, used for schema subject naming.
        data (Any): The payload to serialize (dictionary or Pydantic model).

    Returns:
        bytes: The JSON bytes, with the Confluent prefix.

    Raises:
        SerializationError: If the record does not match the schema.
        SchemaRegistryError: If the registry refuses the schema.
        httpx.TransportError: If no registry URL could be reached.
    """
    prefix = self._prefixes.get(topic)
    body = self._write(prefix or b"", extract_dict(data))
    if prefix is not None:
        return body
    schema_id = self._client.register(f"{topic}-value", self._schema_str, "JSON")
    prefix = self._prefixes[topic] = self._frame(schema_id, b"")
    return prefix + body
```

### desflow.connectors.egress.kafka.ConfluentProtobufSerializer

```python
ConfluentProtobufSerializer(
    registry_url,
    message_type,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded serializer for Confluent Schema Registry using protobuf and httpx.

This class converts simulation data into Protobuf messages in the Confluent wire format. The schema is the file of the message class. On the first record of each topic it registers the files that the schema imports, then the schema under the subject `<topic>-value`, and it reuses the schema id after that.

Initializes the Confluent Protobuf serializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                              | Default      |
| -------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                      | *required*   |
| `message_type` | `type[Message]`               | The generated Protobuf message class. Its file is registered as the schema.                                                              | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                     | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                      | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                    | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit. | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                   | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                 | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.            | `UNSET`      |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'protobuf' or 'httpx' package is not installed. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    message_type: Any,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent Protobuf serializer. It makes no request to the
    registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        message_type (type[Message]): The generated Protobuf message class. Its
            file is registered as the schema.
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'protobuf' or 'httpx' package is not installed.
    """
    try:
        import google.protobuf  # noqa: F401
        import httpx  # noqa: F401

        from desflow.connectors._schema_registry import protobuf
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.wire import frame_confluent
    except ImportError:
        raise ImportError(
            "The 'protobuf' and 'httpx' packages are required to use "
            "ConfluentProtobufSerializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._protobuf = protobuf
    self._frame = frame_confluent
    self._message_type = message_type
    self._schema_str = protobuf.file_descriptor_b64(message_type.DESCRIPTOR.file)
    self._indexes = protobuf.confluent_indexes(message_type.DESCRIPTOR)
    # The files the schema imports, registered on the first record.
    self._references: Optional[list] = None
    self._lock = threading.Lock()
    # The Confluent prefix and index of each topic whose schema is registered
    self._prefixes: Dict[str, bytes] = {}
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into a Protobuf byte string.

The first call registers the imported files and, for a topic, the schema under `<topic>-value`, which makes requests to the registry.

Parameters:

| Name    | Type  | Description                                                                                                     | Default    |
| ------- | ----- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic, used for schema subject naming.                                                         | *required* |
| `data`  | `Any` | An instance of the message class, or a dictionary or Pydantic model. A key the schema does not have is dropped. | *required* |

Returns:

| Name    | Type    | Description                                                      |
| ------- | ------- | ---------------------------------------------------------------- |
| `bytes` | `bytes` | The Protobuf bytes, with the Confluent prefix and message index. |

Raises:

| Type                  | Description                                   |
| --------------------- | --------------------------------------------- |
| `SerializationError`  | If the record does not fit the message class. |
| `SchemaRegistryError` | If the registry refuses a schema.             |
| `TransportError`      | If no registry URL could be reached.          |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into a Protobuf byte string.

    The first call registers the imported files and, for a topic, the schema under
    `<topic>-value`, which makes requests to the registry.

    Args:
        topic (str): The target Kafka topic, used for schema subject naming.
        data (Any): An instance of the message class, or a dictionary or Pydantic
            model. A key the schema does not have is dropped.

    Returns:
        bytes: The Protobuf bytes, with the Confluent prefix and message index.

    Raises:
        SerializationError: If the record does not fit the message class.
        SchemaRegistryError: If the registry refuses a schema.
        httpx.TransportError: If no registry URL could be reached.
    """
    body = self._protobuf.encode(self._message_type, extract_dict(data))
    prefix = self._prefixes.get(topic)
    if prefix is None:
        schema_id = self._client.register(
            f"{topic}-value", self._schema_str, "PROTOBUF", self._imports()
        )
        prefix = self._prefixes[topic] = self._frame(schema_id, self._indexes)
    return prefix + body
```

### desflow.connectors.egress.kafka.GlueJsonSchemaSerializer

```python
GlueJsonSchemaSerializer(
    registry_name, schema_str, **boto3_kwargs
)
```

Lazy-loaded serializer for AWS Glue Schema Registry using boto3 and fastjsonschema.

This class converts simulation data into JSON with the AWS Glue prefix. It checks each record against the schema as aws-glue-schema-registry 1.1.3 did, so a missing property that has a `default` is filled in.

Initializes the AWS Glue JSON Schema serializer.

The constructor makes no call to Glue. The first `serialize` for a topic finds or registers the schema.

Parameters:

| Name             | Type  | Description                                                                                                     | Default    |
| ---------------- | ----- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str` | The name of the AWS Glue Schema Registry.                                                                       | *required* |
| `schema_str`     | `str` | The JSON Schema as a JSON string.                                                                               | *required* |
| `**boto3_kwargs` | `Any` | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id). | `{}`       |

Raises:

| Type                 | Description                                                  |
| -------------------- | ------------------------------------------------------------ |
| `ImportError`        | If the 'boto3' or 'fastjsonschema' package is not installed. |
| `SerializationError` | If the schema is not valid JSON or cannot be compiled.       |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(self, registry_name: str, schema_str: str, **boto3_kwargs: Any):
    """
    Initializes the AWS Glue JSON Schema serializer.

    The constructor makes no call to Glue. The first `serialize` for a topic finds
    or registers the schema.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        schema_str (str): The JSON Schema as a JSON string.
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3' or 'fastjsonschema' package is not installed.
        SerializationError: If the schema is not valid JSON or cannot be compiled.
    """
    try:
        import boto3  # noqa: F401
        import fastjsonschema  # noqa: F401

        from desflow.connectors._schema_registry import glue_json
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
        )
        from desflow.connectors._schema_registry.wire import frame_glue
    except ImportError:
        raise ImportError(
            "The 'boto3' and 'fastjsonschema' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._glue_json = glue_json
    self._frame = frame_glue
    try:
        schema = json.loads(schema_str)
    except ValueError as error:
        raise SerializationError(
            f"The JSON Schema is not valid JSON: {error}"
        ) from error
    # aws-glue-schema-registry 1.1.3 sent the schema as orjson wrote it.
    self._definition = orjson.dumps(schema).decode()
    self._validate = glue_json.validator(self._definition)
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into a JSON byte string using AWS Glue.

The first call for a topic finds or registers the schema under `<topic>-value`, which calls Glue.

Parameters:

| Name    | Type  | Description                                              | Default    |
| ------- | ----- | -------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic.                                  | *required* |
| `data`  | `Any` | The payload to serialize (dictionary or Pydantic model). | *required* |

Returns:

| Name    | Type    | Description                           |
| ------- | ------- | ------------------------------------- |
| `bytes` | `bytes` | The JSON bytes, with the Glue prefix. |

Raises:

| Type                  | Description                                                        |
| --------------------- | ------------------------------------------------------------------ |
| `SerializationError`  | If the record does not match the schema.                           |
| `SchemaRegistryError` | If a Glue call fails or the new version does not become available. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into a JSON byte string using AWS Glue.

    The first call for a topic finds or registers the schema under
    `<topic>-value`, which calls Glue.

    Args:
        topic (str): The target Kafka topic.
        data (Any): The payload to serialize (dictionary or Pydantic model).

    Returns:
        bytes: The JSON bytes, with the Glue prefix.

    Raises:
        SerializationError: If the record does not match the schema.
        SchemaRegistryError: If a Glue call fails or the new version does not
            become available.
    """
    body = self._glue_json.encode(self._validate, extract_dict(data))
    version_id = self._client.version_for(
        f"{topic}-value", self._definition, "JSON"
    )
    return self._frame(version_id, body)
```

### desflow.connectors.egress.kafka.GlueProtobufSerializer

```python
GlueProtobufSerializer(
    registry_name, message_type, schema_str, **boto3_kwargs
)
```

Lazy-loaded serializer for AWS Glue Schema Registry using boto3 and protobuf.

This class converts simulation data into Protobuf messages with the AWS Glue prefix and message index. Glue stores the schema as `.proto` text, which the caller passes in, because protobuf cannot print it from the message class.

Initializes the AWS Glue Protobuf serializer.

The constructor makes no call to Glue. The first `serialize` for a topic finds or registers the schema.

Parameters:

| Name             | Type            | Description                                                                                                                                                                   | Default    |
| ---------------- | --------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str`           | The name of the AWS Glue Schema Registry.                                                                                                                                     | *required* |
| `message_type`   | `type[Message]` | The generated Protobuf message class.                                                                                                                                         | *required* |
| `schema_str`     | `str`           | The text of the .proto file that the class was generated from. It is registered as the schema as it is, so it must declare the same messages, in the same file, as the class. | *required* |
| `**boto3_kwargs` | `Any`           | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id).                                                               | `{}`       |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'boto3' or 'protobuf' package is not installed. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def __init__(
    self,
    registry_name: str,
    message_type: Any,
    schema_str: str,
    **boto3_kwargs: Any,
):
    """
    Initializes the AWS Glue Protobuf serializer.

    The constructor makes no call to Glue. The first `serialize` for a topic finds
    or registers the schema.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        message_type (type[Message]): The generated Protobuf message class.
        schema_str (str): The text of the `.proto` file that the class was
            generated from. It is registered as the schema as it is, so it must
            declare the same messages, in the same file, as the class.
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3' or 'protobuf' package is not installed.
    """
    try:
        import boto3  # noqa: F401
        import google.protobuf  # noqa: F401

        from desflow.connectors._schema_registry import protobuf
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
        )
        from desflow.connectors._schema_registry.wire import frame_glue
    except ImportError:
        raise ImportError(
            "The 'boto3' and 'protobuf' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._protobuf = protobuf
    self._frame = frame_glue
    self._message_type = message_type
    self._definition = schema_str
    self._index = protobuf.glue_index(message_type.DESCRIPTOR)
```

#### Methods:

##### serialize

```python
serialize(topic, data)
```

Serializes the given data into a Protobuf byte string using AWS Glue.

The first call for a topic finds or registers the schema under `<topic>-value`, which calls Glue.

Parameters:

| Name    | Type  | Description                                                                                                     | Default    |
| ------- | ----- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `topic` | `str` | The target Kafka topic.                                                                                         | *required* |
| `data`  | `Any` | An instance of the message class, or a dictionary or Pydantic model. A key the schema does not have is dropped. | *required* |

Returns:

| Name    | Type    | Description                                                 |
| ------- | ------- | ----------------------------------------------------------- |
| `bytes` | `bytes` | The Protobuf bytes, with the Glue prefix and message index. |

Raises:

| Type                  | Description                                                        |
| --------------------- | ------------------------------------------------------------------ |
| `SerializationError`  | If the record does not fit the message class.                      |
| `SchemaRegistryError` | If a Glue call fails or the new version does not become available. |

Source code in `src/desflow/connectors/egress/kafka.py`

```python
def serialize(self, topic: str, data: Any) -> bytes:
    """
    Serializes the given data into a Protobuf byte string using AWS Glue.

    The first call for a topic finds or registers the schema under
    `<topic>-value`, which calls Glue.

    Args:
        topic (str): The target Kafka topic.
        data (Any): An instance of the message class, or a dictionary or Pydantic
            model. A key the schema does not have is dropped.

    Returns:
        bytes: The Protobuf bytes, with the Glue prefix and message index.

    Raises:
        SerializationError: If the record does not fit the message class.
        SchemaRegistryError: If a Glue call fails or the new version does not
            become available.
    """
    body = self._protobuf.encode(self._message_type, extract_dict(data))
    version_id = self._client.version_for(
        f"{topic}-value", self._definition, "PROTOBUF"
    )
    return self._frame(version_id, self._index + body)
```

### desflow.connectors.egress.kafka.SchemaRegistryError

```python
SchemaRegistryError(http_status, error_code, message)
```

Bases: `RuntimeError`

A schema registry call failed, or its answer was an error or an unusable version.

Attributes:

| Name          | Type  | Description                                                                                                                                                              |
| ------------- | ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `http_status` | `int` | The HTTP status of the response, or -1 when the call failed before the registry answered (credentials, endpoint) or the answer was a schema version that cannot be used. |
| `error_code`  | \`int | str\`                                                                                                                                                                    |
| `message`     | `str` | The registry's message, the raw body when it was not JSON, or desflow's description of the failure.                                                                      |

Source code in `src/desflow/connectors/_schema_registry/errors.py`

```python
def __init__(self, http_status: int, error_code: int | str, message: str):
    self.http_status = http_status
    self.error_code = error_code
    self.message = message
    super().__init__(
        f"Schema registry error {http_status} ({error_code}): {message}"
    )
```

### desflow.connectors.egress.kafka.SerializationError

Bases: `ValueError`

A payload or a schema cannot be written or read.

Raised for data too short to hold the registry's framing, a magic byte that is not known, a schema of a format the class does not handle, and a schema with rules that desflow does not run.

## Connectors (Ingress)

### desflow.connectors.ingress.base.BaseIngress

Base class for all ingress providers in the simulation.

Ingress providers act as asynchronous listeners that bridge external data sources (such as Kafka topics, Redis channels, or local schedules) with the simulation's internal state. They are responsible for fetching updates and placing them into a thread-safe queue for the registry to process.

Attributes:

| Name             | Type  | Description |
| ---------------- | ----- | ----------- |
| `stream_arrival` | \`str | None\`      |

#### Methods:

##### queue_item

```python
queue_item(data)
```

The item a decoded message becomes on the ingress queue.

A change with a `key` changes that key of a mapping variable, and a null `value` then removes the key.

Parameters:

| Name   | Type  | Description          | Default    |
| ------ | ----- | -------------------- | ---------- |
| `data` | `Any` | The decoded message. | *required* |

Returns:

| Name  | Type  | Description                                                                                                                           |
| ----- | ----- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `Any` | `Any` | A StreamMessage when the connector has a stream_arrival, a KeyedChange when the message has a key, otherwise what parse_change gives. |

Raises:

| Type         | Description                                                                                     |
| ------------ | ----------------------------------------------------------------------------------------------- |
| `ValueError` | As parse_change, for a connector with no stream_arrival. A null value is accepted beside a key. |

Source code in `src/desflow/connectors/ingress/base.py`

```python
def queue_item(self, data: Any) -> Any:
    """
    The item a decoded message becomes on the ingress queue.

    A change with a `key` changes that key of a mapping variable, and a null
    `value` then removes the key.

    Args:
        data: The decoded message.

    Returns:
        Any: A `StreamMessage` when the connector has a `stream_arrival`, a
            `KeyedChange` when the message has a `key`, otherwise what
            `parse_change` gives.

    Raises:
        ValueError: As `parse_change`, for a connector with no `stream_arrival`. A
            null `value` is accepted beside a `key`.
    """
    if self.stream_arrival is not None:
        return StreamMessage(self.stream_arrival, data)
    key = data.get("key") if isinstance(data, dict) else None
    if key is None:
        return parse_change(data)
    path = data.get("path")
    if isinstance(path, str) and path and "value" in data:
        return KeyedChange(path, data["value"], key)
    return KeyedChange(*parse_change(data), key)
```

##### run

```python
run(ingress_queue)
```

Listens to an external source and pushes updates to the ingress queue.

This method should be implemented as an asynchronous loop that waits for external signals or data and converts them into (path, value) tuples suitable for the SimulationRegistry.

Parameters:

| Name            | Type    | Description                                                                      | Default    |
| --------------- | ------- | -------------------------------------------------------------------------------- | ---------- |
| `ingress_queue` | `Queue` | A thread-safe queue used to transmit updates to the main simulation environment. | *required* |

Raises:

| Type                  | Description                                    |
| --------------------- | ---------------------------------------------- |
| `NotImplementedError` | If the subclass does not override this method. |

Source code in `src/desflow/connectors/ingress/base.py`

```python
async def run(self, ingress_queue: queue.Queue) -> None:
    """
    Listens to an external source and pushes updates to the ingress queue.

    This method should be implemented as an asynchronous loop that waits
    for external signals or data and converts them into (path, value)
    tuples suitable for the SimulationRegistry.

    Args:
        ingress_queue: A thread-safe queue used to transmit updates
            to the main simulation environment.

    Raises:
        NotImplementedError: If the subclass does not override this method.
    """
    raise NotImplementedError("Subclasses must implement the run method.")
```

### desflow.connectors.ingress.file.FileIngress

```python
FileIngress(path, poll=1.0)
```

Bases: `BaseIngress`

Ingress provider that applies the entries of a local YAML file when you edit it.

The file is a mapping of registry paths to values, one `path: value` line each:

```text
Shop.resources.packers.current_cap: 3
Shop.arrival.orders.rate: 0.5
```

The connector needs no service and no extra. It checks the file's modification time every `poll` wall-clock seconds and reads the file only when the time has changed. The file as it stands when the run starts counts as a first read.

An entry is applied when it first appears or when its value differs from the last valid read. An entry that is removed changes nothing. A file that does not exist yet, or is empty, is waited for without a log line. A file that is not valid YAML, or is not a mapping, is logged as one WARNING line and skipped, and the next valid read is compared with the last valid one. An entry with an empty path or a null value is logged as one WARNING line and skipped, as the other ingress connectors do.

Attributes:

| Name   | Type    | Description                                                        |
| ------ | ------- | ------------------------------------------------------------------ |
| `path` | `Path`  | The file to watch.                                                 |
| `poll` | `float` | Wall-clock seconds between checks of the file's modification time. |

Initializes the FileIngress.

Parameters:

| Name   | Type               | Description                                                                                                                                                                              | Default    |
| ------ | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `path` | `Union[str, Path]` | The YAML file to watch. A relative path is relative to the working directory of the run.                                                                                                 | *required* |
| `poll` | `float`            | Wall-clock seconds between checks of the file's modification time. The default is 1.0 second, so a saved edit lands within about one second; pass a smaller value for a faster reaction. | `1.0`      |

Source code in `src/desflow/connectors/ingress/file.py`

```python
def __init__(self, path: Union[str, Path], poll: float = 1.0):
    """
    Initializes the FileIngress.

    Args:
        path: The YAML file to watch. A relative path is relative to the
            working directory of the run.
        poll: Wall-clock seconds between checks of the file's modification
            time. The default is 1.0 second, so a saved edit lands within
            about one second; pass a smaller value for a faster reaction.
    """
    self.path = Path(path)
    self.poll = checked_poll(poll, "poll")
```

#### Methods:

##### run

```python
run(ingress_queue)
```

Watches the file and puts each new or changed entry on the queue.

Parameters:

| Name            | Type    | Description                                                                               | Default    |
| --------------- | ------- | ----------------------------------------------------------------------------------------- | ---------- |
| `ingress_queue` | `Queue` | A thread-safe queue used to transmit the (path, value) updates to the SimulationRegistry. | *required* |

Source code in `src/desflow/connectors/ingress/file.py`

```python
async def run(self, ingress_queue: queue.Queue) -> None:
    """
    Watches the file and puts each new or changed entry on the queue.

    Args:
        ingress_queue: A thread-safe queue used to transmit the (path, value)
            updates to the SimulationRegistry.
    """
    modified: Optional[Tuple[int, int]] = None
    seen: Optional[bytes] = None
    previous: Dict[Any, Any] = {}
    away = False
    try:
        while True:
            try:
                stat = self.path.stat()
            except FileNotFoundError:
                # Waited for without a log line; a file created later is read
                modified = None
            except OSError as error:
                # Such as a network drive that is away for a moment
                if not away:
                    logger.warning(
                        f"Cannot look at the ingress file {self.path}: {error}. "
                        f"It is tried again every {self.poll:g} s"
                    )
                away, modified = True, None
            else:
                away = False
                stamp = (stat.st_mtime_ns, stat.st_size)
                # A second save within one tick of the file system's clock keeps
                # the modification time, and can keep the size. While the file
                # is that new, its bytes are compared at each check.
                recent = time.time_ns() - stat.st_mtime_ns < _RECENT_NS
                if stamp != modified or recent:
                    try:
                        content: Optional[bytes] = self.path.read_bytes()
                    except OSError:
                        content = None
                    if stamp != modified or content != seen:
                        modified = stamp
                        seen = content
                        entries = self._read(content)
                        if entries is not None:
                            self._put_changes(entries, previous, ingress_queue)
                            previous = entries
            await asyncio.sleep(self.poll)
    except asyncio.CancelledError:
        pass
```

### desflow.connectors.ingress.kafka.KafkaIngress

```python
KafkaIngress(
    topic,
    bootstrap_servers,
    topic_deserializers=None,
    default_deserializer=None,
    topic_policy=None,
    ssl=None,
    sasl_oauth_token_provider=None,
    arrival=None,
    **kwargs,
)
```

Bases: `BaseIngress`

Reads parameter changes, or the entities of an arrival, from a Kafka topic.

This connector subscribes to a specified Kafka topic and decodes incoming messages into state updates for the SimulationRegistry. It reads JSON by default. `default_deserializer` or `topic_deserializers` sets another deserializer, such as Avro, JSON Schema or Protobuf.

The expected resulting dictionary format must contain a 'path' string and a non-null 'value' of any serializable type. A message that cannot be decoded or does not have both is logged as a warning and skipped. A schema registry that refuses the deserializer's credentials or access ends the task. With an `arrival`, each message starts an entity of that arrival instead.

Attributes:

| Name                   | Type                                       | Description                                                   |
| ---------------------- | ------------------------------------------ | ------------------------------------------------------------- |
| `topic`                | `str`                                      | The Kafka topic name used for configuration signals.          |
| `bootstrap_servers`    | `str`                                      | Comma-separated string of Kafka broker addresses.             |
| `topic_deserializers`  | `Optional[Dict[str, MessageDeserializer]]` | Mapping of topics to specific deserializers.                  |
| `default_deserializer` | `Optional[MessageDeserializer]`            | Fallback deserializer. Defaults to JsonDeserializer.          |
| `kwargs`               | `dict`                                     | Additional configuration parameters for the AIOKafkaConsumer. |

Initializes the KafkaIngress with connection and subscription details.

Parameters:

| Name                        | Type                                       | Description                                                                                                                                                                                                                                                                                                                                                                                             | Default    |
| --------------------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `topic`                     | `str`                                      | The Kafka topic to subscribe to.                                                                                                                                                                                                                                                                                                                                                                        | *required* |
| `bootstrap_servers`         | `str`                                      | Kafka broker address or list of addresses.                                                                                                                                                                                                                                                                                                                                                              | *required* |
| `topic_deserializers`       | `Optional[Dict[str, MessageDeserializer]]` | Mapping of topics to their specific deserializers.                                                                                                                                                                                                                                                                                                                                                      | `None`     |
| `default_deserializer`      | `Optional[MessageDeserializer]`            | Fallback deserializer if the topic isn't explicitly mapped.                                                                                                                                                                                                                                                                                                                                             | `None`     |
| `topic_policy`              | `Any`                                      | How the control topic is treated before the run: a mode word (create, drop_and_create or manual) or a mapping of mode, partitions, replication_factor and topic_configs. create, the default, creates the topic when it is missing, so a consumer started before any producer does not wait for a topic that is not there. drop_and_create deletes it and creates it again, and manual creates nothing. | `None`     |
| `ssl`                       | `Optional[Dict[str, Any]]`                 | The keys cafile, certfile, keyfile and password, passed to aiokafka.helpers.create_ssl_context. The result is the consumer's ssl_context; set security_protocol to SSL or SASL_SSL as well.                                                                                                                                                                                                             | `None`     |
| `sasl_oauth_token_provider` | `Any`                                      | {type: aws_msk_iam, region: <region>} builds the token provider for Amazon MSK IAM, which needs the package aws-msk-iam-sasl-signer-python; a token provider object is used as it is.                                                                                                                                                                                                                   | `None`     |
| `arrival`                   | `Optional[str]`                            | The arrival with a stream that each message starts an entity of. The message is then any JSON object, with no path or value.                                                                                                                                                                                                                                                                            | `None`     |
| `**kwargs`                  | `Any`                                      | Arbitrary keyword arguments passed to the underlying AIOKafkaConsumer.                                                                                                                                                                                                                                                                                                                                  | `{}`       |

Raises:

| Type          | Description                                                                                            |
| ------------- | ------------------------------------------------------------------------------------------------------ |
| `ValueError`  | If topic_policy, ssl or the token provider is malformed.                                               |
| `ImportError` | If sasl_oauth_token_provider asks for aws_msk_iam and aws-msk-iam-sasl-signer-python is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(
    self,
    topic: str,
    bootstrap_servers: str,
    topic_deserializers: Optional[Dict[str, MessageDeserializer]] = None,
    default_deserializer: Optional[MessageDeserializer] = None,
    topic_policy: Any = None,
    ssl: Optional[Dict[str, Any]] = None,
    sasl_oauth_token_provider: Any = None,
    arrival: Optional[str] = None,
    **kwargs: Any,
):
    """
    Initializes the KafkaIngress with connection and subscription details.

    Args:
        topic: The Kafka topic to subscribe to.
        bootstrap_servers: Kafka broker address or list of addresses.
        topic_deserializers: Mapping of topics to their specific deserializers.
        default_deserializer: Fallback deserializer if the topic isn't explicitly mapped.
        topic_policy: How the control topic is treated before the run: a mode word
            (`create`, `drop_and_create` or `manual`) or a mapping of `mode`,
            `partitions`, `replication_factor` and `topic_configs`. `create`,
            the default, creates the topic when it is missing, so a consumer
            started before any producer does not wait for a topic that is not
            there. `drop_and_create` deletes it and creates it again, and
            `manual` creates nothing.
        ssl: The keys `cafile`, `certfile`, `keyfile` and `password`, passed to
            `aiokafka.helpers.create_ssl_context`. The result is the consumer's
            `ssl_context`; set `security_protocol` to `SSL` or `SASL_SSL` as well.
        sasl_oauth_token_provider: `{type: aws_msk_iam, region: <region>}` builds
            the token provider for Amazon MSK IAM, which needs the package
            `aws-msk-iam-sasl-signer-python`; a token provider object is used as
            it is.
        arrival: The arrival with a `stream` that each message starts an entity
            of. The message is then any JSON object, with no `path` or `value`.
        **kwargs: Arbitrary keyword arguments passed to the underlying AIOKafkaConsumer.

    Raises:
        ValueError: If `topic_policy`, `ssl` or the token provider is malformed.
        ImportError: If `sasl_oauth_token_provider` asks for `aws_msk_iam` and
            `aws-msk-iam-sasl-signer-python` is not installed.
    """
    self.topic = topic
    self.bootstrap_servers = bootstrap_servers
    self.stream_arrival = arrival

    self.topic_deserializers = topic_deserializers or {}
    self.default_deserializer = default_deserializer or JsonDeserializer()

    self.topic_policy = read_topic_policy(topic_policy)
    self.kwargs = with_security(kwargs, ssl, sasl_oauth_token_provider)
```

#### Methods:

##### run

```python
run(ingress_queue)
```

Consumes parameter changes from Kafka and puts each on the ingress queue.

Each message is read as JSON with `path` and `value`; a message that cannot be read is logged and skipped. A deserializer runs in a worker thread, because it may call a schema registry, which waits and retries, and must not hold the loop that every ingress connector of the run shares. A registry that fails for a time (a 5xx status, a throttled call, a timeout or a lost connection) keeps the message, which is decoded again after a longer wait. A registry that refuses the deserializer's credentials or access (a 401 or 403 status, or the Glue error `AccessDeniedException`) would refuse every message, so it ends the task.

Parameters:

| Name            | Type    | Description                                                             | Default    |
| --------------- | ------- | ----------------------------------------------------------------------- | ---------- |
| `ingress_queue` | `Queue` | The queue the environment applies changes from, as (path, value) pairs. | *required* |

Raises:

| Type                  | Description                                                       |
| --------------------- | ----------------------------------------------------------------- |
| `SchemaRegistryError` | If the registry refuses the deserializer's credentials or access. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
async def run(self, ingress_queue: queue.Queue) -> None:
    """Consumes parameter changes from Kafka and puts each on the ingress queue.

    Each message is read as JSON with `path` and `value`; a message that cannot be
    read is logged and skipped. A deserializer runs in a worker thread, because it
    may call a schema registry, which waits and retries, and must not hold the loop
    that every ingress connector of the run shares. A registry that fails for a time (a
    5xx status, a throttled call, a timeout or a lost connection) keeps the message,
    which is decoded again after a longer wait. A registry that refuses the
    deserializer's credentials or access (a 401 or 403 status, or the Glue error
    `AccessDeniedException`) would refuse every message, so it ends the task.

    Args:
        ingress_queue: The queue the environment applies changes from, as
            `(path, value)` pairs.

    Raises:
        SchemaRegistryError: If the registry refuses the deserializer's
            credentials or access.
    """
    # A broker that is down at the start refuses the topic policy. It is applied
    # again before each start of the consumer until a consumer has started, and
    # not after that: a `drop_and_create` would delete the control topic's
    # messages.
    topic_failed = await asyncio.to_thread(self._create_topic)
    # Where a consumer without a group had read to when it failed. Kafka keeps that
    # only for a group, and the next one would start at `auto_offset_reset`
    read_to: Dict[Any, int] = {}
    backoff = 1.0
    while True:
        try:
            if topic_failed:
                topic_failed = await asyncio.to_thread(self._create_topic)
            consumer = AIOKafkaConsumer(
                self.topic, bootstrap_servers=self.bootstrap_servers, **self.kwargs
            )
            try:
                # Started inside the try, so a failed start also closes the
                # consumer: aiokafka leaves it open otherwise.
                await consumer.start()
                logger.info(f"Connected to Kafka Ingress topic: {self.topic}")
                backoff = 1.0
                topic_failed = False
                if read_to:
                    for partition in consumer.assignment():
                        if partition in read_to:
                            consumer.seek(partition, read_to[partition])

                async for msg in consumer:
                    try:
                        # Apply configured Deserializer strategy
                        deserializer = self.topic_deserializers.get(
                            msg.topic, self.default_deserializer
                        )

                        # Decode binary payload -> Python Dict. In a worker
                        # thread: a deserializer may call a schema registry,
                        # which waits and retries, and the loop is shared by
                        # every ingress connector of the run.
                        data = await self._deserialize(
                            deserializer, msg.topic, msg.value
                        )

                        # A simulation that is behind is not sent ever more: the
                        # messages wait in Kafka, not in memory
                        if ingress_queue.qsize() >= _MOST_WAITING:
                            await self._wait_for_room(ingress_queue, consumer)
                        ingress_queue.put(self.queue_item(data))

                    except Exception as e:
                        if refuses_access(e):
                            raise
                        logger.warning(f"Skipped a Kafka ingress message: {e}")
            except Exception:
                if not self.kwargs.get("group_id"):
                    await self._note_places(consumer, read_to)
                raise
            finally:
                await consumer.stop()

        except asyncio.CancelledError:
            logger.info("Kafka Ingress shut down requested. Exiting loop.")
            break
        except Exception as e:
            if refuses_access(e):
                raise
            logger.error(f"Kafka Ingress error: {e}. Retrying in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)
```

### desflow.connectors.ingress.local.LocalIngress

```python
LocalIngress(schedule)
```

Bases: `BaseIngress`

Ingress provider for deterministic, time-scheduled parameter updates.

This connector is primarily used for testing, benchmarking, or local simulation runs where parameter changes need to occur at specific wall-clock intervals without requiring an external message broker like Kafka. It feeds a pre-defined sequence of updates into the simulation registry based on relative delays.

Attributes:

| Name       | Type                           | Description                                                                                       |
| ---------- | ------------------------------ | ------------------------------------------------------------------------------------------------- |
| `schedule` | `List[Tuple[float, str, Any]]` | A chronologically sorted list of updates, where each tuple contains (delay_seconds, path, value). |

Initializes the LocalIngress and sorts the provided schedule.

Parameters:

| Name       | Type                           | Description                                                                                                                                                         | Default    |
| ---------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `schedule` | `List[Tuple[float, str, Any]]` | A list of tuples representing scheduled updates. Format: [(delay_from_start, "registry_path", new_value), ...]. The list is automatically sorted by the delay time. | *required* |

Source code in `src/desflow/connectors/ingress/local.py`

```python
def __init__(self, schedule: List[Tuple[float, str, Any]]):
    """
    Initializes the LocalIngress and sorts the provided schedule.

    Args:
        schedule: A list of tuples representing scheduled updates.
            Format: [(delay_from_start, "registry_path", new_value), ...].
            The list is automatically sorted by the delay time.
    """
    # Sort schedule by delay to ensure chronological processing
    self.schedule = sorted(schedule, key=lambda x: x[0])
```

#### Methods:

##### run

```python
run(ingress_queue)
```

Processes the schedule and pushes updates to the queue at the correct wall-clock times.

This method calculates the relative sleep intervals between scheduled events to ensure that updates are placed in the ingress queue precisely when requested. Because it uses `asyncio.sleep`, it does not block the main simulation execution.

Parameters:

| Name            | Type    | Description                                                                               | Default    |
| --------------- | ------- | ----------------------------------------------------------------------------------------- | ---------- |
| `ingress_queue` | `Queue` | A thread-safe queue used to transmit the (path, value) updates to the SimulationRegistry. | *required* |

Source code in `src/desflow/connectors/ingress/local.py`

```python
async def run(self, ingress_queue: queue.Queue) -> None:
    """
    Processes the schedule and pushes updates to the queue at the
    correct wall-clock times.

    This method calculates the relative sleep intervals between
    scheduled events to ensure that updates are placed in the
    ingress queue precisely when requested. Because it uses
    `asyncio.sleep`, it does not block the main simulation execution.

    Args:
        ingress_queue: A thread-safe queue used to transmit the
            (path, value) updates to the SimulationRegistry.
    """
    last_time = 0.0
    for delay, path, value in self.schedule:
        # Wait for the relative time difference
        await asyncio.sleep(delay - last_time)
        ingress_queue.put((path, value))
        last_time = delay
```

### desflow.connectors.ingress.postgres.PostgresIngress

```python
PostgresIngress(
    connection_dsn,
    table_name="simulation_params",
    poll_interval=2.0,
    **kwargs,
)
```

Bases: `BaseIngress`

Asynchronous ingress provider for polling updates from a PostgreSQL database.

This connector polls a specified configuration table for rows where 'is_applied' is FALSE. It parses the parameter path and value, forwards them to the simulation registry, and then updates the row to mark it as applied. A row with a null path or value is logged as a warning, skipped and marked as applied, so it is not read again.

Initializes the PostgresIngress.

Parameters:

| Name             | Type    | Description                                                                                                                | Default               |
| ---------------- | ------- | -------------------------------------------------------------------------------------------------------------------------- | --------------------- |
| `connection_dsn` | `str`   | PostgreSQL connection string (DSN).                                                                                        | *required*            |
| `table_name`     | `str`   | Table to poll for parameter updates. Must have columns: id (serial), path (text), value (text/json), is_applied (boolean). | `'simulation_params'` |
| `poll_interval`  | `float` | Seconds to wait between database polls.                                                                                    | `2.0`                 |
| `**kwargs`       | `Any`   | Additional connection pool arguments for asyncpg.                                                                          | `{}`                  |

Source code in `src/desflow/connectors/ingress/postgres.py`

```python
def __init__(
    self,
    connection_dsn: str,
    table_name: str = "simulation_params",
    poll_interval: float = 2.0,
    **kwargs: Any,
):
    """
    Initializes the PostgresIngress.

    Args:
        connection_dsn: PostgreSQL connection string (DSN).
        table_name: Table to poll for parameter updates. Must have columns:
                    id (serial), path (text), value (text/json), is_applied (boolean).
        poll_interval: Seconds to wait between database polls.
        **kwargs: Additional connection pool arguments for asyncpg.
    """
    self.dsn = connection_dsn
    self.table_name = table_name
    self.poll_interval = checked_poll(poll_interval, "poll_interval")
    self.kwargs = kwargs
    self.pool: asyncpg.Pool | None = None
```

#### Methods:

##### run

```python
run(ingress_queue)
```

Main execution loop fetching dynamic parameter updates from PostgreSQL.

If PostgreSQL does not answer at start, the ingress retries with a back-off that grows to one minute, as the Kafka ingress does. An error that no wait fixes, such as a `table_name` the server refuses, or a role that may read the table but not update it, ends the task at once. The rows of a poll are marked applied before their changes are sent, so an update that fails sends nothing. When the connection fails during that update, the next poll asks which rows the server marked and sends their changes.

Parameters:

| Name            | Type    | Description                                                                          | Default    |
| --------------- | ------- | ------------------------------------------------------------------------------------ | ---------- |
| `ingress_queue` | `Queue` | A thread-safe queue used to transmit (path, value) tuples to the SimulationRegistry. | *required* |

Raises:

| Type            | Description                                                                                                    |
| --------------- | -------------------------------------------------------------------------------------------------------------- |
| `PostgresError` | If the server refuses a setting, such as the password, table_name or the role's privilege to update the table. |

Source code in `src/desflow/connectors/ingress/postgres.py`

```python
async def run(self, ingress_queue: queue.Queue) -> None:
    """
    Main execution loop fetching dynamic parameter updates from PostgreSQL.

    If PostgreSQL does not answer at start, the ingress retries with a back-off
    that grows to one minute, as the Kafka ingress does. An error that no wait
    fixes, such as a `table_name` the server refuses, or a role that may read the table
    but not update it, ends the task at once. The rows of a poll are marked applied
    before their changes are sent, so an update that fails sends nothing. When the
    connection fails during that update, the next poll asks which rows the server
    marked and sends their changes.

    Args:
        ingress_queue: A thread-safe queue used to transmit (path, value)
            tuples to the SimulationRegistry.

    Raises:
        asyncpg.PostgresError: If the server refuses a setting, such as the
            password, `table_name` or the role's privilege to update the table.
    """
    try:
        await connect_with_retry(
            self._init_pool,
            self._close_pool,
            "PostgresIngress",
            is_temporary_postgres_error,
        )
        await self._ingest(ingress_queue)
    finally:
        await self._close_pool()
```

### desflow.connectors.ingress.redis.RedisIngress

```python
RedisIngress(
    url,
    channel_name="params",
    poll_interval=0.5,
    arrival=None,
    **kwargs,
)
```

Bases: `BaseIngress`

Asynchronous ingress provider for dynamic parameter updates via Redis Pub/Sub.

This connector utilizes `redis.asyncio` to listen on a specified Redis channel for parameter updates, parsing them from JSON, and pushing them to the simulation's internal update queue. Each message is a JSON object with `path` and `value`, such as `{"path": "Shop.arrival.orders.rate", "value": 10.0}`; a message that cannot be parsed or does not have both is logged as a warning and skipped. With an `arrival`, each message starts an entity of that arrival instead.

Attributes:

| Name            | Type     | Description                                |
| --------------- | -------- | ------------------------------------------ |
| `url`           | `str`    | The connection URL for the Redis server.   |
| `channel_name`  | `str`    | The Redis Pub/Sub channel to subscribe to. |
| `poll_interval` | `float`  | Sleep interval when no messages are found. |
| `client`        | \`Redis  | None\`                                     |
| `pubsub`        | \`PubSub | None\`                                     |
| `**kwargs`      | \`PubSub | None\`                                     |

Initializes the RedisIngress with connection and channel settings.

Parameters:

| Name            | Type            | Description                                                                                                                  | Default    |
| --------------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `url`           | `str`           | Redis connection URL (e.g., redis://127.0.0.1:6379/0).                                                                       | *required* |
| `channel_name`  | `str`           | Redis Pub/Sub channel to subscribe to.                                                                                       | `'params'` |
| `poll_interval` | `float`         | Sleep interval when no messages are found.                                                                                   | `0.5`      |
| `arrival`       | `Optional[str]` | The arrival with a stream that each message starts an entity of. The message is then any JSON object, with no path or value. | `None`     |
| `**kwargs`      | `Any`           | Additional configuration dictionary passed to redis.from_url.                                                                | `{}`       |

Source code in `src/desflow/connectors/ingress/redis.py`

```python
def __init__(
    self,
    url: str,
    channel_name: str = "params",
    poll_interval: float = 0.5,
    arrival: Optional[str] = None,
    **kwargs: Any,
):
    """
    Initializes the RedisIngress with connection and channel settings.

    Args:
        url: Redis connection URL (e.g., redis://127.0.0.1:6379/0).
        channel_name: Redis Pub/Sub channel to subscribe to.
        poll_interval: Sleep interval when no messages are found.
        arrival: The arrival with a `stream` that each message starts an entity
            of. The message is then any JSON object, with no `path` or `value`.
        **kwargs: Additional configuration dictionary passed to `redis.from_url`.
    """
    self.url = url
    self.channel_name = channel_name
    self.poll_interval = checked_poll(poll_interval, "poll_interval")
    self.stream_arrival = arrival
    self.kwargs = kwargs
    self.client: redis.Redis | None = None
    self.pubsub: redis.client.PubSub | None = None
```

#### Methods:

##### run

```python
run(update_queue)
```

The main execution loop for subscribing to Redis and receiving updates.

Continuously polls the Pub/Sub channel for incoming JSON messages containing `path` and `value`, placing successfully parsed updates onto the internal update queue. When Redis is down, refuses the subscription or the connection fails or stops answering, it logs the error and connects again with a back-off that grows to one minute, as the Kafka ingress does. The back-off starts again from the first wait once Redis confirms a subscription.

Parameters:

| Name           | Type    | Description                                                                                               | Default    |
| -------------- | ------- | --------------------------------------------------------------------------------------------------------- | ---------- |
| `update_queue` | `Queue` | A thread-safe queue where incoming parameters are pushed so they can be applied within the SimPy context. | *required* |

Raises:

| Type         | Description                                                                                                                                                |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If redis.from_url refuses the URL, such as one with a scheme it does not know. No wait fixes it, so it is raised at once, as the PostgreSQL connectors do. |
| `TypeError`  | If redis-py refuses a keyword setting, such as a misspelt socket_timeout, when it makes the connection. It is raised at once too.                          |

Source code in `src/desflow/connectors/ingress/redis.py`

```python
async def run(self, update_queue: queue.Queue) -> None:
    """
    The main execution loop for subscribing to Redis and receiving updates.

    Continuously polls the Pub/Sub channel for incoming JSON messages containing
    `path` and `value`, placing successfully parsed updates onto the
    internal update queue. When Redis is down, refuses the subscription or the
    connection fails or stops answering, it logs the error and connects again
    with a back-off that grows to one minute, as the Kafka ingress does. The
    back-off starts again from the first wait once Redis confirms a subscription.

    Args:
        update_queue: A thread-safe queue where incoming parameters are pushed
            so they can be applied within the SimPy context.

    Raises:
        ValueError: If `redis.from_url` refuses the URL, such as one with a scheme
            it does not know. No wait fixes it, so it is raised at once, as the
            PostgreSQL connectors do.
        TypeError: If redis-py refuses a keyword setting, such as a misspelt
            `socket_timeout`, when it makes the connection. It is raised at once
            too.
    """
    delay = FIRST_DELAY
    try:
        while True:
            subscribed = False
            try:
                self.client = redis.from_url(self.url, **self.kwargs)
                self.pubsub = self.client.pubsub()
                await self.pubsub.subscribe(self.channel_name)
                await self._confirm_subscription()
                subscribed = True
                logger.info(
                    f"RedisIngress subscribed to channel '{self.channel_name}'"
                )
                delay = FIRST_DELAY
                await self._receive(update_queue)
            except Exception as e:
                if isinstance(e, ValueError) and self.client is None:
                    # `redis.from_url` refused the URL: no wait fixes it
                    raise
                if isinstance(e, TypeError) and not subscribed:
                    # redis-py refused a keyword when it made the connection: no
                    # wait fixes it
                    raise
                logger.error(
                    f"RedisIngress connection failed: {e}. Retrying in {delay}s"
                )
                await self._disconnect()
                await asyncio.sleep(delay)
                delay = next_delay(delay)
    except asyncio.CancelledError:
        pass
    finally:
        await self._disconnect()
```

## Deserializers

### desflow.connectors.ingress.kafka.MessageDeserializer

Bases: `Protocol`

Protocol defining the interface for all Kafka ingress deserializers.

Any custom deserializer passed to `KafkaIngress` must implement the `deserialize` method according to this signature.

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a raw byte payload from Kafka into a Python object.

Parameters:

| Name      | Type    | Description                                          | Default    |
| --------- | ------- | ---------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed. | *required* |
| `payload` | `bytes` | The raw binary payload of the Kafka message.         | *required* |

Returns:

| Name  | Type  | Description                                                                    |
| ----- | ----- | ------------------------------------------------------------------------------ |
| `Any` | `Any` | The deserialized data, typically a dictionary containing a 'path' and 'value'. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a raw byte payload from Kafka into a Python object.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The raw binary payload of the Kafka message.

    Returns:
        Any: The deserialized data, typically a dictionary containing a 'path' and 'value'.
    """
    ...
```

### desflow.connectors.ingress.kafka.JsonDeserializer

Default fallback deserializer providing backward compatibility via standard JSON.

This deserializer assumes the incoming payload is a UTF-8 encoded JSON string.

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a JSON byte string.

Parameters:

| Name      | Type    | Description                                                   | Default    |
| --------- | ------- | ------------------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed (unused). | *required* |
| `payload` | `bytes` | The UTF-8 encoded JSON byte string.                           | *required* |

Returns:

| Name  | Type  | Description                                  |
| ----- | ----- | -------------------------------------------- |
| `Any` | `Any` | The parsed JSON data as a Python dictionary. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a JSON byte string.

    Args:
        topic (str): The Kafka topic from which the message was consumed (unused).
        payload (bytes): The UTF-8 encoded JSON byte string.

    Returns:
        Any: The parsed JSON data as a Python dictionary.
    """
    return json.loads(payload.decode("utf-8"))
```

### desflow.connectors.ingress.kafka.ConfluentAvroDeserializer

```python
ConfluentAvroDeserializer(
    registry_url,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded deserializer for Confluent Schema Registry using fastavro and httpx.

This class converts Avro-encoded byte strings back into Python dictionaries. It fetches the writer schema from the registry using the schema id (or GUID) in the message's prefix, once for each id, so no `schema_str` is required during initialization.

Initializes the Confluent Avro deserializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                              | Default      |
| -------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                      | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                     | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                      | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                    | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit. | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                   | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                 | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.            | `UNSET`      |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'fastavro' or 'httpx' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent Avro deserializer. It makes no request to the registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'fastavro' or 'httpx' package is not installed.
    """
    try:
        import fastavro  # noqa: F401
        import httpx  # noqa: F401

        from desflow.connectors._schema_registry import avro
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.rules import refuse_rules
        from desflow.connectors._schema_registry.wire import unframe_confluent
    except ImportError:
        raise ImportError(
            "The 'fastavro' and 'httpx' packages are required to use "
            "ConfluentAvroDeserializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._avro = avro
    self._refuse_rules = refuse_rules
    self._unframe = unframe_confluent
    # Parsed writer schemas by schema id or GUID. The client caches the
    # registry's responses; the parsed schema belongs to the Avro codec.
    self._parsed: Dict[Any, Any] = {}
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes an Avro-encoded byte string.

The first message with a schema id makes a request to the registry for the writer schema.

Parameters:

| Name      | Type    | Description                                               | Default    |
| --------- | ------- | --------------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed.      | *required* |
| `payload` | `bytes` | The Avro-encoded binary payload containing the schema ID. | *required* |

Returns:

| Name  | Type  | Description                                   |
| ----- | ----- | --------------------------------------------- |
| `Any` | `Any` | The deserialized data as a Python dictionary. |

Raises:

| Type                  | Description                                                                                                    |
| --------------------- | -------------------------------------------------------------------------------------------------------------- |
| `SerializationError`  | If the payload has no valid prefix, the writer schema is not Avro, or the schema has Data Contract read rules. |
| `SchemaRegistryError` | If the registry has no schema for the id.                                                                      |
| `TransportError`      | If no registry URL could be reached.                                                                           |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes an Avro-encoded byte string.

    The first message with a schema id makes a request to the registry for the
    writer schema.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The Avro-encoded binary payload containing the schema ID.

    Returns:
        Any: The deserialized data as a Python dictionary.

    Raises:
        SerializationError: If the payload has no valid prefix, the writer
            schema is not Avro, or the schema has Data Contract read rules.
        SchemaRegistryError: If the registry has no schema for the id.
        httpx.TransportError: If no registry URL could be reached.
    """
    schema_id, data = self._unframe(payload)
    return self._avro.decode(self._writer_schema(schema_id), data)
```

### desflow.connectors.ingress.kafka.GlueAvroDeserializer

```python
GlueAvroDeserializer(registry_name, **boto3_kwargs)
```

Lazy-loaded deserializer for AWS Glue Schema Registry.

This class converts Avro-encoded byte strings back into Python dictionaries, integrating directly with AWS Glue Schema Registry. It resolves schemas dynamically based on the metadata embedded in the AWS Glue message payload. A schema version of the JSON data format is read as JSON and validated against its schema.

Initializes the AWS Glue Avro deserializer.

The constructor makes no call to Glue. The first message with a schema version id fetches that version.

Parameters:

| Name             | Type  | Description                                                                                                     | Default    |
| ---------------- | ----- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str` | The name of the AWS Glue Schema Registry.                                                                       | *required* |
| `**boto3_kwargs` | `Any` | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id). | `{}`       |

Raises:

| Type          | Description                                                              |
| ------------- | ------------------------------------------------------------------------ |
| `ImportError` | If the 'boto3', 'fastavro' or 'fastjsonschema' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(self, registry_name: str, **boto3_kwargs: Any):
    """
    Initializes the AWS Glue Avro deserializer.

    The constructor makes no call to Glue. The first message with a schema version
    id fetches that version.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3', 'fastavro' or 'fastjsonschema' package is not
            installed.
    """
    try:
        import boto3  # noqa: F401
        import fastavro  # noqa: F401
        import fastjsonschema  # noqa: F401

        from desflow.connectors._schema_registry import avro, glue_json
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
            no_references,
        )
        from desflow.connectors._schema_registry.wire import unframe_glue
    except ImportError:
        raise ImportError(
            "The 'boto3', 'fastavro' and 'fastjsonschema' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._avro = avro
    self._glue_json = glue_json
    self._unframe = unframe_glue
    self._no_references = no_references
    # A reader for each schema version id, built from the version once.
    self._readers: Dict[Any, Callable[[bytes], Any]] = {}
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes an Avro or JSON byte string using AWS Glue.

Parameters:

| Name      | Type    | Description                                          | Default    |
| --------- | ------- | ---------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed. | *required* |
| `payload` | `bytes` | The binary payload with the Glue prefix.             | *required* |

Returns:

| Name  | Type  | Description                                       |
| ----- | ----- | ------------------------------------------------- |
| `Any` | `Any` | The record, a dict for a record or object schema. |

Raises:

| Type                  | Description                                                                                                                                                                                                                      |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SerializationError`  | If the payload has no valid Glue prefix, the schema version is of a data format other than AVRO or JSON, the JSON Schema cannot be compiled, or the data is not JSON, does not match its schema or cannot be checked against it. |
| `SchemaRegistryError` | If Glue has no available schema version for the id.                                                                                                                                                                              |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes an Avro or JSON byte string using AWS Glue.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The binary payload with the Glue prefix.

    Returns:
        Any: The record, a dict for a record or object schema.

    Raises:
        SerializationError: If the payload has no valid Glue prefix, the schema
            version is of a data format other than AVRO or JSON, the JSON Schema
            cannot be compiled, or the data is not JSON, does not match its
            schema or cannot be checked against it.
        SchemaRegistryError: If Glue has no available schema version for the id.
    """
    version_id, data = self._unframe(payload)
    return self._reader(version_id)(data)
```

### desflow.connectors.ingress.kafka.ConfluentJsonSchemaDeserializer

```python
ConfluentJsonSchemaDeserializer(
    registry_url,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded deserializer for Confluent Schema Registry using jsonschema and httpx.

This class converts JSON in the Confluent wire format back into Python dictionaries. It fetches the writer schema from the registry using the schema id (or GUID) in the message's prefix, once for each id, and checks each record against it.

Initializes the Confluent JSON Schema deserializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                              | Default      |
| -------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                      | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                     | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                      | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                    | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit. | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                   | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                 | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.            | `UNSET`      |

Raises:

| Type          | Description                                              |
| ------------- | -------------------------------------------------------- |
| `ImportError` | If the 'jsonschema' or 'httpx' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent JSON Schema deserializer. It makes no request to the
    registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'jsonschema' or 'httpx' package is not installed.
    """
    try:
        import httpx  # noqa: F401
        import jsonschema  # noqa: F401

        from desflow.connectors._schema_registry import json_schema
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.rules import refuse_rules
        from desflow.connectors._schema_registry.wire import unframe_confluent
    except ImportError:
        raise ImportError(
            "The 'jsonschema' and 'httpx' packages are required to use "
            "ConfluentJsonSchemaDeserializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._json_schema = json_schema
    self._refuse_rules = refuse_rules
    self._unframe = unframe_confluent
    # A validator for each schema id or GUID, built from the schema once.
    self._validators: Dict[Any, Any] = {}
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a JSON byte string with the Confluent prefix.

The first message with a schema id makes a request to the registry for the writer schema.

Parameters:

| Name      | Type    | Description                                          | Default    |
| --------- | ------- | ---------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed. | *required* |
| `payload` | `bytes` | The JSON payload with the Confluent prefix.          | *required* |

Returns:

| Name  | Type  | Description                              |
| ----- | ----- | ---------------------------------------- |
| `Any` | `Any` | The record, a dict for an object schema. |

Raises:

| Type                  | Description                                                                                                                                                     |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SerializationError`  | If the payload has no valid prefix, the writer schema is not JSON Schema or has Data Contract read rules, or the data is not JSON or does not match the schema. |
| `SchemaRegistryError` | If the registry has no schema for the id.                                                                                                                       |
| `TransportError`      | If no registry URL could be reached.                                                                                                                            |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a JSON byte string with the Confluent prefix.

    The first message with a schema id makes a request to the registry for the
    writer schema.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The JSON payload with the Confluent prefix.

    Returns:
        Any: The record, a dict for an object schema.

    Raises:
        SerializationError: If the payload has no valid prefix, the writer schema
            is not JSON Schema or has Data Contract read rules, or the data is
            not JSON or does not match the schema.
        SchemaRegistryError: If the registry has no schema for the id.
        httpx.TransportError: If no registry URL could be reached.
    """
    schema_id, data = self._unframe(payload)
    return self._json_schema.decode(self._validator(schema_id), data)
```

### desflow.connectors.ingress.kafka.ConfluentProtobufDeserializer

```python
ConfluentProtobufDeserializer(
    registry_url,
    message_type,
    *,
    auth=UNSET,
    verify=UNSET,
    cert=UNSET,
    timeout=UNSET,
    headers=UNSET,
    proxy=UNSET,
    max_retries=UNSET,
)
```

Lazy-loaded deserializer for Confluent Schema Registry using protobuf and httpx.

This class converts Protobuf messages in the Confluent wire format back into Python dictionaries. It reads each message as the class it is given, and skips the message index. It fetches the writer schema only to check its type and rules, once for each id.

Initializes the Confluent Protobuf deserializer. It makes no request to the registry.

`UNSET` as a default, in the signature or the Default column of the API page, means the argument was not given; each argument's description says its real default.

Parameters:

| Name           | Type                          | Description                                                                                                                              | Default      |
| -------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------ |
| `registry_url` | `str`                         | The base URL of the Confluent Schema Registry. Several URLs separated by commas are tried in order.                                      | *required*   |
| `message_type` | `type[Message]`               | The generated Protobuf message class that every message is read as.                                                                      | *required*   |
| `auth`         | `Optional[Tuple[str, str]]`   | A username and password for basic authentication, for example ("user", "pass"). The default is None.                                     | `UNSET`      |
| `verify`       | \`bool                        | str                                                                                                                                      | SSLContext\` |
| `cert`         | \`str                         | tuple                                                                                                                                    | None\`       |
| `timeout`      | `Optional[float]`             | Seconds each step of a request to the registry (connecting, sending, reading) may take. The default is 10.0. None waits without a limit. | `UNSET`      |
| `headers`      | `Optional[Mapping[str, str]]` | Headers sent with every request, for example {"Authorization": "Bearer <token>"}. The default is None.                                   | `UNSET`      |
| `proxy`        | `Optional[str]`               | The URL of a proxy. The default is None.                                                                                                 | `UNSET`      |
| `max_retries`  | `int`                         | How many times a request is repeated after a transport error or a status of 408, 429, 500, 502, 503 or 504. The default is 3.            | `UNSET`      |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'protobuf' or 'httpx' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(
    self,
    registry_url: str,
    message_type: Any,
    *,
    auth: Optional[Tuple[str, str]] = UNSET,
    verify: Union[bool, str, ssl.SSLContext] = UNSET,
    cert: Optional[
        Union[
            str,
            Tuple[str, Optional[str]],
            Tuple[str, Optional[str], Optional[str]],
        ]
    ] = UNSET,
    timeout: Optional[float] = UNSET,
    headers: Optional[Mapping[str, str]] = UNSET,
    proxy: Optional[str] = UNSET,
    max_retries: int = UNSET,
):
    """
    Initializes the Confluent Protobuf deserializer. It makes no request to the
    registry.

    `UNSET` as a default, in the signature or the Default column of the API page,
    means the argument was not given; each argument's description says its real
    default.

    Args:
        registry_url (str): The base URL of the Confluent Schema Registry.
            Several URLs separated by commas are tried in order.
        message_type (type[Message]): The generated Protobuf message class that
            every message is read as.
        auth (Optional[Tuple[str, str]]): A username and password for basic
            authentication, for example `("user", "pass")`. The default is None.
        verify (bool | str | ssl.SSLContext): How to check the registry's
            certificate: True (the default), False, the path of a CA file or
            directory, or an SSL context.
        cert (str | tuple | None): A client certificate file, or a tuple of the
            certificate file, the key file and the key password. The default is None.
        timeout (Optional[float]): Seconds each step of a request to the registry
            (connecting, sending, reading) may take. The default is 10.0. None
            waits without a limit.
        headers (Optional[Mapping[str, str]]): Headers sent with every request,
            for example `{"Authorization": "Bearer <token>"}`. The default is None.
        proxy (Optional[str]): The URL of a proxy. The default is None.
        max_retries (int): How many times a request is repeated after a
            transport error or a status of 408, 429, 500, 502, 503 or 504. The
            default is 3.

    Raises:
        ImportError: If the 'protobuf' or 'httpx' package is not installed.
    """
    try:
        import google.protobuf  # noqa: F401
        import httpx  # noqa: F401

        from desflow.connectors._schema_registry import protobuf
        from desflow.connectors._schema_registry.confluent_client import (
            ConfluentRegistryClient,
            given_arguments,
        )
        from desflow.connectors._schema_registry.rules import refuse_rules
        from desflow.connectors._schema_registry.wire import unframe_confluent
    except ImportError:
        raise ImportError(
            "The 'protobuf' and 'httpx' packages are required to use "
            "ConfluentProtobufDeserializer. "
            "Install them using: pip install desflow[confluent]"
        )

    options = given_arguments(
        auth=auth,
        verify=verify,
        cert=cert,
        timeout=timeout,
        headers=headers,
        proxy=proxy,
        max_retries=max_retries,
    )
    self._client = ConfluentRegistryClient(registry_url, **options)
    self._protobuf = protobuf
    self._refuse_rules = refuse_rules
    self._unframe = unframe_confluent
    self._message_type = message_type
    # The schema ids and GUIDs whose type and rules were checked.
    self._checked: set = set()
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a Protobuf byte string with the Confluent prefix.

The first message with a schema id makes a request to the registry for the writer schema.

Parameters:

| Name      | Type    | Description                                                           | Default    |
| --------- | ------- | --------------------------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed.                  | *required* |
| `payload` | `bytes` | The Protobuf payload with the Confluent prefix and the message index. | *required* |

Returns:

| Name  | Type  | Description                                                                                   |
| ----- | ----- | --------------------------------------------------------------------------------------------- |
| `Any` | `Any` | The record as a dict, with the field names of the schema. A 64 bit integer field is a string. |

Raises:

| Type                  | Description                                                                                                                                                |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SerializationError`  | If the payload has no valid prefix or index, the writer schema is not Protobuf or has Data Contract read rules, or the data is not a message of the class. |
| `SchemaRegistryError` | If the registry has no schema for the id.                                                                                                                  |
| `TransportError`      | If no registry URL could be reached.                                                                                                                       |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a Protobuf byte string with the Confluent prefix.

    The first message with a schema id makes a request to the registry for the
    writer schema.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The Protobuf payload with the Confluent prefix and the
            message index.

    Returns:
        Any: The record as a dict, with the field names of the schema. A 64 bit
            integer field is a string.

    Raises:
        SerializationError: If the payload has no valid prefix or index, the
            writer schema is not Protobuf or has Data Contract read rules, or the
            data is not a message of the class.
        SchemaRegistryError: If the registry has no schema for the id.
        httpx.TransportError: If no registry URL could be reached.
    """
    schema_id, data = self._unframe(payload)
    self._check(schema_id)
    _, message = self._protobuf.read_confluent_indexes(data)
    return self._protobuf.decode(self._message_type, message)
```

### desflow.connectors.ingress.kafka.GlueJsonSchemaDeserializer

```python
GlueJsonSchemaDeserializer(registry_name, **boto3_kwargs)
```

Lazy-loaded deserializer for AWS Glue Schema Registry using boto3 and fastjsonschema.

This class converts JSON with the AWS Glue prefix back into Python dictionaries. It fetches the schema version named in the prefix, once for each id, and checks each record against it as aws-glue-schema-registry 1.1.3 did, which fills in a missing property that has a `default`.

Initializes the AWS Glue JSON Schema deserializer.

The constructor makes no call to Glue. The first message with a schema version id fetches that version.

Parameters:

| Name             | Type  | Description                                                                                                     | Default    |
| ---------------- | ----- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str` | The name of the AWS Glue Schema Registry.                                                                       | *required* |
| `**boto3_kwargs` | `Any` | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id). | `{}`       |

Raises:

| Type          | Description                                                  |
| ------------- | ------------------------------------------------------------ |
| `ImportError` | If the 'boto3' or 'fastjsonschema' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(self, registry_name: str, **boto3_kwargs: Any):
    """
    Initializes the AWS Glue JSON Schema deserializer.

    The constructor makes no call to Glue. The first message with a schema version
    id fetches that version.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3' or 'fastjsonschema' package is not installed.
    """
    try:
        import boto3  # noqa: F401
        import fastjsonschema  # noqa: F401

        from desflow.connectors._schema_registry import glue_json
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
        )
        from desflow.connectors._schema_registry.wire import unframe_glue
    except ImportError:
        raise ImportError(
            "The 'boto3' and 'fastjsonschema' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._glue_json = glue_json
    self._unframe = unframe_glue
    # A compiled schema for each schema version id, built from the version once.
    self._validators: Dict[Any, Any] = {}
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a JSON byte string using AWS Glue.

Parameters:

| Name      | Type    | Description                                          | Default    |
| --------- | ------- | ---------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed. | *required* |
| `payload` | `bytes` | The JSON payload with the Glue prefix.               | *required* |

Returns:

| Name  | Type  | Description                              |
| ----- | ----- | ---------------------------------------- |
| `Any` | `Any` | The record, a dict for an object schema. |

Raises:

| Type                  | Description                                                                                                                                                                                                              |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `SerializationError`  | If the payload has no valid Glue prefix, the schema version is of a data format other than JSON, the JSON Schema cannot be compiled, or the data is not JSON, does not match the schema or cannot be checked against it. |
| `SchemaRegistryError` | If Glue has no available schema version for the id.                                                                                                                                                                      |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a JSON byte string using AWS Glue.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The JSON payload with the Glue prefix.

    Returns:
        Any: The record, a dict for an object schema.

    Raises:
        SerializationError: If the payload has no valid Glue prefix, the schema
            version is of a data format other than JSON, the JSON Schema cannot
            be compiled, or the data is not JSON, does not match the schema or
            cannot be checked against it.
        SchemaRegistryError: If Glue has no available schema version for the id.
    """
    version_id, data = self._unframe(payload)
    return self._glue_json.decode(self._validator(version_id), data)
```

### desflow.connectors.ingress.kafka.GlueProtobufDeserializer

```python
GlueProtobufDeserializer(
    registry_name, message_type, **boto3_kwargs
)
```

Lazy-loaded deserializer for AWS Glue Schema Registry using boto3 and protobuf.

This class converts Protobuf messages with the AWS Glue prefix back into Python dictionaries. It reads each message as the class it is given, and skips the message index. It fetches the schema version only to check its data format, once for each id.

Initializes the AWS Glue Protobuf deserializer.

The constructor makes no call to Glue. The first message with a schema version id fetches that version.

Parameters:

| Name             | Type            | Description                                                                                                     | Default    |
| ---------------- | --------------- | --------------------------------------------------------------------------------------------------------------- | ---------- |
| `registry_name`  | `str`           | The name of the AWS Glue Schema Registry.                                                                       | *required* |
| `message_type`   | `type[Message]` | The generated Protobuf message class that every message is read as.                                             | *required* |
| `**boto3_kwargs` | `Any`           | Additional arguments passed directly to the boto3.client initialization (e.g., region_name, aws_access_key_id). | `{}`       |

Raises:

| Type          | Description                                            |
| ------------- | ------------------------------------------------------ |
| `ImportError` | If the 'boto3' or 'protobuf' package is not installed. |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def __init__(self, registry_name: str, message_type: Any, **boto3_kwargs: Any):
    """
    Initializes the AWS Glue Protobuf deserializer.

    The constructor makes no call to Glue. The first message with a schema version
    id fetches that version.

    Args:
        registry_name (str): The name of the AWS Glue Schema Registry.
        message_type (type[Message]): The generated Protobuf message class that
            every message is read as.
        **boto3_kwargs: Additional arguments passed directly to the `boto3.client`
            initialization (e.g., `region_name`, `aws_access_key_id`).

    Raises:
        ImportError: If the 'boto3' or 'protobuf' package is not installed.
    """
    try:
        import boto3  # noqa: F401
        import google.protobuf  # noqa: F401

        from desflow.connectors._schema_registry import protobuf
        from desflow.connectors._schema_registry.glue_client import (
            GlueRegistryClient,
        )
        from desflow.connectors._schema_registry.wire import unframe_glue
    except ImportError:
        raise ImportError(
            "The 'boto3' and 'protobuf' packages are required. "
            "Install them using: pip install desflow[glue]"
        )

    self._client = GlueRegistryClient(registry_name, boto3_kwargs)
    self._protobuf = protobuf
    self._unframe = unframe_glue
    self._message_type = message_type
    # The schema version ids whose data format was checked.
    self._checked: set = set()
    self._lock = threading.Lock()
```

#### Methods:

##### deserialize

```python
deserialize(topic, payload)
```

Deserializes a Protobuf byte string using AWS Glue.

Parameters:

| Name      | Type    | Description                                                      | Default    |
| --------- | ------- | ---------------------------------------------------------------- | ---------- |
| `topic`   | `str`   | The Kafka topic from which the message was consumed.             | *required* |
| `payload` | `bytes` | The Protobuf payload with the Glue prefix and the message index. | *required* |

Returns:

| Name  | Type  | Description                                                                                   |
| ----- | ----- | --------------------------------------------------------------------------------------------- |
| `Any` | `Any` | The record as a dict, with the field names of the schema. A 64 bit integer field is a string. |

Raises:

| Type                  | Description                                                                                                                                              |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SerializationError`  | If the payload has no valid Glue prefix or index, the schema version is of a data format other than PROTOBUF, or the data is not a message of the class. |
| `SchemaRegistryError` | If Glue has no available schema version for the id.                                                                                                      |

Source code in `src/desflow/connectors/ingress/kafka.py`

```python
def deserialize(self, topic: str, payload: bytes) -> Any:
    """
    Deserializes a Protobuf byte string using AWS Glue.

    Args:
        topic (str): The Kafka topic from which the message was consumed.
        payload (bytes): The Protobuf payload with the Glue prefix and the message
            index.

    Returns:
        Any: The record as a dict, with the field names of the schema. A 64 bit
            integer field is a string.

    Raises:
        SerializationError: If the payload has no valid Glue prefix or index, the
            schema version is of a data format other than PROTOBUF, or the data
            is not a message of the class.
        SchemaRegistryError: If Glue has no available schema version for the id.
    """
    version_id, data = self._unframe(payload)
    self._check(version_id)
    _, message = self._protobuf.read_glue_index(data)
    return self._protobuf.decode(self._message_type, message)
```

## Connectors (Decisions)

A source of the `decisions` of a model. `DecisionLog` gives the decisions of an earlier run again.

### desflow.connectors.decisions.base.BaseDecisions

The base class of what answers a run's decisions, such as a Kafka topic pair or a Python function.

A subclass writes `run`. One object can serve several runs, one after another, so it keeps its settings only, and no state of a run.

Attributes:

| Name            | Type    | Description                                                                                                                      |
| --------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `wait_limit`    | `float` | How many real seconds a run at factor 0 waits for an answer before it uses the default.                                          |
| `needs_ingress` | `bool`  | True for a source outside the process. A run without its ingress, such as a replication, then uses the default of each decision. |

#### Methods:

##### run

```python
run(requests, answer)
```

Answers requests until it is cancelled, which the end of the run does.

Parameters:

| Name       | Type                    | Description                                     | Default    |
| ---------- | ----------------------- | ----------------------------------------------- | ---------- |
| `requests` | `Queue[Dict[str, Any]]` | The requests, in the order the model made them. | *required* |
| `answer`   | `Answer`                | The function that takes each answer.            | *required* |

Raises:

| Type                  | Description                 |
| --------------------- | --------------------------- |
| `NotImplementedError` | Always, in this base class. |

Source code in `src/desflow/connectors/decisions/base.py`

```python
async def run(
    self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
) -> None:
    """Answers requests until it is cancelled, which the end of the run does.

    Args:
        requests: The requests, in the order the model made them.
        answer: The function that takes each answer.

    Raises:
        NotImplementedError: Always, in this base class.
    """
    raise NotImplementedError
```

### desflow.connectors.decisions.python.PythonDecisions

```python
PythonDecisions(function, max_in_flight=1, wait_limit=60.0)
```

Bases: `BaseDecisions`

Answers each decision with a function that takes the request and returns the answer.

An async function runs on the event loop of the decisions. A plain one runs in a worker thread, never in the simulation's. An error the function raises is logged, and the task's `default` is the answer.

Keeps the function and its limits.

Parameters:

| Name            | Type                              | Description                                                                                                                        | Default    |
| --------------- | --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `function`      | `Callable[[Dict[str, Any]], Any]` | A plain or an async function. It takes the request, a mapping with id, key, visit, task, sim_ts and send.                          | *required* |
| `max_in_flight` | `int`                             | How many calls may run at once. The default, 1, calls the function for one request after another, so one that keeps state is safe. | `1`        |
| `wait_limit`    | `float`                           | How many real seconds a run at factor 0 waits for an answer before it uses the default.                                            | `60.0`     |

Raises:

| Type         | Description                                                          |
| ------------ | -------------------------------------------------------------------- |
| `ValueError` | If function cannot be called, or a limit has a value it cannot take. |

Source code in `src/desflow/connectors/decisions/python.py`

```python
def __init__(
    self,
    function: Callable[[Dict[str, Any]], Any],
    max_in_flight: int = 1,
    wait_limit: float = 60.0,
):
    """
    Keeps the function and its limits.

    Args:
        function: A plain or an async function. It takes the request, a mapping
            with `id`, `key`, `visit`, `task`, `sim_ts` and `send`.
        max_in_flight: How many calls may run at once. The default, 1, calls the
            function for one request after another, so one that keeps state is safe.
        wait_limit: How many real seconds a run at factor 0 waits for an answer
            before it uses the default.

    Raises:
        ValueError: If `function` cannot be called, or a limit has a value it
            cannot take.
    """
    if not callable(function):
        raise ValueError(f"function must be callable, got {function!r}")
    if isinstance(max_in_flight, bool) or not isinstance(max_in_flight, int):
        raise ValueError(f"max_in_flight is a whole number, got {max_in_flight!r}")
    if max_in_flight < 1:
        raise ValueError(f"max_in_flight must be 1 or more, got {max_in_flight}")
    self.function = function
    self.max_in_flight = max_in_flight
    self.wait_limit = checked_poll(wait_limit, "wait_limit")
```

#### Methods:

##### run

```python
run(requests, answer)
```

Calls the function for each request.

Parameters:

| Name       | Type                    | Description                                     | Default    |
| ---------- | ----------------------- | ----------------------------------------------- | ---------- |
| `requests` | `Queue[Dict[str, Any]]` | The requests, in the order the model made them. | *required* |
| `answer`   | `Answer`                | The function that takes each answer.            | *required* |

Source code in `src/desflow/connectors/decisions/python.py`

```python
async def run(
    self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
) -> None:
    """Calls the function for each request.

    Args:
        requests: The requests, in the order the model made them.
        answer: The function that takes each answer.
    """
    free = asyncio.Semaphore(self.max_in_flight)
    calls: Set[asyncio.Task] = set()
    try:
        while True:
            await free.acquire()
            request = await requests.get()
            call = asyncio.create_task(self._call(request, answer))
            calls.add(call)
            call.add_done_callback(calls.discard)
            call.add_done_callback(lambda _: free.release())
    finally:
        for call in calls:
            call.cancel()
```

### desflow.connectors.decisions.kafka.KafkaDecisions

```python
KafkaDecisions(
    bootstrap_servers,
    request_topic,
    answer_topic,
    topic_policy=None,
    wait_limit=60.0,
    ssl=None,
    sasl_oauth_token_provider=None,
    **kwargs,
)
```

Bases: `BaseDecisions`

Sends each request to one topic and reads the answers from another, both as JSON.

A request holds `id`, `key`, `visit`, `task`, `sim_ts` and `send`, and its message key is the entity's key. An answer holds the `id` of its request and `value`. The first request is sent after the consumer of the answers has its partitions, so no answer is missed. A lost connection is made again, and the requests that were not sent then follow.

Keeps the topics and the connection's settings.

Parameters:

| Name                        | Type                       | Description                                                                                                       | Default    |
| --------------------------- | -------------------------- | ----------------------------------------------------------------------------------------------------------------- | ---------- |
| `bootstrap_servers`         | `str`                      | The Kafka broker address or list of addresses.                                                                    | *required* |
| `request_topic`             | `str`                      | The topic each request is written to.                                                                             | *required* |
| `answer_topic`              | `str`                      | The topic the answers are read from.                                                                              | *required* |
| `topic_policy`              | `Any`                      | How both topics are treated before the run, as KafkaIngress takes it. create, the default, creates a missing one. | `None`     |
| `wait_limit`                | `float`                    | How many real seconds a run at factor 0 waits for an answer before it uses the default.                           | `60.0`     |
| `ssl`                       | `Optional[Dict[str, Any]]` | The keys cafile, certfile, keyfile and password, as KafkaIngress takes them.                                      | `None`     |
| `sasl_oauth_token_provider` | `Any`                      | The token provider, as KafkaIngress takes it.                                                                     | `None`     |
| `**kwargs`                  | `Any`                      | Settings of both the consumer and the producer of aiokafka, such as security_protocol.                            | `{}`       |

Raises:

| Type         | Description                                                                                  |
| ------------ | -------------------------------------------------------------------------------------------- |
| `ValueError` | If the two topics are the same, or a setting is malformed or not one that both clients take. |

Source code in `src/desflow/connectors/decisions/kafka.py`

```python
def __init__(
    self,
    bootstrap_servers: str,
    request_topic: str,
    answer_topic: str,
    topic_policy: Any = None,
    wait_limit: float = 60.0,
    ssl: Optional[Dict[str, Any]] = None,
    sasl_oauth_token_provider: Any = None,
    **kwargs: Any,
):
    """
    Keeps the topics and the connection's settings.

    Args:
        bootstrap_servers: The Kafka broker address or list of addresses.
        request_topic: The topic each request is written to.
        answer_topic: The topic the answers are read from.
        topic_policy: How both topics are treated before the run, as
            `KafkaIngress` takes it. `create`, the default, creates a missing one.
        wait_limit: How many real seconds a run at factor 0 waits for an answer
            before it uses the default.
        ssl: The keys `cafile`, `certfile`, `keyfile` and `password`, as
            `KafkaIngress` takes them.
        sasl_oauth_token_provider: The token provider, as `KafkaIngress` takes it.
        **kwargs: Settings of both the consumer and the producer of aiokafka, such
            as `security_protocol`.

    Raises:
        ValueError: If the two topics are the same, or a setting is malformed
            or not one that both clients take.
    """
    if request_topic == answer_topic:
        raise ValueError(
            f"request_topic and answer_topic are both {request_topic!r}; the "
            "requests and the answers need a topic each"
        )
    self.bootstrap_servers = bootstrap_servers
    self.request_topic = request_topic
    self.answer_topic = answer_topic
    self.topic_policy = read_topic_policy(topic_policy)
    self.wait_limit = checked_poll(wait_limit, "wait_limit")
    for client in (AIOKafkaConsumer, AIOKafkaProducer):
        taken = inspect.signature(client).parameters
        for name in kwargs:
            if name not in taken:
                raise ValueError(
                    f"{name} is not a setting of {client.__name__}; the settings "
                    "go to the consumer of the answers and the producer of the "
                    "requests, so both must take them"
                )
    self.kwargs = with_security(kwargs, ssl, sasl_oauth_token_provider)
```

#### Methods:

##### run

```python
run(requests, answer)
```

Sends the requests and passes on the answers.

Parameters:

| Name       | Type                    | Description                                     | Default    |
| ---------- | ----------------------- | ----------------------------------------------- | ---------- |
| `requests` | `Queue[Dict[str, Any]]` | The requests, in the order the model made them. | *required* |
| `answer`   | `Answer`                | The function that takes each answer.            | *required* |

Source code in `src/desflow/connectors/decisions/kafka.py`

```python
async def run(
    self, requests: "asyncio.Queue[Dict[str, Any]]", answer: Answer
) -> None:
    """Sends the requests and passes on the answers.

    Args:
        requests: The requests, in the order the model made them.
        answer: The function that takes each answer.
    """
    ready = False
    unsent: List[Dict[str, Any]] = []
    # Where the answers were read to, so a new connection goes on from there
    read_to: Dict[Any, int] = {}
    delay = 1.0
    while True:
        consumer = producer = reading = None
        try:
            ready = ready or await asyncio.to_thread(self._create_topics)
            consumer = AIOKafkaConsumer(
                self.answer_topic,
                bootstrap_servers=self.bootstrap_servers,
                **self.kwargs,
            )
            await consumer.start()
            for partition in consumer.assignment():
                if partition in read_to:
                    consumer.seek(partition, read_to[partition])
                else:
                    await consumer.seek_to_end(partition)
                    read_to[partition] = await consumer.position(partition)
            producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers, **self.kwargs
            )
            await producer.start()
            ready, delay = True, 1.0
            logger.info(f"Connected to the decisions topic {self.answer_topic}")
            reading = asyncio.create_task(self._read(consumer, read_to, answer))
            while True:
                if not unsent:
                    unsent.append(await self._next(requests, reading))
                while len(unsent) < _MOST_AT_ONCE and not requests.empty():
                    unsent.append(requests.get_nowait())
                await self._send(producer, unsent, answer)
        except Exception as error:
            logger.error(f"Kafka decisions error: {error}. Retrying in {delay}s")
            await asyncio.sleep(delay)
            delay = next_delay(delay)
        finally:
            if reading is not None:
                reading.cancel()
            for client in (producer, consumer):
                if client is not None:
                    try:
                        await client.stop()
                    except Exception as error:
                        logger.warning(f"Kafka decisions: closing failed: {error}")
```

### desflow.DecisionLog

```python
DecisionLog(source)
```

The decisions of an earlier run, which give each one again after the same delay.

A decision is found by the entity's key, the task and the number of the entity's visit to that task. The records are the events with the status `decided`, and those with the status `undecided` for a request that an interrupt or the end of the run ended first. Every sink that takes events receives both.

Reads the decisions.

Parameters:

| Name     | Type                                            | Description                                                                            | Default    |
| -------- | ----------------------------------------------- | -------------------------------------------------------------------------------------- | ---------- |
| `source` | `Union[str, Path, Iterable[Mapping[str, Any]]]` | A JSONL or Parquet file of records, a folder of such files, or the records themselves. | *required* |

Raises:

| Type         | Description                                                                                          |
| ------------ | ---------------------------------------------------------------------------------------------------- |
| `ValueError` | If the file does not exist or cannot be read, or it holds no decision or those of more than one run. |

Source code in `src/desflow/core/decisions.py`

```python
def __init__(self, source: Union[str, Path, Iterable[Mapping[str, Any]]]):
    """
    Reads the decisions.

    Args:
        source: A JSONL or Parquet file of records, a folder of such files, or the
            records themselves.

    Raises:
        ValueError: If the file does not exist or cannot be read, or it holds no
            decision or those of more than one run.
    """
    self._requests: Dict[Tuple[str, str, int, int], _Logged] = {}
    for record in _log_records(source):
        found = _logged(record)
        if found is None:
            continue
        place, request = found
        # A folder can hold the same records twice, as JSONL and as Parquet
        if not self._requests.setdefault(place, request).same_as(request):
            key, task, visit, _ = place
            raise ValueError(
                f"the log holds the decisions of more than one run: '{key}' at "
                f"task '{task}', visit {visit}, has two; give the records of one run"
            )
    if not self._requests:
        shown = source if isinstance(source, (str, Path)) else "the records given"
        raise ValueError(
            f"{shown} holds no decision; a log is the events of an earlier run, "
            f"with the status '{DECIDED}'"
        )
```

## Admin and Infrastructure

### desflow.connectors.admin.kafka.KafkaAdminConnector

```python
KafkaAdminConnector(
    bootstrap_servers, max_tasks=100, **kwargs
)
```

Unified Kafka Admin and Monitoring Connector.

This connector acts as a management layer for the simulation's Kafka infrastructure. It creates topics, sends config and collects telemetry and events, all with `aiokafka`; `create_topics` is a synchronous method.

It maintains an internal state of simulation vitals and task lifecycles by consuming from the simulation's egress topics.

Attributes:

| Name                | Type   | Description                                                                                   |
| ------------------- | ------ | --------------------------------------------------------------------------------------------- |
| `bootstrap_servers` | `str`  | Kafka broker addresses.                                                                       |
| `max_tasks`         | `int`  | The maximum number of task records to keep per service in memory to prevent unbounded growth. |
| `kwargs`            | `dict` | Additional arguments passed to Kafka clients.                                                 |

Initialize the connector with broker settings and state limits.

Parameters:

| Name                | Type  | Description                                                                        | Default    |
| ------------------- | ----- | ---------------------------------------------------------------------------------- | ---------- |
| `bootstrap_servers` | `str` | Kafka broker addresses.                                                            | *required* |
| `max_tasks`         | `int` | The maximum number of task records to keep per service in memory (rolling window). | `100`      |
| `**kwargs`          | `Any` | Additional arguments passed to Kafka clients (e.g., security settings).            | `{}`       |

Raises:

| Type         | Description                                      |
| ------------ | ------------------------------------------------ |
| `ValueError` | If max_tasks is not a whole number of 1 or more. |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
def __init__(self, bootstrap_servers: str, max_tasks: int = 100, **kwargs: Any):
    """
    Initialize the connector with broker settings and state limits.

    Args:
        bootstrap_servers: Kafka broker addresses.
        max_tasks: The maximum number of task records to keep per service
            in memory (rolling window).
        **kwargs: Additional arguments passed to Kafka clients (e.g., security settings).

    Raises:
        ValueError: If `max_tasks` is not a whole number of 1 or more.
    """
    self.bootstrap_servers = bootstrap_servers
    self.max_tasks = checked_whole(max_tasks, "max_tasks", 1)
    self.kwargs = kwargs

    # Event State: sim_id -> service -> task_id -> {status: timestamp}
    self._state: DefaultDict[str, DefaultDict[str, Dict[str, Any]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    # Where each task key was last seen: key -> (sim_id, service), the oldest
    # forgotten first, so a finish record can be filed with its task's records
    self._homes: Dict[str, Any] = {}
    # Telemetry State: path_id -> latest_value
    self._vitals: Dict[str, Any] = {}
```

#### Methods:

##### create_topics

```python
create_topics(topics_config)
```

Creates Kafka topics required for the simulation.

This is a synchronous call to ensure that all necessary infrastructure (config, telemetry, and event topics) is ready before the simulation environment starts. It runs the asynchronous admin client to completion. When the calling thread already runs an event loop, it does so in a worker thread. A topic that already exists is ignored. A topic error that says the broker is not the controller is retried once with a new client. Any other error that the broker reports for a topic is raised.

Parameters:

| Name            | Type                   | Description                                                                                                                                                                                             | Default    |
| --------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `topics_config` | `List[Dict[str, Any]]` | A list of topic configurations. Each dict should contain 'name', and optionally 'partitions', 'replication' and 'topic_configs', a mapping of topic setting to value such as {"retention.ms": "60000"}. | *required* |

Raises:

| Type         | Description                                                                                                                                                                        |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeError`  | If a setting passed to the connector is not one of AIOKafkaAdminClient's, such as the kafka-python setting ssl_cafile. Pass ssl_context instead.                                   |
| `KafkaError` | If the broker reports an error for a topic, such as an invalid replication factor. The error is the aiokafka.errors class for the error code. A topic that exists is not an error. |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
def create_topics(self, topics_config: List[Dict[str, Any]]):
    """
    Creates Kafka topics required for the simulation.

    This is a synchronous call to ensure that all necessary infrastructure
    (config, telemetry, and event topics) is ready before the simulation
    environment starts. It runs the asynchronous admin client to completion. When
    the calling thread already runs an event loop, it does so in a worker
    thread. A topic that already exists is ignored. A topic error that says the
    broker is not the controller is retried once with a new client. Any other
    error that the broker reports for a topic is raised.

    Args:
        topics_config: A list of topic configurations.
            Each dict should contain 'name', and optionally 'partitions',
            'replication' and 'topic_configs', a mapping of topic setting to
            value such as `{"retention.ms": "60000"}`.

    Raises:
        TypeError: If a setting passed to the connector is not one of
            `AIOKafkaAdminClient`'s, such as the kafka-python setting
            `ssl_cafile`. Pass `ssl_context` instead.
        KafkaError: If the broker reports an error for a topic, such as an
            invalid replication factor. The error is the `aiokafka.errors`
            class for the error code. A topic that exists is not an error.
    """
    new_topics = [
        NewTopic(
            name=cfg["name"],
            num_partitions=cfg.get("partitions", 1),
            replication_factor=cfg.get("replication", 1),
            topic_configs=cfg.get("topic_configs") or None,
        )
        for cfg in topics_config
    ]
    self._run_to_completion(self._create_topics(new_topics))
```

##### send_config

```python
send_config(topic, path, value)
```

Sends one parameter change to the topic that a running simulation reads.

The message is the JSON object `{"path": path, "value": value}`, the format `KafkaIngress` reads.

Parameters:

| Name    | Type  | Description                                                              | Default    |
| ------- | ----- | ------------------------------------------------------------------------ | ---------- |
| `topic` | `str` | The Kafka topic the simulation is listening to for config.               | *required* |
| `path`  | `str` | The registry dot-notation path (e.g., 'Shop.resources.packers.max_cap'). | *required* |
| `value` | `Any` | The new value to be applied to the path.                                 | *required* |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
async def send_config(self, topic: str, path: str, value: Any):
    """
    Sends one parameter change to the topic that a running simulation reads.

    The message is the JSON object `{"path": path, "value": value}`, the format
    `KafkaIngress` reads.

    Args:
        topic: The Kafka topic the simulation is listening to for config.
        path: The registry dot-notation path (e.g., 'Shop.resources.packers.max_cap').
        value: The new value to be applied to the path.
    """
    producer = AIOKafkaProducer(
        bootstrap_servers=self.bootstrap_servers, **self.kwargs
    )
    try:
        await producer.start()  # inside the try, so a failed start closes it
        payload = json.dumps({"path": path, "value": value}).encode("utf-8")
        await producer.send_and_wait(topic, payload)
    finally:
        await producer.stop()
```

##### collect_data

```python
collect_data(topics, auto_offset_reset='latest')
```

Async loop to consume from telemetry and event topics.

This loop continuously listens to the simulation's egress and updates the connector's internal `_vitals` and `_state` attributes. A message whose value is null, JSON `null` or not JSON changes neither and is passed over, because `KafkaEgress` writes a null value for compacted topics.

Parameters:

| Name                | Type        | Description                                            | Default    |
| ------------------- | ----------- | ------------------------------------------------------ | ---------- |
| `topics`            | `List[str]` | List of topics to consume from (telemetry and events). | *required* |
| `auto_offset_reset` | `str`       | Where to start consuming if no offset is committed.    | `'latest'` |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
async def collect_data(self, topics: List[str], auto_offset_reset: str = "latest"):
    """
    Async loop to consume from telemetry and event topics.

    This loop continuously listens to the simulation's egress and updates
    the connector's internal `_vitals` and `_state` attributes. A message whose
    value is null, JSON `null` or not JSON changes neither and is passed over,
    because `KafkaEgress` writes a null value for compacted topics.

    Args:
        topics: List of topics to consume from (telemetry and events).
        auto_offset_reset: Where to start consuming if no offset is committed.
    """
    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=self.bootstrap_servers,
        auto_offset_reset=auto_offset_reset,
        **self.kwargs,
    )
    try:
        await consumer.start()  # inside the try, so a failed start closes it
        async for msg in consumer:
            self._process_message(_body(msg.value))
    finally:
        await consumer.stop()
```

##### get_state

```python
get_state()
```

Returns the aggregated event state for task lifecycles.

Returns:

| Type             | Description                                                               |
| ---------------- | ------------------------------------------------------------------------- |
| `Dict[str, Any]` | A nested dictionary: sim_id -> service -> task_id -> {status: timestamp}. |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
def get_state(self) -> Dict[str, Any]:
    """
    Returns the aggregated event state for task lifecycles.

    Returns:
        A nested dictionary: sim_id -> service -> task_id -> {status: timestamp}.
    """
    return self._state
```

##### get_vitals

```python
get_vitals()
```

Returns the latest system telemetry metrics.

Returns:

| Type             | Description                                                                |
| ---------------- | -------------------------------------------------------------------------- |
| `Dict[str, Any]` | A dictionary of path_id to latest value (e.g., utilization, queue length). |

Source code in `src/desflow/connectors/admin/kafka.py`

```python
def get_vitals(self) -> Dict[str, Any]:
    """
    Returns the latest system telemetry metrics.

    Returns:
        A dictionary of path_id to latest value (e.g., utilization, queue length).
    """
    return self._vitals
```
