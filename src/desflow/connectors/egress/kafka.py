import asyncio
import functools
import json
import logging
import queue
import ssl
import sys
import threading
import time
from collections import Counter, deque
from collections.abc import Mapping
from typing import (
    Any,
    Callable,
    Deque,
    Dict,
    List,
    Optional,
    Protocol,
    Tuple,
    Union,
)

import numpy as np
import orjson
from aiokafka import AIOKafkaProducer
from aiokafka.codec import lz4_decode
from aiokafka.errors import (
    InvalidTopicError,
    MessageSizeTooLargeError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)
from aiokafka.partitioner import murmur2
from aiokafka.record.default_records import DefaultRecordBatchBuilder

from desflow.connectors.admin.kafka import (
    KafkaAdminConnector,
    admin_settings,
    apply_topic_policies,
    with_security,
)
from desflow.connectors.admin.kafka import topic_policy as read_topic_policy
from desflow.connectors._schema_registry.unset import UNSET
from desflow.connectors._retry import FIRST_DELAY, next_delay
from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors._schema_registry.errors import (  # noqa: F401
    SchemaRegistryError,
    SerializationError,
    is_temporary,
    refuses_access,
)
from desflow.connectors.egress._worker import (
    LONG_NAP,
    SHORT_NAP,
    Worker,
    can_work_apart,
    is_plain,
)
from desflow.connectors.egress.base import (
    BaseEgress,
    drop_reserved_keys,
    extract_dict,
    take_route,
)

logger = logging.getLogger(__name__)

# aiokafka compresses at level 9, which takes most of the time of sending a record. Level
# 3 takes a quarter of that for JSON, and the records become 3 to 4 percent larger. This can
# go when aiokafka has a lower level or a setting for it:
# https://github.com/aio-libs/aiokafka/issues/1028
# https://github.com/aio-libs/aiokafka/pull/1121
_LZ4_LEVEL = 3
_LZ4_SAMPLE = b'{"key": "orders-1", "value": 12.5}' * 300

# What `AIOKafkaProducer.send` raises for one record, not for the connection: a
# record larger than `max_request_size`, and a topic the broker does not have,
# refuses or does not accept as a name.
RECORD_ERRORS = (
    MessageSizeTooLargeError,
    UnknownTopicOrPartitionError,
    TopicAuthorizationFailedError,
    InvalidTopicError,
)

# How many times the sink applies its topic policy again, once the producer has
# connected, when the first try failed. No record is sent until the tries end.
TOPIC_POLICY_RETRIES = 3


# ==========================================
# Pluggable Serializer Interfaces
# ==========================================


class MessageSerializer(Protocol):
    """
    Protocol defining the interface for all Kafka egress serializers.

    Any custom serializer passed to `KafkaEgress` must implement the
    `serialize` method according to this signature.
    """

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


class JsonSerializer:
    """
    Default fallback serializer providing backward compatibility via orjson.

    This serializer converts dictionaries or Pydantic models into standard
    JSON byte strings.
    """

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


class ConfluentAvroSerializer:
    """
    Lazy-loaded serializer for Confluent Schema Registry using fastavro and httpx.

    This class converts simulation data into Avro-encoded byte strings in the
    Confluent wire format. It registers the schema under the subject
    `<topic>-value` on the first record of each topic, and reuses the schema id
    after that.
    """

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


class GlueAvroSerializer:
    """
    Lazy-loaded serializer for AWS Glue Schema Registry using boto3.

    This class converts simulation data into Avro-encoded byte strings,
    integrating directly with AWS Glue Schema Registry for schema validation.
    """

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


class ConfluentJsonSchemaSerializer:
    """
    Lazy-loaded serializer for Confluent Schema Registry using jsonschema and httpx.

    This class converts simulation data into JSON in the Confluent wire format. It
    checks each record against the schema, registers the schema under the subject
    `<topic>-value` on the first record of each topic, and reuses the schema id after
    that.
    """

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


class ConfluentProtobufSerializer:
    """
    Lazy-loaded serializer for Confluent Schema Registry using protobuf and httpx.

    This class converts simulation data into Protobuf messages in the Confluent wire
    format. The schema is the file of the message class. On the first record of each
    topic it registers the files that the schema imports, then the schema under the
    subject `<topic>-value`, and it reuses the schema id after that.
    """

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

    def _imports(self) -> list:
        """Registers the imported files once and returns them as references."""
        with self._lock:
            if self._references is None:
                self._references = self._protobuf.register_dependencies(
                    self._message_type.DESCRIPTOR.file, self._client
                )
            return self._references


class GlueJsonSchemaSerializer:
    """
    Lazy-loaded serializer for AWS Glue Schema Registry using boto3 and fastjsonschema.

    This class converts simulation data into JSON with the AWS Glue prefix. It checks
    each record against the schema as aws-glue-schema-registry 1.1.3 did, so a
    missing property that has a `default` is filled in.
    """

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


class GlueProtobufSerializer:
    """
    Lazy-loaded serializer for AWS Glue Schema Registry using boto3 and protobuf.

    This class converts simulation data into Protobuf messages with the AWS Glue
    prefix and message index. Glue stores the schema as `.proto` text, which the
    caller passes in, because protobuf cannot print it from the message class.
    """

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


# ==========================================
# Core Egress Class
# ==========================================


# The six serializer types of a `serializer` setting, with the registry they use
SERIALIZER_TYPES = (
    "confluent_avro",
    "confluent_json_schema",
    "confluent_protobuf",
    "glue_avro",
    "glue_json_schema",
    "glue_protobuf",
)
_REGISTRY_ARGUMENTS = (
    "auth",
    "verify",
    "cert",
    "timeout",
    "headers",
    "proxy",
    "max_retries",
)


def _schema_text(spec: Mapping, kind: str) -> str:
    """Reads `schema` (text, or a mapping that is written as JSON) or `schema_file`."""
    given = [key for key in ("schema", "schema_file") if spec.get(key) is not None]
    if len(given) > 1:
        raise ValueError(f"serializer {kind} takes schema or schema_file, not both")
    if not given:
        raise ValueError(f"serializer {kind} needs schema or schema_file")
    if given[0] == "schema_file":
        with open(spec["schema_file"], encoding="utf-8") as handle:
            return handle.read()
    schema = spec["schema"]
    return schema if isinstance(schema, str) else json.dumps(schema)


def _message_class(spec: Mapping) -> Any:
    """Builds a Protobuf message class from `descriptor_file` and `message`.

    The descriptor file is a descriptor set written by
    `protoc --descriptor_set_out=<file> --include_imports <proto file>`, and `message`
    is the full name of one message in it, such as `shop.Order`.
    """
    if not spec.get("descriptor_file") or not spec.get("message"):
        raise ValueError("a Protobuf serializer needs descriptor_file and message")
    from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

    with open(spec["descriptor_file"], "rb") as handle:
        descriptors = descriptor_pb2.FileDescriptorSet.FromString(handle.read())
    pool = descriptor_pool.DescriptorPool()
    for proto in descriptors.file:
        pool.Add(proto)
    try:
        descriptor = pool.FindMessageTypeByName(spec["message"])
    except KeyError:
        raise ValueError(
            f"the descriptor file has no message '{spec['message']}'"
        ) from None
    return message_factory.GetMessageClass(descriptor)


def build_serializer(spec: Mapping[str, Any]) -> Any:
    """
    Builds a message serializer from the mapping a blueprint's `serializer` holds.

    The mapping has a `type`, one of `confluent_avro`, `confluent_json_schema`,
    `confluent_protobuf`, `glue_avro`, `glue_json_schema` and `glue_protobuf`. The
    Confluent types take `registry_url` and the registry arguments `auth`, `verify`,
    `cert`, `timeout`, `headers`, `proxy` and `max_retries`. The Glue types take
    `registry_name` and `boto3`, a mapping passed to `boto3.client`. Avro and JSON
    Schema take the schema as `schema` (text) or `schema_file`. Protobuf takes
    `descriptor_file` and `message`, and Glue Protobuf also the `.proto` text as
    `schema` or `schema_file`. Nothing contacts the registry here.

    Args:
        spec: The `serializer` mapping.

    Returns:
        Any: The serializer object, such as a `ConfluentAvroSerializer`.

    Raises:
        ValueError: If `type` is missing or unknown, a key does not belong to the
            type, or a required key is missing.
    """
    if not isinstance(spec, Mapping):
        raise ValueError(f"serializer must be a mapping, got {spec!r}")
    kind = spec.get("type")
    if kind not in SERIALIZER_TYPES:
        raise ValueError(
            f"serializer type '{kind}' is not one of {', '.join(SERIALIZER_TYPES)}"
        )
    protobuf = kind.endswith("protobuf")
    glue = kind.startswith("glue")
    allowed = {"type", "schema", "schema_file"} if not protobuf else {"type"}
    if protobuf:
        allowed |= {"descriptor_file", "message"}
        if glue:
            allowed |= {"schema", "schema_file"}
    allowed |= (
        {"registry_name", "boto3"} if glue else {"registry_url", *_REGISTRY_ARGUMENTS}
    )
    unknown = sorted(set(spec) - allowed)
    if unknown:
        raise ValueError(
            f"serializer {kind} has unknown key(s) {unknown}; the keys are "
            f"{', '.join(sorted(allowed))}"
        )
    if glue:
        name = spec.get("registry_name")
        if not name:
            raise ValueError(f"serializer {kind} needs registry_name")
        boto = dict(spec.get("boto3") or {})
        if kind == "glue_avro":
            return GlueAvroSerializer(name, _schema_text(spec, kind), **boto)
        if kind == "glue_json_schema":
            return GlueJsonSchemaSerializer(name, _schema_text(spec, kind), **boto)
        return GlueProtobufSerializer(
            name, _message_class(spec), _schema_text(spec, kind), **boto
        )
    url = spec.get("registry_url")
    if not url:
        raise ValueError(f"serializer {kind} needs registry_url")
    options: Dict[str, Any] = {
        key: spec[key] for key in _REGISTRY_ARGUMENTS if key in spec
    }
    for key in ("auth", "cert"):
        if isinstance(options.get(key), list):
            options[key] = tuple(options[key])
    if kind == "confluent_avro":
        return ConfluentAvroSerializer(url, _schema_text(spec, kind), **options)
    if kind == "confluent_json_schema":
        return ConfluentJsonSchemaSerializer(url, _schema_text(spec, kind), **options)
    return ConfluentProtobufSerializer(url, _message_class(spec), **options)


# A message: its topic, its key and its value
Message = Tuple[str, Optional[bytes], Optional[bytes]]

# The bytes of messages that may be on their way to the broker at once
_MOST_UNDER_WAY = 8 * 1024 * 1024
# What Kafka adds to a message at most, besides its key and its value
_MESSAGE_OVERHEAD = 512
# With one of these the producer has to place or encode each message itself
_ONE_BY_ONE = (
    "partitioner",
    "key_serializer",
    "value_serializer",
    "transactional_id",
)


def _takes_batches(settings: Mapping[str, Any]) -> bool:
    """Whether a producer with these settings can be given whole message batches."""
    return not any(settings.get(name) for name in _ONE_BY_ONE)


# A batch of at most this many records that calls no registry is encoded in the loop.
# That takes a few milliseconds, and a worker thread would compete with the loop
_FEW_RECORDS = 5_000
# The serializers that call a registry only for a topic they have not met
_CONFLUENT = (
    ConfluentAvroSerializer,
    ConfluentJsonSchemaSerializer,
    ConfluentProtobufSerializer,
)
# With fewer keys than this, each is hashed by itself
_FEW_KEYS = 64
# The constants of the hash
_MIX, _SHIFT = np.uint32(0x5BD1E995), np.uint32(24)


@functools.lru_cache(maxsize=10_000)
def _key_hash(key: bytes) -> int:
    """The hash by which Kafka's clients choose the partition of a key."""
    return murmur2(key) & 0x7FFFFFFF


def _key_hashes(keys: List[bytes]) -> List[int]:
    """`_key_hash` of many keys. It works on all keys of one length at once, because the
    hash of a key by itself costs more than the encoding of its record."""
    if len(keys) < _FEW_KEYS:
        return [_key_hash(key) for key in keys]
    hashes = np.empty(len(keys), dtype=np.uint32)
    lengths = np.fromiter(map(len, keys), dtype=np.int64, count=len(keys))
    for length in np.unique(lengths).tolist():
        places = np.flatnonzero(lengths == length)
        data = np.frombuffer(
            b"".join([keys[place] for place in places.tolist()]), dtype=np.uint8
        ).reshape(len(places), length)
        whole = length // 4
        # Arithmetic on uint32 keeps the low 32 bits, as the hash asks
        found = np.full(len(places), 0x9747B28C ^ length, dtype=np.uint32)
        words = np.ascontiguousarray(data[:, : whole * 4]).view("<u4")
        for column in range(whole):
            word = words[:, column] * _MIX
            word ^= word >> _SHIFT
            word *= _MIX
            found *= _MIX
            found ^= word
        rest = length % 4
        if rest:
            for place in range(rest):
                byte = data[:, whole * 4 + place].astype(np.uint32)
                found ^= byte << np.uint32(8 * place)
            found *= _MIX
        found ^= found >> np.uint32(13)
        found *= _MIX
        found ^= found >> np.uint32(15)
        hashes[places] = found
    return (hashes & np.uint32(0x7FFFFFFF)).tolist()  # type: ignore[no-any-return]


# A sink that takes this many records in at most this many seconds is given a process
# of its own, and so is one with as many waiting. One that takes fewer has time enough in the run's process
_MANY_RECORDS = 20_000
_FAST_SECONDS = 2.0
# How many batches may wait in that process, and how many are given to it at once
_MOST_WAITING = 80
_MOST_GIVEN = 40


class _Sending:
    """The records given to a producer that the broker has not confirmed.

    The sink builds Kafka's message batches itself, one for each partition, and gives
    the producer whole ones. A call of `producer.send` for each record costs several
    times as much. Several batches are on their way at once, so the sink does not wait
    for the broker after each. Records with one key go to one partition, in order.

    A producer with a setting of `_ONE_BY_ONE` gets each record with `producer.send`,
    and so does a record without a key, for which the producer chooses a partition, and
    one that may be larger than the producer takes, which it then refuses.

    Args:
        sink: The sink, which counts and logs the records Kafka refuses.
        producer: The started producer.
    """

    def __init__(self, sink: "KafkaEgress", producer: Any) -> None:
        self._sink = sink
        self._producer = producer
        settings = sink.producer_config
        self._whole = _takes_batches(settings)
        self._largest = settings.get("max_request_size", 1048576) - _MESSAGE_OVERHEAD
        # The batches not full yet, by topic and partition, with their records
        self._open: Dict[Tuple[str, int], Tuple[Any, List[Message]]] = {}
        # What was sent and not confirmed: the records, their bytes and the delivery
        self._under_way: Deque[Tuple[List[Message], int, Any]] = deque()
        self._bytes = 0
        # The records being added, and how many of them were
        self._adding: List[Message] = []
        self._added = 0
        self._given = 0

    @property
    def unconfirmed(self) -> int:
        """The records given that the broker has not confirmed."""
        under_way = sum(len(m) for m, _, sent in self._under_way if not sent.done())
        waiting = sum(len(messages) for _, messages in self._open.values())
        return under_way + waiting + len(self._adding) - self._added

    @property
    def open(self) -> bool:
        """Whether a batch waits for more records."""
        return bool(self._open)

    @property
    def busy(self) -> bool:
        """Whether a record is not confirmed yet."""
        return bool(self._open or self._under_way)

    async def add(self, messages: List[Message]) -> None:
        """Takes records, and sends each batch they fill.

        Args:
            messages: The topic, key and bytes of each record.
        """
        # An error of what was sent before is met first, so its records go again
        # before these
        self._adding, self._added = messages, 0
        self._given = len(messages) + (self._given if self.busy else 0)
        await self._settle(_MOST_UNDER_WAY)
        # A topic Kafka does not have or refuses is not asked again for the rest of
        # the batch: each ask waits for the metadata
        refused: Dict[str, Exception] = {}
        partitions: Dict[str, List[int]] = {}
        opened = self._open
        hashes: Optional[List[int]] = None
        largest = self._largest
        # The open batch of the last record, when its topic has one partition: the next
        # record of the topic goes there too, with nothing to look up
        last: Optional[str] = None
        fill: Any = None
        filled: List[Message] = []
        for index, message in enumerate(messages):
            topic, key, payload = message
            if (
                topic == last
                and key is not None
                and payload is not None
                and len(payload) + len(key) <= largest
                and fill(timestamp=None, key=key, value=payload) is not None
            ):
                filled.append(message)
                continue
            last, self._added = None, index
            if topic in refused:
                self._sink._warn_not_sent(key, topic, refused[topic])
                self._added += 1
                continue
            try:
                size = len(payload or b"") + len(key or b"")
                if not self._whole or key is None or size > largest:
                    await self._add_one(message, size)
                    self._added += 1
                    continue
                places = partitions.get(topic)
                if places is None:
                    places = list(await self._producer.partitions_for(topic))
                    partitions[topic] = places
                if len(places) == 1:
                    place = places[0]
                else:
                    if hashes is None:
                        hashes = _key_hashes([key or b"" for _, key, _ in messages])
                    place = places[hashes[index] % len(places)]
                found = opened.get((topic, place))
                if (
                    found is not None
                    and found[0].append(timestamp=None, key=key, value=payload)
                    is not None
                ):
                    found[1].append(message)
                else:
                    if found is not None:  # it is full
                        await self._send((topic, place))
                    batch = self._producer.create_batch()
                    batch.append(timestamp=None, key=key, value=payload)
                    found = opened[(topic, place)] = batch, [message]
                if len(places) == 1:
                    last, fill, filled = topic, found[0].append, found[1]
            except RECORD_ERRORS as error:
                # Kafka refuses this record, not the connection: the producer is
                # not restarted and the rest of the batch is sent.
                self._sink._warn_not_sent(key, topic, error)
                if not isinstance(error, MessageSizeTooLargeError):
                    refused[topic] = error
            self._added += 1
        self._adding, self._added = [], 0

    async def _add_one(self, message: Message, size: int) -> None:
        """Gives the producer one record. The batches of its topic go first, so it stays
        behind the records of its key."""
        topic, key, payload = message
        for place in [place for place in self._open if place[0] == topic]:
            await self._send(place)
        if self._bytes > _MOST_UNDER_WAY:
            await self._settle(_MOST_UNDER_WAY)
        delivery = await self._producer.send(topic, value=payload, key=key)
        if asyncio.isfuture(delivery):
            self._note([message], size + _MESSAGE_OVERHEAD, delivery)

    async def _send(self, place: Tuple[str, int]) -> None:
        """Gives the producer a batch, once it can take one more."""
        batch, messages = self._open[place]
        batch.close()
        await self._settle(_MOST_UNDER_WAY)
        size = batch.size()
        try:
            delivery = await self._producer.send_batch(
                batch, place[0], partition=place[1]
            )
        except RECORD_ERRORS as error:
            self._refuse(messages, error)
        else:
            self._note(messages, size, delivery)
        del self._open[place]

    def _note(self, messages: List[Message], size: int, delivery: Any) -> None:
        """Counts records as on their way."""
        # Teardown sees that a slow broker still takes records, because each delivery
        # counts as a task
        self._sink.active_tasks = getattr(self._sink, "active_tasks", 0) + 1
        self._under_way.append((messages, size, delivery))
        self._bytes += size

    def _refuse(self, messages: List[Message], error: Exception) -> None:
        """Counts records that Kafka refused."""
        for topic, key, _ in messages:
            self._sink._warn_not_sent(key, topic, error)

    async def _settle(self, most: int) -> None:
        """Takes the deliveries that are complete off the list, and waits for the oldest
        while more than `most` bytes are on their way."""
        while self._under_way:
            messages, size, delivery = self._under_way[0]
            if self._bytes <= most and not delivery.done():
                return
            try:
                await delivery
            except RECORD_ERRORS as error:
                # The broker refuses a record after `send` returns, by failing the
                # delivery it returned
                self._refuse(messages, error)
            self._under_way.popleft()
            self._bytes -= size
            self._sink.active_tasks -= 1

    async def flush(self) -> None:
        """Sends the batches that are not full, and waits until the broker has
        confirmed every record."""
        for place in list(self._open):
            await self._send(place)
        await self._settle(-1)

    def take_unconfirmed(self) -> Tuple[List[Message], int]:
        """Gives back the records the broker has not confirmed, after an error or a
        cancellation. A record that was on its way is among them.

        Returns:
            Tuple[List[Message], int]: The records, in the order they were given, and
                how many were given since every record was last confirmed.
        """
        kept: List[Message] = []
        for messages, _, delivery in self._under_way:
            if not (
                delivery.done()
                and not delivery.cancelled()
                and delivery.exception() is None
            ):
                kept.extend(messages)
        for _, messages in self._open.values():
            kept.extend(messages)
        kept.extend(self._adding[self._added :])
        self._sink.active_tasks = getattr(self._sink, "active_tasks", 0) - len(
            self._under_way
        )
        self._under_way.clear()
        self._open.clear()
        self._adding, self._added, self._bytes = [], 0, 0
        return kept, self._given


class KafkaEgress(BaseEgress):
    """
    Sends the events and the telemetry of a run to Kafka topics.

    When the connection is lost it connects again, after a wait that grows with each
    try.

    By default, data is routed to the `telemetry_topic` or `event_topic` based on
    its `stream_type`. If a `topic_router` callable is provided, topic selection
    is delegated to that function instead, allowing for advanced multiplexing
    (e.g., splitting ML vs. UI events).

    Without a `topic_router`, the event and telemetry topics are created at start
    when they do not exist, with one partition and a replication factor of one.
    With a router the topics are left to the caller, because only the router knows
    which ones it uses.

    Note:
        By default `stream_type` is treated as routing metadata and is left out of
        the published message, because the topic already identifies the stream.
        `ParquetStorageEgress` keeps `stream_type` as a column, so a downstream
        filter written against Parquet files matches nothing when it is pointed at
        a Kafka topic. Set `include_stream_type=True` to keep the field in the
        message and make both paths carry it.

    An event whose `value` holds `__topic__` is sent to the topic it names, and the key
    is removed from the message. This replaces a `topic_router` for the common case.
    A `topic_router` wins over `__topic__`, and telemetry always goes to
    `telemetry_topic`. `topic_policy` and `topics` create the topics, `serializer`
    and `topics.<topic>.serializer` set the serializers from a mapping, `ssl` and
    `sasl_oauth_token_provider` build the connection settings from a mapping, and
    an entry added with `envelope=False` sends the event's value alone as the
    message. An event whose value is null is then sent as a tombstone: a message
    with the record's key and a null value, which a compacted topic reads as a
    delete of that key.

    Attributes:
        bootstrap_servers (str): Comma-separated list of Kafka brokers.
        telemetry_topic (str): The default topic name for telemetry data.
        event_topic (str): The default topic name for lifecycle events.
        topic_router (Callable): Optional external logic to determine the topic.
        topic_serializers (Optional[Dict[str, MessageSerializer]]): Optional mapping of topics to specific serializers.
        default_serializer (Optional[MessageSerializer]): Fallback serializer if a topic is not in `topic_serializers`.
        include_stream_type (bool): Whether the published message keeps the `stream_type` field.
        producer_config (dict): Configuration dictionary passed to AIOKafkaProducer.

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
    """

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

    def _settings(self) -> Tuple[Any, ...]:
        """The settings a program can change after the sink was made."""
        return (
            self.telemetry_topic,
            self.event_topic,
            self.topic_router,
            self.include_stream_type,
            self.default_serializer,
            dict(self.topic_serializers),
            dict(self.producer_config),
        )

    def _may_work_apart(self) -> bool:
        """Whether another process can build the same sink from its arguments."""
        return (
            self.own_process
            and type(self) is KafkaEgress
            and can_work_apart()
            and is_plain(self._arguments)
            and self._settings() == self._built
        )

    def alone_in_process(self) -> None:
        """Makes every producer of this process compress lz4 faster.

        aiokafka has no setting for the level, so its function is replaced. That holds
        for the whole process, so only the sink's own process calls this. An aiokafka
        without the function, or with one that does not give a sample back, keeps its
        level.
        """
        module = sys.modules[DefaultRecordBatchBuilder.__module__]
        encode: Any = getattr(module, "lz4_encode", None)
        try:
            faster = functools.partial(encode, level=_LZ4_LEVEL)
            works = bytes(lz4_decode(bytes(faster(_LZ4_SAMPLE)))) == _LZ4_SAMPLE
        except Exception:
            works = False
        if works:
            setattr(module, "lz4_encode", faster)
        else:
            logger.debug("aiokafka compresses lz4 at its own level")

    def _create_topics(self) -> bool:
        """
        Creates, recreates or leaves alone the sink's topics, as `topic_policy` and
        `topics` say. They are the event and telemetry topics, when no `topic_router`
        chooses the topics, and the topics named in `topics`.

        Uses `KafkaAdminConnector`, which ignores a topic that already exists when
        the mode is `create`. The
        producer settings the admin client also understands, such as the security
        settings, are passed on to it. A failure is logged rather than raised, and
        `run` applies the policy again once the producer has connected.

        Returns:
            bool: True when the topics could not be created.
        """
        # The event and telemetry topics, unless a topic_router names the topics, and
        # every topic in `topics`; each follows the sink's policy with its own
        # settings on top
        named = [] if self.topic_router else [self.event_topic, self.telemetry_topic]
        topics = list(dict.fromkeys([*named, *self.topics]))
        policies = {
            name: read_topic_policy(
                {**self.topic_policy, **self.topics.get(name, {})}, f"topics.{name}"
            )
            for name in topics
        }
        try:
            apply_topic_policies(
                KafkaAdminConnector(
                    bootstrap_servers=self.producer_config["bootstrap_servers"],
                    **admin_settings(self.producer_config),
                ),
                policies,
            )
        except Exception as e:
            logger.warning(f"Could not create the topics {topics}: {e}")
            return True
        return False

    def _warn_topic_field(self, chosen: Any) -> None:
        """Warns once that `__topic__` held something other than a topic name."""
        if not self.__dict__.get("_topic_field_warned"):
            self._topic_field_warned = True
            logger.warning(
                "KafkaEgress ignores __topic__ %r: it must be the name of a topic, "
                "so the event goes to the event topic.",
                chosen,
            )

    def _warn_refused(self, key: Optional[bytes], topic: str, error: Exception) -> None:
        """Warns that the serializer refused one record, which is not sent."""
        self._warn_skipped(key, topic, f"the serializer refused it: {error}")

    def _warn_not_sent(
        self, key: Optional[bytes], topic: Optional[str], error: Exception
    ) -> None:
        """Warns that Kafka refused to take one record, which is not sent."""
        text = f"Kafka refused it: {type(error).__name__}: {error}"
        self._warn_skipped(key, topic, text)

    def _warn_skipped(
        self, key: Optional[bytes], topic: Optional[str], reason: str
    ) -> None:
        """Counts a record that is not sent. Of one topic, the first ten get a line in
        the log each, then the 100th, the 1,000th and every 10,000th."""
        self.lost_records += 1
        counts = self.__dict__.setdefault("_skipped_of", Counter())
        counts[topic] += 1
        count = counts[topic]
        if count > 10 and count not in (100, 1000) and count % 10_000:
            return
        logger.warning(
            "KafkaEgress skipped the record with key %s for topic %s: %s%s",
            None if key is None else key.decode(errors="replace"),
            topic,
            reason,
            "" if count < 10 else f" ({count} records skipped for this topic so far)",
        )

    def _message(
        self, data: dict
    ) -> Optional[Tuple[str, Optional[bytes], Optional[bytes]]]:
        """
        Returns the topic, the key and the value of the message for one record.

        The topic is the router's, or the telemetry topic, the record's `__topic__`
        or the event topic. The key is the `path_id` of a telemetry record and the
        `key` of any other. The value is the record encoded by its topic's
        serializer, or None, a tombstone, for a null value with the envelope off.

        Args:
            data: One record, with the reserved keys other than `__topic__`
                dropped.

        Returns:
            Optional[Tuple[str, Optional[bytes], Optional[bytes]]]: The topic, the
                key and the value, or None when the router returns no topic, which
                drops the record, or the topic is not a name, or the serializer
                refuses the record, which are then skipped with a warning.

        Raises:
            Exception: The serializer's error when it is temporary, as
                `is_temporary` decides, so the caller can keep the record.
            SchemaRegistryError: When the registry refuses the sink's credentials
                or access, as `refuses_access` decides.
        """
        data, chosen = take_route(data, "__topic__")
        if chosen is not None and (type(chosen) is not str or not chosen):
            self._warn_topic_field(chosen)
            chosen = None
        if self.topic_router:
            # Use externalized logic if provided
            try:
                topic = self.topic_router(data)
            except Exception as error:
                logger.warning(
                    "KafkaEgress skipped a record: its topic_router failed with %r",
                    error,
                )
                self.lost_records += 1
                return None
            stream = data.get("stream_type", "event")
            if topic is None:
                # As a storage router does, a router that returns no topic drops
                # the record
                return None
            if type(topic) is not str or not topic:
                logger.warning(
                    "KafkaEgress skipped a record: its topic_router returned %r, "
                    "which is not a topic name.",
                    topic,
                )
                self.lost_records += 1
                return None
        else:
            # Fallback to standard desflow routing
            stream = data["stream_type"]
            topic = (
                self.telemetry_topic
                if stream == "telemetry"
                else chosen or self.event_topic
            )

        # Extract the Kafka Key
        key = None
        if stream == "telemetry":
            key = str(data["path_id"]).encode() if "path_id" in data else None
        else:
            key = str(data["key"]).encode() if "key" in data else None

        # Build the payload without touching the record itself.
        # Every egress provider receives the same dictionary
        # objects, so removing a key here would also remove it
        # from what a Parquet or Redis sink writes.
        if not self.envelope and stream != "label":
            # The event's value alone, whatever its type
            payload = data.get("value")
        elif self.include_stream_type:
            payload = data
        else:
            payload = {k: v for k, v in data.items() if k != "stream_type"}

        # Apply configured Serializer strategy. With the
        # envelope off, a null value is a tombstone: a
        # message with the key and no value, which no
        # serializer encodes
        serializer = self.topic_serializers.get(topic, self.default_serializer)
        try:
            payload_bytes = (
                None if payload is None else serializer.serialize(topic, payload)
            )
        except Exception as error:
            if is_temporary(error) or refuses_access(error):
                raise
            # A record the serializer cannot encode is skipped, as the other sinks
            # skip a record they cannot write: a refused value, an integer too
            # large for the schema or a registry that refuses it with a 4xx status.
            # The connection to Kafka is not the cause, so it is not restarted,
            # and the rest of the batch is sent. A registry that fails for a time
            # is a temporary error, which `_messages_with_retry` waits out. A
            # registry that refuses the sink's credentials would refuse every
            # record, so `run` ends with that error.
            self._warn_refused(key, topic, error)
            return None

        return topic, key, payload_bytes

    @property
    def _plain(self) -> bool:
        """Whether the sink writes each record with its envelope, as JSON, to the topic
        the record names: no router and no serializer of the user's own."""
        return (
            self.topic_router is None
            and self.envelope
            and type(self.default_serializer) is JsonSerializer
            and all(
                type(found) is JsonSerializer
                for found in self.topic_serializers.values()
            )
        )

    def _calls_no_registry(self, batch: list) -> bool:
        """Whether a batch can be encoded without a request to a schema registry.

        That is so for JSON, and for the Confluent formats when the sink has registered
        the schema of every topic of the batch. A serializer of the user's own may do
        anything.

        Args:
            batch: The records, with the reserved keys other than `__topic__` dropped.

        Returns:
            bool: True when no record of the batch can need a request.
        """
        if self._plain:
            return True
        if self.topic_router is not None:
            return False
        topics = set()
        for data in batch:
            if type(data) is not dict:
                return False
            if data.get("stream_type") == "telemetry":
                topics.add(self.telemetry_topic)
                continue
            value = data.get("value")
            topic = value.get("__topic__") if type(value) is dict else None
            # `_message` refuses an empty name too
            if type(topic) is not str or not topic:
                topic = self.event_topic
            topics.add(topic)
        for topic in topics:
            serializer = self.topic_serializers.get(topic, self.default_serializer)
            # A class made from one of these may ask a registry for each record
            if type(serializer) in _CONFLUENT:
                if topic not in serializer._prefixes:  # type: ignore[union-attr]
                    return False
            elif type(serializer) is not JsonSerializer:
                return False
        return True

    def _plain_message(self, data: dict) -> Optional[Message]:
        """What `_message` returns without a router and with the envelope, for an event
        with a key of text. It leaves every other record to `_message`."""
        if type(data) is not dict:
            return self._message(data)
        value = data.get("value")
        key = data.get("key")
        if type(key) is not str or data.get("stream_type") != "event":
            return self._message(data)
        topic = self.event_topic
        routed = type(value) is dict and "__topic__" in value
        serializer = self.topic_serializers.get(topic, self.default_serializer)
        if (
            not routed
            and type(serializer) is ConfluentAvroSerializer
            and serializer._ignores_stream_type
        ):
            prefix = serializer._prefixes.get(topic)
            if prefix is not None:
                try:
                    return topic, key.encode(), serializer._write(prefix, data)
                except Exception:
                    return self._message(data)  # which warns about it and counts it
        # Other sinks hold the same record, so a copy changes
        record = data.copy()
        if routed and type(value) is dict:
            value = value.copy()
            chosen = value.pop("__topic__")
            if chosen is not None:
                if type(chosen) is not str or not chosen:
                    return self._message(data)
                topic = chosen
            record["value"] = value
            serializer = self.topic_serializers.get(topic, self.default_serializer)
        if not self.include_stream_type:
            del record["stream_type"]
        try:
            if type(serializer) is JsonSerializer:
                return topic, key.encode(), orjson.dumps(record)
            return topic, key.encode(), serializer.serialize(topic, record)
        except Exception as error:
            if is_temporary(error) or refuses_access(error):
                raise
            # `_message` warns about it and counts it
            return self._message(data)

    def _plain_messages(self, batch: list) -> List[Optional[Message]]:
        """What `_plain_message` returns for each record of a batch. An event for the
        sink's own topic, as JSON, is encoded here, which saves a call for each."""
        one, topic = self._plain_message, self.event_topic
        serializer = self.topic_serializers.get(topic, self.default_serializer)
        if type(serializer) is not JsonSerializer:
            return [one(data) for data in batch]
        keeps, dumps = self.include_stream_type, orjson.dumps
        messages: List[Optional[Message]] = []
        for data in batch:
            if type(data) is dict and data.get("stream_type") == "event":
                key, value = data.get("key"), data.get("value")
                if type(key) is str and not (
                    type(value) is dict and "__topic__" in value
                ):
                    record = data
                    if not keeps:
                        # Other sinks hold the same record, so a copy changes
                        record = data.copy()
                        del record["stream_type"]
                    try:
                        messages.append((topic, key.encode(), dumps(record)))
                        continue
                    except Exception:
                        pass  # `_plain_message` meets it again, and warns about it
            messages.append(one(data))
        return messages

    def _messages(self, batch: list) -> List[Message]:
        """
        Returns the messages of a batch, without the records the serializer refuses.

        It runs in a worker thread, because a serializer may call a schema registry,
        which waits and retries, and must not hold the loop that every other sink of
        the run shares.

        Args:
            batch: The records, with the reserved keys other than `__topic__` dropped.

        Returns:
            List[Message]: The topic, the key
                and the value of each record that was encoded.

        Raises:
            Exception: A serializer's temporary error, as `is_temporary` decides, or
                a registry's refusal of the sink's credentials or access.
        """
        lost = self.lost_records
        try:
            if self.topic_router is None and self.envelope:
                messages = self._plain_messages(batch)
            else:
                messages = [self._message(data) for data in batch]
        except Exception:
            # The whole batch is encoded again or counted by the caller, so a record
            # that was refused before the error is not counted here too
            self.lost_records = lost
            raise
        return [message for message in messages if message is not None]

    # True in the sink of another process: the run's process has made the topics
    _topics_are_made: bool = False
    # Batches that another process could not take, which the sink writes itself
    _returned: Deque[list] = deque(maxlen=0)
    # The records taken from the queue since the speed was last measured
    _took: int = 0
    # The records of the last batch taken
    _size: int = 0
    # Where the records are that the sink has taken: being encoded, given to the
    # producer, or left by a broker error
    _encoding: int = 0
    _sending: Optional[_Sending] = None
    _unsent: List[Message] = []

    @property
    def held_records(self) -> int:
        """The records the sink has taken and the broker has not confirmed."""
        given = 0 if self._sending is None else self._sending.unconfirmed
        return self._encoding + given + len(self._unsent)

    def _start_worker(self) -> Optional[Worker]:
        """Starts the sink's own process, or returns None when it cannot start."""
        try:
            return Worker(
                KafkaEgress,
                self._arguments,
                {"envelope": self.envelope, "_topics_are_made": True},
            )
        except Exception as error:
            logger.info("The Kafka sink stays in the run's process: %s", error)
            return None

    async def _relay(self, egress_queue: queue.Queue, worker: Worker) -> None:
        """Gives each batch of the queue to the sink's own process, until the run ends.

        It returns when that process has ended before the run, as when it was killed.
        The sink then goes on in the run's process.

        Args:
            egress_queue: The queue the sink reads.
            worker: The process, which is ready.

        Raises:
            BaseException: The error that ended the sink there.
        """
        waiting = lost = 0
        nap = SHORT_NAP
        before = getattr(self, "active_tasks", 0)
        try:
            while True:
                worker.hear()
                self.lost_records += worker.lost - lost
                lost = worker.lost
                if worker.gone:
                    break
                batches: List[list] = []
                while worker.waiting + len(batches) < _MOST_WAITING:
                    # The batch counts as being written before the queue is shorter
                    self.active_tasks = before + max(waiting, 1)
                    try:
                        batches.append(egress_queue.get_nowait())
                    except queue.Empty:
                        break
                    if len(batches) == _MOST_GIVEN:
                        break
                if batches:
                    try:
                        worker.give(batches)
                    except Exception:
                        # A record another process cannot read. This one writes it,
                        # after all that went before
                        self._returned.extend(batches)
                        while worker.waiting and not worker.gone:
                            await asyncio.sleep(0.001)
                            worker.hear()
                        worker.end()
                        self.lost_records += worker.lost - lost
                        return
                waiting = worker.waiting
                self.active_tasks = before + waiting
                if len(batches) == _MOST_GIVEN:
                    await asyncio.sleep(0)
                    continue
                nap = SHORT_NAP if waiting else min(nap * 1.5, LONG_NAP)
                await asyncio.sleep(nap)
        except asyncio.CancelledError:
            worker.end()
            self.lost_records += worker.lost - lost
            if unwritten := worker.unwritten:
                logger.warning(
                    "Kafka Egress was cancelled with %d records not sent; they are "
                    "dropped.",
                    unwritten,
                )
                self.lost_records += unwritten
            raise
        finally:
            self.active_tasks = before + len(self._returned)
        unwritten = worker.unwritten
        worker.end()
        self.lost_records += unwritten
        if worker.error is not None:
            raise worker.error
        logger.error(
            "The process of the Kafka sink ended before the run. The %d records it had "
            "not reported count as lost, though the last ones may have arrived, and "
            "some it had reported may not have. The sink goes on in the run's process.",
            unwritten,
        )

    # True while records wait in the sink itself: to be sent again after a broker error,
    # or in a message batch that is not full yet
    _holding: bool = False

    def _hold(self, holding: bool) -> None:
        """Counts the records that wait in the sink as a batch being written.

        Teardown waits for `active_tasks` to reach 0. Without this the sink counted as
        idle between a broker error and the retry, and teardown could cancel it
        with the retained records still unsent.

        Args:
            holding: Whether any record waits.
        """
        if holding != self._holding:
            self._holding = holding
            self.active_tasks = getattr(self, "active_tasks", 0) + (
                1 if holding else -1
            )

    def _warn_dropped(self, unsent: list, *returned: list) -> None:
        """Warns how many held records are dropped because the sink was cancelled.

        Args:
            unsent: The records a broker error left unconfirmed.
            returned: The batches that the sink's own process could not take.
        """
        unsent = [*unsent, *(record for batch in returned for record in batch)]
        if unsent:
            logger.warning(
                "Kafka Egress was cancelled with %d unconfirmed records not sent; "
                "they are dropped.",
                len(unsent),
            )
            self.lost_records += len(unsent)

    async def _messages_with_retry(self, batch: list) -> List[Message]:
        """
        Returns the messages of a batch, waiting while the schema registry is down.

        A temporary registry error (a 5xx answer, a throttled call, a timeout or a
        lost connection) keeps the batch: nothing of it is sent yet, so it is encoded again after a
        longer wait, and the Kafka producer is not restarted.

        Args:
            batch: The records, with the reserved keys other than `__topic__` dropped.

        Returns:
            List[Message]: The topic, the key
                and the value of each record that was encoded.

        Raises:
            Exception: A serializer's error that is not temporary and that
                `_message` does not skip, such as a record without `stream_type` or
                a registry that refuses the sink's credentials or access.
        """
        delay = FIRST_DELAY
        while True:
            try:
                if len(batch) <= _FEW_RECORDS and self._calls_no_registry(batch):
                    return self._messages(batch)
                return await run_in_daemon_thread(self._messages, batch)
            except Exception as error:
                if not is_temporary(error):
                    raise
                logger.warning(
                    "KafkaEgress could not reach the schema registry: %s. "
                    "Trying the batch of %d records again in %ss.",
                    error,
                    len(batch),
                    delay,
                )
                await asyncio.sleep(delay)
                delay = next_delay(delay)

    async def _send_next(
        self, egress_queue: queue.Queue, sending: _Sending, unsent: List[Message]
    ) -> bool:
        """Takes the next batch of the queue, and sends what waits when there is none.

        Args:
            egress_queue: The queue the sink reads.
            sending: The records given to the producer and not confirmed.
            unsent: What a broker error left of earlier batches, sent first.

        Returns:
            bool: Whether nothing was left to do.
        """
        if unsent:
            messages = list(unsent)
            unsent.clear()
            await sending.add(messages)
            self._hold(sending.open)
        try:
            if self._returned:
                batch = self._returned.popleft()
                self.active_tasks -= 1
            else:
                batch = egress_queue.get_nowait()
            self._size = len(batch)
            self._took += self._size
        except queue.Empty:
            if not sending.busy:
                return True
            # Nothing fills the open batches now, so they go as they are
            await sending.flush()
            self._hold(False)
            return False
        self._encoding = len(batch)
        try:
            # Kafka routes by __topic__, and writes no other reserved key
            batch = drop_reserved_keys(batch, self, keep=("__topic__",))
            messages = await self._messages_with_retry(batch)
        except BaseException as error:
            if not (isinstance(error, Exception) and refuses_access(error)):
                # Nothing of the batch was encoded, and it is not kept
                self.lost_records += len(batch)
            raise
        finally:
            self._encoding = 0
        await sending.add(messages)
        self._hold(sending.open)
        return False

    def _keep(
        self, sending: _Sending, unsent: List[Message], error: BaseException
    ) -> None:
        """Keeps the records the broker has not confirmed, to send them again.

        Args:
            sending: The records given to the producer.
            unsent: Receives the unconfirmed records.
            error: What ended the sending. A cancelled sink does not send the records
                again: `run` reports them as dropped.
        """
        kept, given = sending.take_unconfirmed()
        unsent[:0] = kept
        self._hold(bool(unsent))
        if kept and not isinstance(error, asyncio.CancelledError):
            logger.warning(
                "Kafka Egress keeps %d of %d records and sends them again when the "
                "producer is back; a record that was on its way can arrive twice.",
                len(kept),
                given,
            )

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
