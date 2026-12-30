import asyncio
import contextlib
import json
import logging
import queue
import ssl
import threading
import time
from collections.abc import Mapping
from functools import partial
from typing import Any, Callable, Dict, Optional, Protocol, Tuple, Union

from aiokafka import AIOKafkaConsumer

from desflow.connectors._retry import FIRST_DELAY, next_delay
from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors._schema_registry.unset import UNSET
from desflow.connectors._schema_registry.errors import (  # noqa: F401
    SchemaRegistryError,
    SerializationError,
    is_temporary,
    refuses_access,
)
from desflow.connectors.admin.kafka import (
    KafkaAdminConnector,
    admin_settings,
    apply_topic_policies,
    with_security,
)
from desflow.connectors.admin.kafka import topic_policy as read_topic_policy
from desflow.connectors.ingress.base import BaseIngress

logger = logging.getLogger(__name__)

# The messages that wait for the simulation before the consumer pauses
_MOST_WAITING = 100_000

# ==========================================
# Pluggable Deserializer Interfaces
# ==========================================


class MessageDeserializer(Protocol):
    """
    Protocol defining the interface for all Kafka ingress deserializers.

    Any custom deserializer passed to `KafkaIngress` must implement the
    `deserialize` method according to this signature.
    """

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


class JsonDeserializer:
    """
    Default fallback deserializer providing backward compatibility via standard JSON.

    This deserializer assumes the incoming payload is a UTF-8 encoded JSON string.
    """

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


class ConfluentAvroDeserializer:
    """
    Lazy-loaded deserializer for Confluent Schema Registry using fastavro and httpx.

    This class converts Avro-encoded byte strings back into Python dictionaries.
    It fetches the writer schema from the registry using the schema id (or GUID)
    in the message's prefix, once for each id, so no `schema_str` is required
    during initialization.
    """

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

    def _writer_schema(self, schema_id: Any) -> Any:
        """Returns the parsed writer schema of an id or GUID, fetching it once."""
        with self._lock:
            if schema_id not in self._parsed:
                if isinstance(schema_id, int):
                    response = self._client.schema_by_id(schema_id)
                else:
                    response = self._client.schema_by_guid(str(schema_id))
                if response["schemaType"] != "AVRO":
                    raise SerializationError(
                        f"The schema is of type {response['schemaType']}, "
                        "and ConfluentAvroDeserializer reads AVRO only"
                    )
                self._refuse_rules(response)
                self._parsed[schema_id] = self._avro.parse_writer_schema(
                    response["schema"],
                    response.get("references") or [],
                    self._client.subject_version,
                )
            return self._parsed[schema_id]


class GlueAvroDeserializer:
    """
    Lazy-loaded deserializer for AWS Glue Schema Registry.

    This class converts Avro-encoded byte strings back into Python dictionaries,
    integrating directly with AWS Glue Schema Registry. It resolves schemas dynamically
    based on the metadata embedded in the AWS Glue message payload. A schema version
    of the JSON data format is read as JSON and validated against its schema.
    """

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

    def _reader(self, version_id: Any) -> Callable[[bytes], Any]:
        """Returns the function that reads the data of a schema version."""
        with self._lock:
            if version_id not in self._readers:
                version = self._client.schema_version(version_id)
                data_format = version["DataFormat"]
                definition = version["SchemaDefinition"]
                if data_format == "AVRO":
                    parsed = self._avro.parse_writer_schema(
                        definition, (), self._no_references
                    )
                    self._readers[version_id] = partial(
                        self._avro.decode_standard, parsed
                    )
                elif data_format == "JSON":
                    validate = self._glue_json.validator(definition)
                    self._readers[version_id] = partial(
                        self._glue_json.decode, validate
                    )
                else:
                    raise SerializationError(
                        f"The schema version is of data format {data_format}, "
                        "and GlueAvroDeserializer reads AVRO and JSON only"
                    )
            return self._readers[version_id]


class ConfluentJsonSchemaDeserializer:
    """
    Lazy-loaded deserializer for Confluent Schema Registry using jsonschema and httpx.

    This class converts JSON in the Confluent wire format back into Python
    dictionaries. It fetches the writer schema from the registry using the schema id
    (or GUID) in the message's prefix, once for each id, and checks each record
    against it.
    """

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

    def _validator(self, schema_id: Any) -> Any:
        """Returns the validator of an id or GUID, fetching the schema once."""
        with self._lock:
            if schema_id not in self._validators:
                if isinstance(schema_id, int):
                    response = self._client.schema_by_id(schema_id)
                else:
                    response = self._client.schema_by_guid(str(schema_id))
                if response["schemaType"] != "JSON":
                    raise SerializationError(
                        f"The schema is of type {response['schemaType']}, "
                        "and ConfluentJsonSchemaDeserializer reads JSON only"
                    )
                self._refuse_rules(response)
                registry = self._json_schema.resolve_references(
                    response.get("references") or [], self._client.subject_version
                )
                self._validators[schema_id] = self._json_schema.validator(
                    self._json_schema.load(response["schema"]), registry
                )
            return self._validators[schema_id]


class ConfluentProtobufDeserializer:
    """
    Lazy-loaded deserializer for Confluent Schema Registry using protobuf and httpx.

    This class converts Protobuf messages in the Confluent wire format back into
    Python dictionaries. It reads each message as the class it is given, and skips
    the message index. It fetches the writer schema only to check its type and rules,
    once for each id.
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

    def _check(self, schema_id: Any) -> None:
        """Fetches the schema of an id or GUID once and refuses what is not Protobuf."""
        with self._lock:
            if schema_id not in self._checked:
                if isinstance(schema_id, int):
                    response = self._client.schema_by_id(schema_id)
                else:
                    response = self._client.schema_by_guid(str(schema_id))
                if response["schemaType"] != "PROTOBUF":
                    raise SerializationError(
                        f"The schema is of type {response['schemaType']}, "
                        "and ConfluentProtobufDeserializer reads PROTOBUF only"
                    )
                self._refuse_rules(response)
                self._checked.add(schema_id)


class GlueJsonSchemaDeserializer:
    """
    Lazy-loaded deserializer for AWS Glue Schema Registry using boto3 and fastjsonschema.

    This class converts JSON with the AWS Glue prefix back into Python dictionaries.
    It fetches the schema version named in the prefix, once for each id, and checks
    each record against it as aws-glue-schema-registry 1.1.3 did, which fills in a
    missing property that has a `default`.
    """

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

    def _validator(self, version_id: Any) -> Any:
        """Returns the compiled schema of a version, fetching and compiling it once."""
        with self._lock:
            if version_id not in self._validators:
                version = self._client.schema_version(version_id)
                if version["DataFormat"] != "JSON":
                    raise SerializationError(
                        f"The schema version is of data format {version['DataFormat']}, "
                        "and GlueJsonSchemaDeserializer reads JSON only"
                    )
                self._validators[version_id] = self._glue_json.validator(
                    version["SchemaDefinition"]
                )
            return self._validators[version_id]


class GlueProtobufDeserializer:
    """
    Lazy-loaded deserializer for AWS Glue Schema Registry using boto3 and protobuf.

    This class converts Protobuf messages with the AWS Glue prefix back into Python
    dictionaries. It reads each message as the class it is given, and skips the
    message index. It fetches the schema version only to check its data format, once
    for each id.
    """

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

    def _check(self, version_id: Any) -> None:
        """Fetches a schema version once and refuses one that is not Protobuf."""
        with self._lock:
            if version_id not in self._checked:
                version = self._client.schema_version(version_id)
                if version["DataFormat"] != "PROTOBUF":
                    raise SerializationError(
                        f"The schema version is of data format {version['DataFormat']}, "
                        "and GlueProtobufDeserializer reads PROTOBUF only"
                    )
                self._checked.add(version_id)


# ==========================================
# Core Ingress Class
# ==========================================


class KafkaIngress(BaseIngress):
    """
    Reads parameter changes, or the entities of an arrival, from a Kafka topic.

    This connector subscribes to a specified Kafka topic and decodes incoming
    messages into state updates for the SimulationRegistry. It reads JSON by default.
    `default_deserializer` or `topic_deserializers` sets another deserializer, such as
    Avro, JSON Schema or Protobuf.

    The expected resulting dictionary format must contain a 'path' string
    and a non-null 'value' of any serializable type. A message that cannot be
    decoded or does not have both is logged as a warning and skipped. A schema
    registry that refuses the deserializer's credentials or access ends the task.
    With an `arrival`, each message starts an entity of that arrival instead.

    Attributes:
        topic (str): The Kafka topic name used for configuration signals.
        bootstrap_servers (str): Comma-separated string of Kafka broker addresses.
        topic_deserializers (Optional[Dict[str, MessageDeserializer]]): Mapping of topics to specific deserializers.
        default_deserializer (Optional[MessageDeserializer]): Fallback deserializer. Defaults to `JsonDeserializer`.
        kwargs (dict): Additional configuration parameters for the AIOKafkaConsumer.
    """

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

    def _create_topic(self) -> bool:
        """
        Creates, recreates or leaves alone the control topic, as `topic_policy` says.

        The consumer settings the admin client also understands, such as the security
        settings, are passed on to it. A failure is logged rather than raised, and
        `run` applies the policy again before the consumer starts.

        Returns:
            bool: True when the topic could not be created.
        """
        try:
            apply_topic_policies(
                KafkaAdminConnector(
                    bootstrap_servers=self.bootstrap_servers,
                    **admin_settings(self.kwargs),
                ),
                {self.topic: self.topic_policy},
            )
        except Exception as e:
            logger.warning(f"Could not create the topic {self.topic}: {e}")
            return True
        return False

    async def _deserialize(self, deserializer: Any, topic: str, value: Any) -> Any:
        """Returns the decoded message, waiting while the schema registry is down.

        It runs the deserializer in a worker thread, except the one for plain JSON,
        which asks no registry. A temporary registry error (a
        5xx answer, a throttled call, a timeout or a lost connection) keeps the
        message: the consumer has already moved past it, so it is decoded again after
        a longer wait, and the messages after it wait for it, in order.

        Args:
            deserializer: The topic's deserializer.
            topic: The topic the message came from.
            value: The message's bytes.

        Returns:
            Any: What the deserializer returns.

        Raises:
            Exception: A deserializer's error that is not temporary.
        """
        if type(deserializer) is JsonDeserializer:
            # It asks no registry, so it needs no thread
            return deserializer.deserialize(topic, value)
        delay = FIRST_DELAY
        while True:
            try:
                return await run_in_daemon_thread(
                    deserializer.deserialize, topic, value
                )
            except Exception as error:
                if not is_temporary(error):
                    raise
                logger.warning(
                    "Kafka Ingress could not reach the schema registry: %s. "
                    "Trying the message again in %ss.",
                    error,
                    delay,
                )
                await asyncio.sleep(delay)
                delay = next_delay(delay)

    @staticmethod
    async def _note_places(consumer: Any, read_to: Dict[Any, int]) -> None:
        """Notes the offset of the next message of each partition."""
        with contextlib.suppress(Exception):
            for partition in consumer.assignment():
                place = consumer.position(partition)
                read_to[partition] = await asyncio.wait_for(place, 1.0)

    async def _wait_for_room(self, ingress_queue: queue.Queue, consumer: Any) -> None:
        """Waits until fewer messages wait for the simulation.

        A consumer of a group that reads nothing for `max_poll_interval_ms` leaves the
        group, and its messages are read again. So it reads now and then, from
        partitions that are paused, which give nothing.
        """
        limit = self.kwargs.get("max_poll_interval_ms", 300_000) / 1000
        every = min(30.0, limit / 3)
        read = time.monotonic()
        while ingress_queue.qsize() >= _MOST_WAITING:
            await asyncio.sleep(0.05)
            if time.monotonic() - read < every:
                continue
            paused = consumer.assignment()
            consumer.pause(*paused)
            try:
                found = await consumer.getmany(timeout_ms=0)
                for partition, messages in found.items():
                    # A partition that came to this consumer at this moment
                    consumer.seek(partition, messages[0].offset)
            except Exception as error:
                # The message in hand waits on. An error that stays is met again by the
                # next read of `run`
                logger.warning(f"Kafka Ingress could not poll while it waits: {error}")
            finally:
                consumer.resume(*(paused & consumer.assignment()))
            read = time.monotonic()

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
