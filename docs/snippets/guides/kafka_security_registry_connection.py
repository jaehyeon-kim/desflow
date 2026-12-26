"""The Kafka connection with a secured schema registry, of the Connect to Secure Kafka page.

`registry_egress()` needs avro_and_pydantic_models.py of Avro and Schema Registry beside this
file, and the registry variables of kafka_security_registry.yaml.
"""

# --8<-- [start:registry]
import os
import ssl

from avro_and_pydantic_models import PredictionRecord

from desflow import KafkaEgress
from desflow.connectors.egress.kafka import ConfluentAvroSerializer


def registry_egress() -> KafkaEgress:
    """The egress of the Avro shop, with a serializer for a secured registry."""
    serializer = ConfluentAvroSerializer(
        registry_url=os.environ["SCHEMA_REGISTRY_URL"],
        schema_str=PredictionRecord.avro_schema(),
        auth=(os.environ["REGISTRY_USER"], os.environ["REGISTRY_PASSWORD"]),
        # True, False, a CA file or directory, or an ssl.SSLContext
        verify=ssl.create_default_context(cafile=os.environ["REGISTRY_CA_FILE"]),
        # A client certificate file and its key file
        cert=(os.environ["REGISTRY_CERT_FILE"], os.environ["REGISTRY_KEY_FILE"]),
        headers={"X-Team": "shop"},  # added to every request
        proxy="http://proxy.example.com:3128",
        timeout=30,  # seconds for each step of a request
        max_retries=5,
    )
    return KafkaEgress(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        topics={"ml-predictions": {"serializer": serializer}},
    )


# --8<-- [end:registry]
