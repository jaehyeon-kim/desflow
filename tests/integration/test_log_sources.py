"""`read_log` on PostgreSQL, Kafka and an S3 store gives the log of the file."""

import asyncio
import json
import uuid

import asyncpg
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
import yaml
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from desflow.mining import Columns, read_log
from tests.unit.mining.mining_orders import COLUMNS, as_lines, blueprint, order_rows

pytestmark = pytest.mark.integration


def _describe(tmp_path, **content):
    path = tmp_path / "source.yaml"
    path.write_text(yaml.safe_dump(content))
    return path


@pytest.mark.services
def test_a_query_of_postgres_gives_the_blueprint_of_the_file(
    postgres_container, tmp_path, monkeypatch
):
    table = f"steps_{uuid.uuid4().hex[:8]}"
    rows = [{**row, "extra": json.dumps({"tier": "gold"})} for row in order_rows()]

    async def write():
        connection = await asyncpg.connect(postgres_container)
        try:
            await connection.execute(
                f"CREATE TABLE {table} (order_id text, step text, begun timestamptz, "
                "ended timestamptz, who text, amount numeric, extra jsonb)"
            )
            await connection.executemany(
                f"INSERT INTO {table} VALUES ($1, $2, $3, $4, $5, $6, $7)",
                [tuple(row.values()) for row in rows],
            )
        finally:
            await connection.close()

    async def drop():
        connection = await asyncpg.connect(postgres_container)
        await connection.execute(f"DROP TABLE {table}")
        await connection.close()

    asyncio.run(write())
    monkeypatch.setenv("LOG_DSN", postgres_container)
    source = {"type": "Postgres", "dsn": "${LOG_DSN}", "columns": COLUMNS}
    try:
        path = _describe(tmp_path, **source, query=f"select * from {table}")
        found = blueprint(read_log(path))
    finally:
        asyncio.run(drop())
    parsed = [{**row, "extra": {"tier": "gold"}} for row in rows]
    pq.write_table(pa.Table.from_pylist(parsed), tmp_path / "orders.parquet")
    assert found == blueprint(read_log(tmp_path / "orders.parquet", Columns(**COLUMNS)))
    with pytest.raises(ValueError, match="does not exist") as refused:
        read_log(path)
    assert postgres_container not in str(refused.value)


@pytest.mark.services
def test_a_topic_of_kafka_is_read_to_its_end_and_left_as_it_was(
    kafka_container, tmp_path
):
    topic, empty = (f"steps-{uuid.uuid4().hex[:8]}" for _ in range(2))
    text = as_lines(order_rows())

    async def groups_and_topics():
        admin = AIOKafkaAdminClient(bootstrap_servers=kafka_container)
        await admin.start()
        try:
            return await admin.list_consumer_groups(), set(await admin.list_topics())
        finally:
            await admin.close()

    async def write():
        admin = AIOKafkaAdminClient(bootstrap_servers=kafka_container)
        await admin.start()
        await admin.create_topics([NewTopic(topic, 3, 1), NewTopic(empty, 1, 1)])
        await admin.close()
        async with AIOKafkaProducer(bootstrap_servers=kafka_container) as producer:
            for line in text.splitlines():
                key = json.loads(line)["order_id"].encode()
                await producer.send_and_wait(topic, line.encode(), key=key)
            await producer.send_and_wait(topic, None, key=b"o1")

    asyncio.run(write())
    before = asyncio.run(groups_and_topics())
    source = {"bootstrap_servers": kafka_container, "columns": COLUMNS}
    path = _describe(tmp_path, type="Kafka", topic=topic, **source)
    (tmp_path / "orders.jsonl").write_text(text)
    expected = read_log(tmp_path / "orders.jsonl", Columns(**COLUMNS))
    log = read_log(path)
    assert log.activities == expected.activities
    assert blueprint(log) == blueprint(expected)
    for name, message in [
        (empty, "has no messages"),
        ("no-such-topic", "there is no topic no-such-topic"),
    ]:
        with pytest.raises(ValueError, match=message):
            read_log(_describe(tmp_path, type="Kafka", topic=name, **source))
    assert asyncio.run(groups_and_topics()) == before


@pytest.mark.services
def test_a_broker_that_does_not_answer_is_named(tmp_path):
    path = _describe(
        tmp_path, type="Kafka", topic="steps", bootstrap_servers="127.0.0.1:1"
    )
    with pytest.raises(ValueError, match="topic steps could not be read"):
        read_log(path)


@pytest.mark.storage
def test_a_url_and_a_description_read_an_s3_store(seaweedfs, tmp_path, monkeypatch):
    host = seaweedfs["endpoint"].removeprefix("http://")
    settings = {
        "type": "s3",
        "endpoint_override": seaweedfs["endpoint"],
        "region": seaweedfs["region"],
    }
    store = pafs.S3FileSystem(
        endpoint_override=host,
        scheme="http",
        access_key=seaweedfs["access_key"],
        secret_key=seaweedfs["secret_key"],
        region=seaweedfs["region"],
        allow_bucket_creation=True,
    )
    store.create_dir("desflow-logs")
    table = pa.Table.from_pylist(order_rows())
    pq.write_table(table, "desflow-logs/orders.parquet", filesystem=store)
    pq.write_table(table, tmp_path / "orders.parquet")
    named = Columns(**COLUMNS)
    expected = blueprint(read_log(tmp_path / "orders.parquet", named))

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", seaweedfs["access_key"])
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", seaweedfs["secret_key"])
    options = f"?endpoint_override={host}&scheme=http&region={seaweedfs['region']}"
    url = "s3://desflow-logs/{}" + options
    assert blueprint(read_log(url.format("orders.parquet"), named)) == expected
    with pytest.raises(ValueError, match="there is no file or folder s3://desflow-l"):
        read_log(url.format("gone.parquet"), named)

    path = _describe(
        tmp_path,
        type="Storage",
        path="s3://desflow-logs/orders.parquet",
        filesystem=settings,
        columns=COLUMNS,
    )
    assert blueprint(read_log(path)) == expected
