"""A log in cloud storage, or in the source that a YAML file describes."""

import gc
import gzip
import json
from datetime import datetime, time, timedelta
from decimal import Decimal
from ipaddress import ip_address
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace
from uuid import UUID

import pytest
import yaml
from typer.testing import CliRunner

from desflow.cli import app
from desflow.connectors._kafka_log import build_deserializer
from desflow.mining import Columns, read_log, sources
from desflow.mining.samples import write_payload
from tests.unit.mining.mining_objects import SMALL_EVENTS, SMALL_OBJECTS, write_json
from tests.unit.mining.mining_orders import COLUMNS, as_lines, blueprint, order_rows

pa = pytest.importorskip("pyarrow")
fs = pytest.importorskip("pyarrow.fs")


@pytest.fixture
def describe(tmp_path):
    """Writes a description, and gives its path."""

    def written(**content):
        path = tmp_path / "orders-source.yaml"
        path.write_text(yaml.safe_dump(content))
        return path

    return written


@pytest.fixture
def parquet(tmp_path):
    import pyarrow.parquet as pq

    pq.write_table(pa.Table.from_pylist(order_rows()), tmp_path / "orders.parquet")
    return tmp_path / "orders.parquet"


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    """A folder that stands for the bucket of every URL."""
    folder = tmp_path / "bucket"
    folder.mkdir()
    store = fs.SubTreeFileSystem(str(folder), fs.LocalFileSystem())

    def from_uri(url):
        if "locked" in url:
            raise OSError(f"access denied for {url}")
        return store, sources.urlsplit(url).path.lstrip("/")

    fake = SimpleNamespace(
        FileSystem=SimpleNamespace(from_uri=from_uri),
        FileSelector=fs.FileSelector,
        FileType=fs.FileType,
    )
    monkeypatch.setattr(sources, "_filesystems", lambda: fake)
    return folder


def test_a_file_in_cloud_storage_gives_the_log_of_the_file(bucket, parquet):
    named = Columns(**COLUMNS)
    (bucket / "orders.parquet").write_bytes(parquet.read_bytes())
    expected = read_log(parquet, named)
    assert read_log("s3://shop/orders.parquet", named) == expected
    # A folder, and a file that PyArrow would unpack on its own
    (bucket / "run").mkdir()
    (bucket / "run" / "a.parquet").write_bytes(parquet.read_bytes())
    (bucket / "run" / "notes.txt").write_text("not a log")
    assert read_log("gs://shop/run/", named).activities == expected.activities
    trace = (
        '<log><trace><string key="concept:name" value="1"/><event>'
        '<string key="concept:name" value="Pick"/>'
        '<date key="time:timestamp" value="2026-03-02T09:00:00Z"/>'
        "</event></trace></log>"
    )
    (bucket / "log.xes.gz").write_bytes(gzip.compress(trace.encode()))
    assert read_log("abfs://shop/log.xes.gz").activities[0].name == "Pick"


def test_an_error_names_the_url_without_its_keys(bucket):
    (bucket / "log.csv").write_text("a,b\n1,2\n")
    url = (
        "s3://key7:s3cr%2Fet@shop/{}?endpoint_override=127.0.0.1:8333&session_token=t0k"
    )
    for name, message in [
        ("log.csv", "s3://shop/log.csv has no column case_id"),
        ("gone.csv", "there is no file or folder s3://shop/gone.csv"),
        ("locked.csv", "s3://shop/locked.csv could not be read: access denied for"),
    ]:
        with pytest.raises(ValueError, match=message) as refused:
            read_log(url.format(name))
        text = str(refused.value)
        assert not any(each in text for each in ("key7", "s3cr", "t0k", "desflow-log"))


@pytest.mark.parametrize("raw", [True, False])
def test_a_secret_key_with_a_slash_is_read_and_not_shown(bucket, describe, raw):
    (bucket / "log.csv").write_text("a,b\n1,2\n")
    secret = "s3c/r3t+x" if raw else "s3c%2Fr3t+x"
    for name in ("log.csv", "gone.csv", "locked.csv"):
        url = f"s3://key7:{secret}@shop/{name}"
        for given in (url, describe(type="Storage", path=url)):
            with pytest.raises(ValueError, match=f"s3://shop/{name}") as refused:
                read_log(given)
            text = str(refused.value)
            assert not any(each in text for each in ("key7", "s3c", "r3t"))
    assert sources.file_name(f"s3://key7:{secret}@shop") == "log"


def test_a_column_of_any_type_is_a_field():
    given = {
        "wait": timedelta(minutes=2),
        "opens": time(9, 30),
        "address": ip_address("10.0.0.1"),
        "price": Decimal("1.5"),
        "number": Decimal("20261225000000001"),
        "raw": b"\xff\x00",
        "text": b"abc",
        "tags": (UUID(int=1), None),
        "more": {"at": time(1)},
    }
    assert sources.plain_value(given) == {
        "wait": 120,
        "opens": "09:30:00",
        "number": 20261225000000001,
        "address": "10.0.0.1",
        "price": 1.5,
        "raw": "ff00",
        "text": "abc",
        "tags": [str(UUID(int=1)), None],
        "more": {"at": "01:00:00"},
    }


def test_a_parquet_log_with_times_and_intervals(tmp_path):
    import pyarrow.parquet as pq

    more = [
        {**row, "opens": time(9, n % 60), "took": timedelta(seconds=n)}
        for n, row in enumerate(order_rows())
    ]
    pq.write_table(pa.Table.from_pylist(more), tmp_path / "log.parquet")
    found = blueprint(read_log(tmp_path / "log.parquet", Columns(**COLUMNS)))
    assert "opens" in found and "took" in found


def test_a_time_without_end_in_postgresql_is_named(describe, monkeypatch):
    from desflow.core import replay

    row = {"case_id": "1", "activity": "Pick", "end_time": datetime.max}
    monkeypatch.setattr(replay, "read_query_rows", lambda *_: [row])
    with pytest.raises(ValueError, match="row 1: 'infinity' is not an ISO 8601 time"):
        read_log(describe(type="Postgres", dsn="d", query="q"))


def test_a_description_of_a_file_in_storage(describe, parquet):
    path = describe(
        type="Storage",
        path="orders.parquet",
        filesystem={"type": "local"},
        columns=COLUMNS,
    )
    assert read_log(path) == read_log(parquet, Columns(**COLUMNS))
    # What the caller names wins
    assert read_log(path, Columns(resource="step")).activities[0].resource == "Pick"


def test_the_name_of_a_copy_is_never_a_path_of_windows():
    # A path with a drive replaces the folder it is joined to, so a copy would be
    # written over the log itself
    log = r"C:\logs\orders.csv"
    assert PureWindowsPath("D:/copies") / log == PureWindowsPath(log)
    copy = PureWindowsPath("D:/copies") / sources._copy_name(log)
    assert copy.parent == PureWindowsPath("D:/copies") and copy.suffix == ".csv"


def test_a_log_that_a_description_names_is_left_as_it_was(describe, parquet):
    before = parquet.read_bytes()
    filesystem = {"type": "local"}
    for given in ("orders.parquet", str(parquet)):
        read_log(
            describe(type="Storage", path=given, filesystem=filesystem, columns=COLUMNS)
        )
        assert parquet.read_bytes() == before


def test_an_iceberg_table_gives_the_blueprint_of_the_file(describe, parquet, tmp_path):
    catalog_of = pytest.importorskip("pyiceberg.catalog").load_catalog
    catalog = {
        "type": "sql",
        "uri": f"sqlite:///{tmp_path}/catalog.db",
        "warehouse": f"file://{tmp_path}/warehouse",
    }
    made = catalog_of("default", **catalog)
    made.create_namespace("shop")
    rows = pa.Table.from_pylist(order_rows())
    made.create_table("shop.steps", schema=rows.schema).append(rows)
    source = {"type": "Iceberg", "table": "shop.steps", "columns": COLUMNS}
    log = read_log(describe(**source, catalog=catalog))
    assert blueprint(log) == blueprint(read_log(parquet, Columns(**COLUMNS)))
    fewer = read_log(describe(**source, catalog=catalog, filter="step == 'Pick'"))
    assert {each.name for each in fewer.activities} == {"Pick"}
    for changed, message in [
        ({"table": "shop.gone"}, "table shop.gone could not be read: NoSuchTableError"),
        ({"filter": "step = = 1"}, "table shop.steps could not be read"),
        ({"catalog": "x"}, "catalog is a mapping"),
    ]:
        with pytest.raises(ValueError, match=message):
            read_log(describe(**{**source, "catalog": catalog, **changed}))


def test_messages_of_kafka_give_the_blueprint_of_the_lines(
    describe, tmp_path, monkeypatch
):
    reader = pytest.importorskip("desflow.connectors._kafka_log")
    text = as_lines(order_rows())
    (tmp_path / "orders.jsonl").write_text(text)
    values = [json.loads(line) for line in text.splitlines()]
    given = {}

    def read_topic(**settings):
        given.update(settings)
        return [reader.Message(f"offset {n}", each) for n, each in enumerate(values)]

    monkeypatch.setattr(reader, "read_topic", read_topic)
    path = describe(
        type="Kafka",
        topic="steps",
        bootstrap_servers="127.0.0.1:9092",
        ssl={"cafile": "ca.pem"},
        columns=COLUMNS,
    )
    expected = read_log(tmp_path / "orders.jsonl", Columns(**COLUMNS))
    assert blueprint(read_log(path)) == blueprint(expected)
    assert given["topic"] == "steps"
    assert given["ssl"] == {"cafile": str(tmp_path / "ca.pem")}
    values.append([1])
    with pytest.raises(ValueError, match="offset 120 is not a JSON object"):
        read_log(path)


@pytest.mark.parametrize(
    "config, message",
    [
        ({"config": {"group_id": "g"}}, "config takes no group_id"),
        ({"config": {"bootstrap.servers": "b"}}, "config takes no bootstrap.servers"),
        ({"deserializer": {"type": "avro"}}, "'avro' is not one of confluent_avro"),
        ({"deserializer": {"type": "glue_avro"}}, "glue_avro needs registry_name"),
        (
            {"deserializer": {"type": "glue_avro", "registry_url": "u"}},
            "unknown key.s. registry_url; the keys are boto3, registry_name, type",
        ),
    ],
)
def test_wrong_settings_of_kafka_are_refused_before_it_is_read(
    describe, config, message
):
    pytest.importorskip("aiokafka")
    source = {"type": "Kafka", "topic": "t", "bootstrap_servers": "127.0.0.1:1"}
    with pytest.raises(ValueError, match=message):
        read_log(describe(**source, **config))


@pytest.mark.parametrize(
    "config, message",
    [
        ({"request_timeout_ms": "abc"}, "topic t could not be read: TypeError"),
        ({}, "topic t could not be read: "),
    ],
)
def test_a_read_that_fails_says_so_once(describe, config, message, caplog, capfd):
    pytest.importorskip("aiokafka")
    source = {"type": "Kafka", "topic": "t", "bootstrap_servers": "127.0.0.1:1"}
    with pytest.raises(ValueError, match=message):
        read_log(describe(**source, config=config))
    gc.collect()  # a consumer that is left open says so when it is deleted
    printed = capfd.readouterr()
    assert "127.0.0.1" not in caplog.text + printed.out + printed.err
    assert "Unclosed" not in caplog.text


def test_a_message_that_is_not_text_gets_the_hint(monkeypatch):
    reader = pytest.importorskip("desflow.connectors._kafka_log")
    given = {}

    def records(make):
        make().close()
        return [SimpleNamespace(value=b"\x00\xff", partition=0, offset=7)]

    async def read(topic, settings):
        return []

    def noted(topic, settings):
        given.update(settings)
        return read(topic, settings)

    monkeypatch.setattr(reader, "run_apart", records)
    monkeypatch.setattr(reader, "_read", noted)
    with pytest.raises(ValueError, match="offset 7 of topic t is not JSON.*Give a des"):
        reader.read_topic("t", "b")
    # What an aborted transaction wrote is not read, unless the config says so
    assert given["isolation_level"] == "read_committed"
    with pytest.raises(ValueError):
        reader.read_topic("t", "b", config={"isolation_level": "read_uncommitted"})
    assert given["isolation_level"] == "read_uncommitted"


def test_each_type_of_deserializer_is_built():
    pytest.importorskip("aiokafka")
    pytest.importorskip("boto3")
    pytest.importorskip("jsonschema")
    from desflow.connectors import _kafka_log as reader

    url = {"registry_url": "http://127.0.0.1:1", "auth": ["user", "pass"]}
    glue = {"registry_name": "r", "boto3": {"region_name": "us-east-1"}}
    for kind, made in {
        "confluent_avro": "ConfluentAvroDeserializer",
        "confluent_json_schema": "ConfluentJsonSchemaDeserializer",
        "glue_avro": "GlueAvroDeserializer",
        "glue_json_schema": "GlueJsonSchemaDeserializer",
    }.items():
        spec = {"type": kind, **(glue if kind.startswith("glue") else url)}
        assert type(reader.build_deserializer(spec)).__name__ == made
    assert reader.build_deserializer(None).deserialize("t", b'{"a": 1}') == {"a": 1}


@pytest.mark.parametrize(
    "text, message",
    [
        ("type: MySQL\n", "yaml:1: a file that describes a log has a type"),
        ("simulation: {sim_id: S}\n", "one of Storage, Postgres, Iceberg, Kafka"),
        ("type: Postgres\nquery: q\n", "Postgres needs dsn"),
        ("type: Postgres\ndsn: d\nquery: q\ntopic: t\n", "yaml:4: Postgres takes no t"),
        ("type: Storage\npath: orders.csv\n", "path is a URL such as s3://bucket/ord"),
        ("type: Kafka\ncolumns: {when: at}\n", "yaml:2: columns gives the name of a"),
        ("type: Kafka\ntopic: ${NO_SUCH_NAME}\n", "yaml:2: environment variable NO_S"),
        ("type: [\n", "yaml:"),
    ],
)
def test_a_wrong_description_names_the_line(tmp_path, text, message):
    (tmp_path / "source.yaml").write_text(text)
    with pytest.raises(ValueError, match=message):
        read_log(tmp_path / "source.yaml")


def test_no_message_shows_a_resolved_value(tmp_path, monkeypatch, parquet):
    monkeypatch.setenv("SHOP_SECRET", "hunter/2")
    monkeypatch.setenv("SHOP_HOST", "127.0.0.1:1")
    for text in (
        "type: Postgres\nquery: q\ndsn: postgresql://ann:${SHOP_SECRET}@${SHOP_HOST}/shop\n",
        "type: Iceberg\ntable: ${SHOP_SECRET}.t\n"
        "catalog: {type: sql, uri: 'sqlite:////no/${SHOP_SECRET}/${SHOP_HOST}'}\n",
        # One that is written into the file, under a key that says what it is
        "type: Storage\npath: hunter/2.csv\n"
        "filesystem: {type: local, secret_key: hunter/2}\n",
    ):
        (tmp_path / "source.yaml").write_text(text)
        with pytest.raises(ValueError) as refused:
            read_log(tmp_path / "source.yaml")
        shown = str(refused.value)
        assert "hunter" not in shown and "127.0.0.1:1" not in shown, shown


def test_payload_reads_the_same_sources(describe, bucket, tmp_path):
    lines = "".join(f'{{"sku": "a{n % 3}", "qty": {n % 5}}}\n' for n in range(200))
    (bucket / "items.jsonl").write_text(lines)
    (tmp_path / "items.jsonl").write_text(lines)
    expected = write_payload(tmp_path / "items.jsonl")
    assert write_payload("s3://shop/items.jsonl") == expected


def test_the_commands_take_a_url_and_a_description(
    describe, bucket, parquet, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    (bucket / "orders.parquet").write_bytes(parquet.read_bytes())
    options = [
        text for name, column in COLUMNS.items() for text in (f"--{name}", column)
    ]

    def run(*arguments):
        result = CliRunner().invoke(app, list(arguments))
        assert result.exit_code == 0, result.output
        return result.output

    url = "s3://key7:s3cret@shop/orders.parquet?region=x"
    printed = run("discover", url, *options, "--out", "a.yaml", "--no-run")
    written = (tmp_path / "a.yaml").read_text()
    assert "from orders.parquet" in written
    assert "s3cret" not in printed + written
    same = json.loads(run("compare", url, str(parquet), *options, "--json"))
    distances = [each["distance"] for each in same["measures"]]
    assert distances and not any(distances)
    refused = CliRunner().invoke(app, ["discover", "gone.csv"])
    assert refused.exit_code == 2 and "gone.csv" in refused.output
    refused = CliRunner().invoke(app, ["payload", "s3://shop/gone.jsonl"])
    assert refused.exit_code == 2 and "s3://shop/gone.jsonl" in refused.output


def _as_xes(rows):
    """The rows as XES, with an event for the start and one for the end of each step."""
    traces = {}
    for row in rows:
        for step, at in (("start", row["begun"]), ("complete", row["ended"])):
            traces.setdefault(row["order_id"], []).append(
                f'<event><string key="concept:name" value="{row["step"]}"/>'
                f'<string key="lifecycle:transition" value="{step}"/>'
                f'<string key="org:resource" value="{row["who"]}"/>'
                f'<date key="time:timestamp" value="{at.isoformat()}"/></event>'
            )
    return "".join(
        [
            "<log>",
            *(
                f'<trace><string key="concept:name" value="{case}"/>{"".join(events)}'
                "</trace>"
                for case, events in traces.items()
            ),
            "</log>",
        ]
    )


@pytest.mark.parametrize(
    "source",
    ["csv", "jsonl", "xes", "url", "Storage", "Postgres", "Iceberg", "Kafka"],
)
def test_fit_writes_one_blueprint_from_every_source(
    source, describe, request, parquet, tmp_path, monkeypatch
):
    pytest.importorskip("scipy")
    names = {**COLUMNS, "activity-column": COLUMNS["activity"]}
    del names["activity"]
    options = [text for name, column in names.items() for text in (f"--{name}", column)]

    def fitted(log, *arguments):
        out = tmp_path / "fitted.yaml"
        result = CliRunner().invoke(
            app,
            ["fit", str(log), "--activity", "Pick", "--no-run", "--force"]
            + ["--out", str(out), *arguments],
        )
        assert result.exit_code == 0, result.output
        # The first line names the source
        return out.read_text(encoding="utf-8").split("\n", 1)[1]

    rows = order_rows()
    expected = fitted(parquet, *options)
    if source == "csv":
        head = ",".join(rows[0])
        lines = [",".join(map(str, row.values())) for row in rows]
        given = tmp_path / "log.csv"
        given.write_text("\n".join([head, *lines]), encoding="utf-8")
    elif source == "jsonl":
        given = tmp_path / "log.jsonl"
        given.write_text(as_lines(rows), encoding="utf-8")
    elif source == "xes":
        given = tmp_path / "log.xes"
        given.write_text(_as_xes(rows), encoding="utf-8")
        options = []
    elif source == "url":
        bucket = request.getfixturevalue("bucket")
        (bucket / "orders.parquet").write_bytes(parquet.read_bytes())
        given = "s3://shop/orders.parquet"
    elif source == "Storage":
        given = describe(
            type=source, path="orders.parquet", filesystem={"type": "local"}
        )
    else:
        read = {"Postgres": "dsn", "Iceberg": "catalog", "Kafka": "topic"}
        monkeypatch.setitem(
            sources._READERS,
            source,
            lambda content, _: [
                (f"row {n}", row)
                for n, row in enumerate(rows)
                if content[read[source]]  # the description was read
            ],
        )
        given = describe(
            type=source,
            **{
                "Postgres": {"dsn": "d", "query": "q"},
                "Iceberg": {"table": "shop.steps", "catalog": {"type": "sql"}},
                "Kafka": {"topic": "steps", "bootstrap_servers": "127.0.0.1:1"},
            }[source],
        )
    assert fitted(given, *options) == expected


def test_fit_says_that_an_object_log_has_no_start(tmp_path):
    write_json(tmp_path / "log.jsonocel", SMALL_OBJECTS, SMALL_EVENTS)
    result = CliRunner().invoke(
        app,
        ["fit", str(tmp_path / "log.jsonocel"), "--object", "order"]
        + ["--activity", "Receive"],
    )
    printed = " ".join(result.output.split())
    assert result.exit_code == 2 and "start of Receive is missing" in printed
    assert "as an OCEL log does, desflow discover estimates" in printed


def test_compare_takes_an_object_log_that_a_description_names(describe, tmp_path):
    write_json(tmp_path / "log.jsonocel", SMALL_OBJECTS, SMALL_EVENTS)
    described = describe(
        type="Storage", path="log.jsonocel", filesystem={"type": "local"}
    )
    for logs in ([described, tmp_path / "log.jsonocel"], [described, described]):
        result = CliRunner().invoke(
            app, ["compare", *map(str, logs), "--object", "order", "--fields", "none"]
        )
        assert result.exit_code == 0, result.output


@pytest.mark.parametrize("kind", ["Postgres", "Iceberg", "Kafka", "Storage"])
def test_the_descriptions_on_the_docs_page_are_accepted(kind, monkeypatch, tmp_path):
    for name in ("SHOP_DSN", "STORE_KEY", "STORE_SECRET"):
        monkeypatch.setenv(name, "x")
    given = {}

    def reads(content, source):
        given.update(content)
        return []

    def stored(content, path, folder, hidden):
        given.update(content)
        return tmp_path

    monkeypatch.setattr(sources, "_READERS", dict.fromkeys(sources._READERS, reads))
    monkeypatch.setattr(sources, "_stored", stored)
    guides = Path(__file__).parents[3] / "docs/snippets/guides"
    with sources.opened(guides / f"log_{kind.lower()}.yaml"):
        needed, others = sources._KEYS[kind]
        assert needed <= set(given) <= needed | others
    if kind == "Kafka":
        assert build_deserializer(given["deserializer"]) is not None


def test_two_reads_of_kafka_at_once_give_its_log_level_back():
    import logging

    from desflow.connectors import _kafka_log

    log = logging.getLogger("aiokafka")
    before = log.level
    first, second = _kafka_log._quiet(), _kafka_log._quiet()
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert log.level > logging.CRITICAL
    second.__exit__(None, None, None)
    assert log.level == before
