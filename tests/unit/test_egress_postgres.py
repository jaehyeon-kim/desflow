import asyncio
import contextlib
import logging
import queue
from unittest.mock import AsyncMock, MagicMock, patch
import asyncpg
import pytest
from desflow.connectors.egress.postgres import PostgresEgress


@pytest.fixture
def mock_pool():
    pool = MagicMock()
    conn = AsyncMock()
    acquire_ctx = AsyncMock()
    acquire_ctx.__aenter__.return_value = conn
    pool.acquire.return_value = acquire_ctx
    pool.close = AsyncMock()
    # The schemas of the default `search_path`
    conn.fetchrow.return_value = {"table_schema": "public", "bare_schema": "public"}
    return pool, conn


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_postgres_egress_run(mock_create_pool, mock_pool, run_until):
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "id"}, {"column_name": "value"}]
    egress = PostgresEgress("postgresql://user:password@localhost/db", "test_table")
    egress_queue = queue.Queue()
    batch = [
        {"value": {"__table__": "test_table", "id": 1, "value": "a"}},
        {"value": {"__table__": "other_table", "id": 2, "value": "b"}},
        {"value": {"id": 3, "value": "c"}},
    ]
    egress_queue.put(batch)
    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.called and egress_queue.empty(),
    )
    mock_create_pool.assert_called_once()
    assert conn.executemany.call_count == 1
    call_args = conn.executemany.call_args[0]
    query, values = call_args[0], call_args[1]
    assert "INSERT INTO test_table" in query
    assert "ON CONFLICT DO NOTHING" in query
    assert len(values) == 2
    assert (1, "a") in values
    assert (3, "c") in values


def test_a_table_route_is_compared_as_postgresql_reads_it(caplog):
    """`Orders` and `public.orders` are the sink's table `orders`. A name that no
    PostgresEgress of the process writes is warned about once, and a name another
    entry writes is not. The sinks it looks at are the running ones, so a sink of an
    earlier model that is still referenced does not count."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="orders")
    other = PostgresEgress("postgresql://u:p@localhost/db", table_name="Items")
    earlier = PostgresEgress("postgresql://u:p@localhost/db", table_name="audit")
    # Both have connected and read their schemas, `public` here
    sink._resolved = other._resolved = True
    PostgresEgress._writers.update({sink, other})

    def rows(route):
        record = {"stream_type": "event", "key": "k", "value": {"__table__": route}}
        return sink._rows([record])

    assert [len(rows(route)) for route in ("orders", "Orders", "public.orders")] == [
        1
    ] * 3
    assert rows("ordrs_misspelt") == [] and rows("ordrs_misspelt") == []
    assert rows("items") == []
    assert rows("audit") == []

    warnings = [r.message for r in caplog.records if "skips records" in r.message]
    assert len(warnings) == 2
    assert "'ordrs_misspelt'" in warnings[0]
    assert "'audit'" in warnings[1]
    assert "no running PostgresEgress writes" in warnings[0]
    assert other.table_name == "Items"
    assert earlier.table_name == "audit"
    PostgresEgress._writers.difference_update({sink, other})


def test_a_route_to_a_sink_still_starting_is_not_warned_about(caplog):
    """A sink reads its schema when it connects, so until then it cannot say whether
    it writes `cdc.products`. A record routed there while it starts is not reported as
    unrouted; once every sink has read its schema, a name that none writes is."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="cdc.users")
    products = PostgresEgress(
        "postgresql://u:p@localhost/db", table_name="cdc.products"
    )
    sink.table_schema = sink.bare_schema = "cdc"
    sink._resolved = True
    PostgresEgress._writers.update({sink, products})

    def route(target):
        record = {"stream_type": "event", "key": "k", "value": {"__table__": target}}
        return sink._rows([record])

    assert route("cdc.products") == []
    assert not [r for r in caplog.records if "skips records" in r.message]

    products.table_schema, products.bare_schema = "cdc", "public"
    products._resolved = True
    assert route("cdc.products") == [] and route("cdc.prodcts") == []
    warnings = [r.message for r in caplog.records if "skips records" in r.message]
    assert len(warnings) == 1 and "'cdc.prodcts'" in warnings[0]
    PostgresEgress._writers.difference_update({sink, products})


def test_a_misspelt_route_seen_only_while_a_sink_starts_is_warned_about_later(caplog):
    """A name that no sink writes, routed only while another sink is still starting,
    is kept and reported once that sink has read its schema, as `_init_pool` does
    after reading it."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="cdc.users")
    products = PostgresEgress(
        "postgresql://u:p@localhost/db", table_name="cdc.products"
    )
    sink.table_schema = sink.bare_schema = "cdc"
    sink._resolved = True
    PostgresEgress._writers.update({sink, products})
    record = {"stream_type": "event", "key": "k", "value": {"__table__": "cdc.prodcts"}}

    assert sink._rows([record]) == []
    assert not [r for r in caplog.records if "skips records" in r.message]

    products.table_schema = products.bare_schema = "cdc"
    products._resolved = True
    for writer in list(PostgresEgress._writers):
        writer._check_unrouted()
    warnings = [r.message for r in caplog.records if "skips records" in r.message]
    assert len(warnings) == 1 and "'cdc.prodcts'" in warnings[0]
    PostgresEgress._writers.difference_update({sink, products})


@pytest.mark.asyncio
async def test_a_kept_route_is_warned_about_when_the_sink_still_starting_ends(caplog):
    """A name kept while another sink was starting is reported when that sink ends
    before it has read its schema, because the sinks left have all read theirs."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="cdc.users")
    products = PostgresEgress(
        "postgresql://u:p@localhost/db", table_name="cdc.products"
    )
    sink.table_schema = sink.bare_schema = "cdc"
    sink._resolved = True
    PostgresEgress._writers.add(sink)

    async def connect(*args, **kwargs):
        record = {
            "stream_type": "event",
            "key": "k",
            "value": {"__table__": "cdc.prodcts"},
        }
        assert sink._rows([record]) == []
        assert not [r for r in caplog.records if "skips records" in r.message]
        raise RuntimeError("stop")

    with patch("desflow.connectors.egress.postgres.connect_with_retry", connect):
        with pytest.raises(RuntimeError):
            await products.run(queue.Queue())
    warnings = [r.message for r in caplog.records if "skips records" in r.message]
    assert len(warnings) == 1 and "'cdc.prodcts'" in warnings[0]
    PostgresEgress._writers.discard(sink)


@pytest.mark.asyncio
async def test_a_sink_run_again_reads_its_schemas_again_before_others_trust_them():
    """A sink that ran before keeps the schemas of that run until it connects again,
    and the database may resolve its table differently now, so it counts as starting
    from the moment it is registered."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="orders")
    sink._resolved = True  # as after an earlier run
    seen = []

    async def connect(*args, **kwargs):
        seen.append((sink in PostgresEgress._writers, sink._resolved))
        raise RuntimeError("stop")

    with patch("desflow.connectors.egress.postgres.connect_with_retry", connect):
        with pytest.raises(RuntimeError):
            await sink.run(queue.Queue())
    assert seen == [(True, False)]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_table_route_is_resolved_through_the_search_path(
    mock_create_pool, mock_pool
):
    """With `search_path` set to `shop, public` and a table `orders` in both schemas,
    `orders` is `shop.orders`, so the sink for `orders` writes a record routed to
    `shop.orders` and skips one routed to `public.orders`. The sink for
    `public.orders` does the opposite."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "id"}]

    def kept(sink):
        routes = ("orders", "shop.orders", "public.orders")
        records = [
            {"stream_type": "event", "key": "k", "value": {"__table__": r, "id": 1}}
            for r in routes
        ]
        return [r for r, record in zip(routes, records) if sink._rows([record])]

    conn.fetchrow.return_value = {"table_schema": "shop", "bare_schema": "shop"}
    unqualified = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    await unqualified._init_pool()
    assert kept(unqualified) == ["orders", "shop.orders"]

    conn.fetchrow.return_value = {"table_schema": "public", "bare_schema": "shop"}
    qualified = PostgresEgress("postgresql://u:p@localhost/db", "public.orders")
    await qualified._init_pool()
    assert kept(qualified) == ["public.orders"]


def test_default_query_skips_conflicts():
    """Without upsert_keys a record whose key exists is skipped, as before."""
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    assert egress._insert_query(["order_id", "status"]) == (
        "INSERT INTO orders (order_id, status) VALUES ($1, $2) ON CONFLICT DO NOTHING"
    )


def test_upsert_keys_given_as_a_string_are_one_column():
    """`upsert_keys: order_id` names one key column, as `primary_key` does."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys="order_id"
    )
    assert egress.upsert_keys == ["order_id"]
    assert "ON CONFLICT (order_id) DO UPDATE" in egress._insert_query(
        ["order_id", "status"]
    )


def test_upsert_query_updates_the_other_columns():
    """With upsert_keys a conflict on the key updates every other column the batch carries."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["order_id"]
    )
    assert egress._insert_query(["order_id", "status", "shipped_at"]) == (
        "INSERT INTO orders (order_id, status, shipped_at) VALUES ($1, $2, $3) "
        "ON CONFLICT (order_id) DO UPDATE SET status = EXCLUDED.status, "
        "shipped_at = EXCLUDED.shipped_at"
    )


def test_upsert_with_only_key_columns_does_nothing_on_conflict():
    """A batch made only of key columns has nothing to update."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "links", upsert_keys=["a", "b"]
    )
    assert egress._insert_query(["a", "b"]).endswith("ON CONFLICT (a, b) DO NOTHING")


def test_upsert_batch_without_the_key_raises():
    """A batch missing a key column cannot be upserted, and says which one."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["order_id"]
    )
    with pytest.raises(ValueError, match="order_id"):
        egress._insert_query(["status"])


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_upsert_key_missing_from_the_table_fails_at_start(
    mock_create_pool, mock_pool
):
    """An upsert key the table does not have stops the writer before any batch."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "id"}, {"column_name": "status"}]
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["order_id"]
    )
    with pytest.raises(ValueError, match="order_id"):
        await egress.run(queue.Queue())


def test_records_with_different_columns_are_written_in_separate_runs():
    """A partial record gets its own statement, so it cannot set another record's columns to NULL."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["order_id"]
    )
    egress.valid_columns = {"order_id", "status", "total"}
    full_1 = {"order_id": 1, "status": "new", "total": 10.0}
    partial = {"order_id": 1, "status": "shipped"}
    full_2 = {"order_id": 2, "status": "new", "total": 5.0, "sim_ts": 1.0}

    runs = egress._column_runs([full_1, partial, full_2])

    assert [keys for keys, _ in runs] == [
        ["order_id", "status", "total"],
        ["order_id", "status"],
        ["order_id", "status", "total"],
    ]
    assert [len(records) for _, records in runs] == [1, 1, 1]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_the_sink_waits_for_a_database_that_is_not_up(
    mock_create_pool, mock_pool, run_until, caplog
):
    """A database that refuses connections at start, or fails while the tables are set
    up, delays the sink, which then writes its batches. A wrong setting still stops it."""
    pool, conn = mock_pool
    mock_create_pool.side_effect = [ConnectionRefusedError("refused"), pool, pool]
    conn.fetch.return_value = [{"column_name": "id"}]
    conn.execute.side_effect = [OSError("lost"), None]
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"orders": {"columns": {"id": "INT"}}},
    )
    batches = queue.Queue()
    batches.put([{"stream_type": "event", "key": "k", "value": {"id": 1}}])

    with patch("desflow.connectors._retry.FIRST_DELAY", 0.01):
        await run_until(egress.run(batches), lambda: conn.executemany.called)

    assert conn.executemany.call_args[0][1] == [(1,)]
    assert mock_create_pool.call_count == 3
    assert "PostgresEgress could not connect: refused" in caplog.text
    assert "PostgresEgress could not connect: lost" in caplog.text
    pool.close.assert_called()


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_payload_field_in_mixed_case_is_written_to_its_column(
    mock_create_pool, mock_pool, run_until
):
    """PostgreSQL folds the unquoted column `OrderId` to `orderid`, so a payload field
    `OrderId` is written to it, and `upsert_keys` in the same spelling are found. A
    time field `CreatedAt` is converted for its column, as `createdat` is."""
    from datetime import datetime, timezone

    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [
        {"column_name": "orderid", "data_type": "integer"},
        {"column_name": "status", "data_type": "text"},
        {"column_name": "createdat", "data_type": "timestamp with time zone"},
    ]
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={
            "orders": {
                "columns": {
                    "OrderId": "INT",
                    "status": "TEXT",
                    "CreatedAt": "TIMESTAMPTZ",
                }
            }
        },
        upsert_keys=["OrderId"],
    )
    batches = queue.Queue()
    batches.put(
        [
            {
                "stream_type": "event",
                "key": "k",
                "value": {
                    "OrderId": 7,
                    "ORDERID": 8,
                    "status": "new",
                    "CreatedAt": "2026-01-01T00:00:10+00:00",
                },
            }
        ]
    )

    await run_until(egress.run(batches), lambda: conn.executemany.called)

    query, values = conn.executemany.call_args[0]
    assert query == (
        "INSERT INTO orders (OrderId, status, CreatedAt) VALUES ($1, $2, $3) "
        "ON CONFLICT (OrderId) DO UPDATE SET status = EXCLUDED.status, "
        "CreatedAt = EXCLUDED.CreatedAt"
    )
    assert values == [(7, "new", datetime(2026, 1, 1, 0, 0, 10, tzinfo=timezone.utc))]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_iso_strings_are_converted_for_time_columns(
    mock_create_pool, mock_pool, run_until
):
    """asyncpg rejects a string for a timestamp column, so the writer converts it."""
    from datetime import date, datetime, timezone

    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [
        {"column_name": "order_id", "data_type": "integer"},
        {"column_name": "timestamp", "data_type": "timestamp without time zone"},
        {"column_name": "placed_at", "data_type": "timestamp with time zone"},
        {"column_name": "order_day", "data_type": "date"},
        {"column_name": "note", "data_type": "text"},
    ]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            {
                "timestamp": "2026-01-01T12:00:00.000",
                "value": {
                    "order_id": 1,
                    "placed_at": "2026-01-01T12:00:00+00:00",
                    "order_day": "2026-01-01",
                    "note": "2026-01-01",
                },
            }
        ]
    )
    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.called and egress_queue.empty(),
    )

    query, values = conn.executemany.call_args[0]
    row = dict(zip(query.split("(")[1].split(")")[0].split(", "), values[0]))
    assert row["timestamp"] == datetime(2026, 1, 1, 12, 0)
    assert row["placed_at"] == datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    assert row["order_day"] == date(2026, 1, 1)
    assert row["note"] == "2026-01-01"


ORDERS = {
    "columns": {"order_id": "INT", "status": "TEXT", "placed_at": "TIMESTAMP"},
    "primary_key": ["order_id"],
}


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_tables_are_created_before_the_columns_are_read(
    mock_create_pool, mock_pool
):
    """Each table in tables is created at start, and then its columns are read."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    order = []
    conn.execute.side_effect = lambda sql: order.append(("execute", sql))
    conn.fetch.side_effect = lambda *a: (
        order.append(("fetch",))
        or [{"column_name": "order_id", "data_type": "integer"}]
    )
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"orders": ORDERS, "items": {"columns": {"item_id": "INT"}}},
        table_name="orders",
    )

    await egress._init_pool()

    assert order == [
        (
            "execute",
            "CREATE TABLE IF NOT EXISTS orders (order_id INT, status TEXT, "
            "placed_at TIMESTAMP, PRIMARY KEY (order_id))",
        ),
        ("execute", "CREATE TABLE IF NOT EXISTS items (item_id INT)"),
        ("fetch",),  # the columns
        ("fetch",),  # those that joined writes may fill
    ]
    assert egress.valid_columns == {"order_id"}


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_table_created_by_another_writer_meanwhile_is_ignored(
    mock_create_pool, mock_pool
):
    """Two writers creating one table at once must not stop either of them."""
    import asyncpg

    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.execute.side_effect = asyncpg.exceptions.UniqueViolationError("pg_type")
    conn.fetch.return_value = [{"column_name": "order_id", "data_type": "integer"}]
    egress = PostgresEgress("postgresql://u:p@localhost/db", tables={"orders": ORDERS})

    await egress._init_pool()

    assert egress.valid_columns == {"order_id"}


def test_table_name_defaults_from_tables():
    """One table in tables is the target; none keeps the old default."""
    one = PostgresEgress("postgresql://u:p@localhost/db", tables={"orders": ORDERS})
    none = PostgresEgress("postgresql://u:p@localhost/db")

    assert one.table_name == "orders"
    assert none.table_name == "simulation_data"


def test_several_tables_need_a_table_name():
    """With several tables the writer cannot guess which one it fills."""
    with pytest.raises(ValueError, match="table_name"):
        PostgresEgress(
            "postgresql://u:p@localhost/db",
            tables={"orders": ORDERS, "items": {"columns": {"item_id": "INT"}}},
        )


def test_primary_key_may_be_one_name():
    """A single key column can be written without a list."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"orders": {"columns": {"order_id": "INT"}, "primary_key": "order_id"}},
    )
    assert egress.tables["orders"] == ({"order_id": "INT"}, ["order_id"])


@pytest.mark.parametrize(
    "spec, message",
    [
        ({"order_id": "INT"}, "needs 'columns'"),
        ({"columns": {}}, "at least one column"),
        ({"columns": {"a": "INT"}, "primary_key": ["b"]}, r"\['b'\]"),
        ({"columns": {"a": "INT"}, "indexes": []}, "unknown key"),
    ],
)
def test_malformed_tables_are_refused_at_construction(spec, message):
    """A mistake in tables fails when the egress is built, not at the first batch."""
    with pytest.raises(ValueError, match=message):
        PostgresEgress("postgresql://u:p@localhost/db", tables={"orders": spec})


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_events_carry_task_fields_and_labels_are_json_rows(
    mock_create_pool, mock_pool, run_until
):
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    columns = ["event_id", "task", "instance", "path", "old", "new", "label"]
    conn.fetch.return_value = [{"column_name": name} for name in columns]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "records")
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            {
                "stream_type": "event",
                "key": "orders-1",
                "task": "pack",
                "instance": 0,
                "value": {},
            },
            # A payload field of the same name wins over the record field
            {
                "stream_type": "event",
                "key": "orders-2",
                "task": "pack",
                "instance": 1,
                "value": {"task": "mine"},
            },
            {
                "stream_type": "label",
                "path": "Shop.service.packing.mean",
                "old": 3.0,
                "new": 5.0,
                "label": {"fault": "slow_packing"},
            },
        ]
    )
    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.call_count == 3 and egress_queue.empty(),
    )
    rows = []
    for call in conn.executemany.call_args_list:
        query, values = call[0]
        names = query.split("(", 1)[1].split(")", 1)[0].split(", ")
        rows.extend(dict(zip(names, row)) for row in values)
    assert rows == [
        {"event_id": "orders-1", "task": "pack", "instance": 0},
        {"task": "mine", "event_id": "orders-2", "instance": 1},
        {
            "path": "Shop.service.packing.mean",
            "old": "3.0",
            "new": "5.0",
            "label": '{"fault":"slow_packing"}',
        },
    ]


def _event(value, key="orders-1"):
    return {"stream_type": "event", "key": key, "sim_ts": 1.0, "value": value}


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_table_policy_create_makes_the_schema_first(mock_create_pool, mock_pool):
    """`create` runs CREATE SCHEMA IF NOT EXISTS for a qualified table name before
    the table, and reads the columns of that schema's table."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "order_id", "data_type": "integer"}]
    conn.fetchval.return_value = None
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={
            "shop.orders": {"columns": {"order_id": "INT"}},
            "plain": {"columns": {"a": "INT"}},
        },
        table_name="shop.orders",
    )

    await egress._init_pool()

    assert [call.args[0] for call in conn.execute.call_args_list] == [
        "CREATE SCHEMA IF NOT EXISTS shop",
        "CREATE TABLE IF NOT EXISTS shop.orders (order_id INT)",
        "CREATE TABLE IF NOT EXISTS plain (a INT)",
    ]
    assert conn.fetch.call_args.args[1:] == ("shop.orders",)
    assert egress.valid_columns == {"order_id"}


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_table_policy_create_leaves_an_existing_schema_alone(
    mock_create_pool, mock_pool
):
    """A schema that already exists is not created again, because CREATE SCHEMA IF
    NOT EXISTS needs the CREATE privilege on the database even then."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "order_id", "data_type": "integer"}]
    conn.fetchval.return_value = 1
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"shop.orders": {"columns": {"order_id": "INT"}}},
    )

    await egress._init_pool()

    assert conn.fetchval.call_args.args[1] == "shop"
    assert [call.args[0] for call in conn.execute.call_args_list] == [
        "CREATE TABLE IF NOT EXISTS shop.orders (order_id INT)"
    ]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_table_policy_drop_and_create_drops_the_table_first(
    mock_create_pool, mock_pool
):
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = []
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"orders": {"columns": {"order_id": "INT"}}},
        table_policy="drop_and_create",
    )

    await egress._init_pool()

    assert [call.args[0] for call in conn.execute.call_args_list] == [
        "DROP TABLE IF EXISTS orders",
        "CREATE TABLE IF NOT EXISTS orders (order_id INT)",
    ]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_table_policy_manual_runs_no_ddl(mock_create_pool, mock_pool):
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "order_id", "data_type": "integer"}]
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db",
        tables={"orders": {"columns": {"order_id": "INT"}}},
        table_policy="manual",
    )

    await egress._init_pool()

    conn.execute.assert_not_called()
    assert egress.valid_columns == {"order_id"}


def test_table_policy_refuses_an_unknown_word():
    with pytest.raises(ValueError, match="table_policy 'sometimes' is not one of"):
        PostgresEgress("postgresql://u:p@localhost/db", table_policy="sometimes")


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_keyed_entry_skips_a_record_without_its_key_columns(
    mock_create_pool, mock_pool, run_until, caplog
):
    """A keyed entry skips an event that has none of its key columns, and logs one
    warning for the batch with the count. The events that have the key are upserted,
    and an event for another table is left to that table's entry without a warning.
    Before 1.0.0 the first such event stopped the batch with a ValueError."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "id"}, {"column_name": "status"}]
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["id"]
    )
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            _event({"__table__": "orders", "id": 1, "status": "new"}),
            _event({"__table__": "orders", "status": "lost"}),
            _event({"status": "also lost"}),
            _event({"__table__": "users", "name": "x"}),
            _event({"id": 2, "status": "new"}),
        ]
    )

    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.called and egress_queue.empty(),
    )

    query, values = conn.executemany.call_args[0]
    assert "ON CONFLICT (id) DO UPDATE" in query
    assert values == [(1, "new"), (2, "new")]
    [warning] = [r for r in caplog.records if "skipped records" in r.getMessage()]
    assert "2 had a null or missing key column of their table" in warning.getMessage()


def test_a_key_column_is_found_in_any_case():
    """PostgreSQL folds `upsert_keys: [OrderId]` and a payload key `orderid` to one
    column, so the record is kept. A null key is skipped. When two keys name the key
    column, the first is the one written, so the first decides."""
    egress = PostgresEgress(
        "postgresql://u:p@localhost/db", "orders", upsert_keys=["OrderId"]
    )

    rows = egress._rows(
        [
            _event({"orderid": 1, "status": "new"}),
            _event({"orderid": None, "status": "lost"}),
            _event({"ORDERID": None, "OrderId": 2, "status": "lost"}),
            _event({"ORDERID": 3, "OrderId": None, "status": "new"}),
        ]
    )

    assert [row["status"] for row in rows] == ["new", "new"]


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_envelope_false_writes_the_value_alone(
    mock_create_pool, mock_pool, run_until, caplog
):
    """With `envelope` off the row is the value: no `sim_ts`, `event_id` or `task`
    columns are added, and a value that is not a mapping, null included, is skipped
    with one warning."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [
        {"column_name": name} for name in ("id", "sim_ts", "event_id", "task")
    ]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress.envelope = False
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            {**_event({"id": 1}), "task": "pack"},
            _event("text"),
            _event(None),
        ]
    )

    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.called and egress_queue.empty(),
    )

    query, values = conn.executemany.call_args[0]
    assert query.startswith("INSERT INTO orders (id) VALUES ($1)")
    assert values == [(1,)]
    assert "2 had a value that is not a mapping" in caplog.text


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_envelope_on_skips_an_event_whose_value_is_not_a_mapping(
    mock_create_pool, mock_pool, run_until, caplog
):
    """With `envelope` on, an event whose value is null is skipped with the same
    warning as with `envelope` off; a telemetry reading, a number, is skipped
    without one."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": name} for name in ("id", "event_id")]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            _event({"id": 1}),
            _event(None, key="orders-2"),
            {"stream_type": "telemetry", "path_id": "p", "sim_ts": 1.0, "value": 3},
        ]
    )

    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.called and egress_queue.empty(),
    )

    query, values = conn.executemany.call_args[0]
    assert values == [(1, "orders-1")]
    assert "skipped records in this flush: 1 had a value that is not a mapping" in (
        caplog.text
    )


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_batch_that_writes_nothing_or_fails_leaves_the_sink_running(
    mock_create_pool, mock_pool, run_until, caplog
):
    """An empty batch, a batch with no row, and a batch with no column of the table
    write nothing; a batch the database refuses is logged. Each leaves the sink
    going on with the next batch, and no write counted as in progress. A telemetry
    reading that is a mapping carries its `path_id`."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": n} for n in ("id", "x", "path_id")]
    conn.executemany.side_effect = [Exception("down"), None]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress_queue = queue.Queue()
    reading = {"stream_type": "telemetry", "path_id": "p", "sim_ts": 1.0}
    for batch in (
        [],
        [{**reading, "value": 3}],
        [_event({"other": 1})],
        [{**reading, "value": {"x": 1}}],
        [_event({"id": 7})],
    ):
        egress_queue.put(batch)

    await run_until(
        egress.run(egress_queue),
        lambda: conn.executemany.call_count == 2,
    )

    first, second = conn.executemany.call_args_list
    assert first[0][0].startswith("INSERT INTO orders (x, path_id)")
    assert first[0][1] == [(1, "p")]
    assert second[0][1] == [(7,)]
    assert "No matching columns for table orders. Skipping." in caplog.text
    assert "Error inserting batch into orders: down" in caplog.text
    assert egress.active_tasks == 0


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_sink_that_cannot_write_at_teardown_drops_its_backlog_at_once(
    mock_create_pool, mock_pool, run_until, caplog
):
    """The database refuses every write and teardown has begun: the 8 queued batches
    are dropped with one warning that counts them, not one for each second of
    back-off."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": n} for n in ("id", "x", "path_id")]
    conn.executemany.side_effect = ConnectionRefusedError("down")
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress._ending = True
    egress_queue = queue.Queue()
    for n in range(8):
        egress_queue.put([_event({"id": n})])

    await run_until(egress.run(egress_queue), lambda: egress_queue.empty())

    assert conn.executemany.call_count == 1
    assert caplog.text.count("PostgresEgress could not write at teardown") == 1
    assert "8 batches were dropped" in caplog.text


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_batch_that_the_database_refuses_at_teardown_does_not_drop_the_others(
    mock_create_pool, mock_pool, run_until, caplog
):
    """The database is up and refuses the first batch alone, during teardown: the
    other batches are still written and nothing is dropped."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": n} for n in ("id", "x", "path_id")]
    conn.executemany.side_effect = [ValueError("bad batch"), None, None]
    egress = PostgresEgress("postgresql://u:p@localhost/db", "orders")
    egress._ending = True
    egress_queue = queue.Queue()
    for n in range(3):
        egress_queue.put([_event({"id": n})])

    await run_until(egress.run(egress_queue), lambda: conn.executemany.call_count == 3)

    assert conn.executemany.call_count == 3
    assert "were dropped" not in caplog.text


def test_a_table_that_is_not_text_is_counted_in_the_skipped_warning(caplog):
    """A `__table__` that is not text (YAML `yes`, a number) drops its record with a
    warning that counts it, as a record without a route is."""
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="orders")
    batch = [
        {"stream_type": "event", "key": f"e{i}", "value": {"n": i, "__table__": t}}
        for i, t in enumerate([True, 7, "orders"])
    ]

    assert [row["n"] for row in sink._rows(batch)] == [2]
    assert "2 had a __table__ that is not text" in caplog.text


@pytest.mark.asyncio
@patch("desflow.connectors.egress.postgres.asyncpg.create_pool", new_callable=AsyncMock)
async def test_a_sink_counts_as_a_writer_only_while_it_runs(
    mock_create_pool, mock_pool, run_until
):
    """The sinks a record's table is looked for in are the running ones: a sink is
    added when its task starts and removed when it ends."""
    pool, conn = mock_pool
    mock_create_pool.return_value = pool
    conn.fetch.return_value = [{"column_name": "id"}]
    conn.fetchrow.return_value = {"table_schema": "public", "bare_schema": "public"}
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="orders")
    assert sink not in PostgresEgress._writers

    seen = []

    def started():
        if mock_create_pool.called:
            seen.append(sink in PostgresEgress._writers)
        return bool(seen)

    await run_until(sink.run(queue.Queue()), started)

    assert seen == [True]
    assert sink not in PostgresEgress._writers


def test_names_are_folded_as_postgresql_folds_them():
    """PostgreSQL folds only `A` to `Z` in an unquoted name in a multi-byte encoding
    (`downcase_identifier`), so `Ärger` stays a different column from `ärger`, and
    a payload key `Ärger` is not matched to a column `ärger`."""
    from desflow.connectors.egress.postgres import _folded

    assert _folded({"Order": 1, "ORDER": 2, "Ärger": 3}) == {"order": 1, "Ärger": 3}
    sink = PostgresEgress("postgresql://u:p@localhost/db", table_name="Öl")
    assert sink._writes("Öl") and not sink._writes("öl")


class _JoinConn:
    """A connection to a table whose columns take joined writes. `made` alone has a
    default. A transaction keeps its rows only when it commits."""

    COLUMNS = {"id": True, "name": True, "at": True, "event_id": True, "made": False}

    def __init__(self, fail=lambda how, rows: None, held=lambda: None):
        self.fail = fail
        self.held = held
        self.rows: list = []
        self.statements: list = []
        self._open: list | None = None

    async def fetchrow(self, sql, *args):
        return {"table_schema": "public", "bare_schema": "public"}

    async def fetch(self, sql, *args):
        kinds = {"at": "timestamp with time zone"}
        return [
            {
                "column_name": name,
                "data_type": kinds.get(name, "text"),
                "table_name": "orders",
                "schema_name": "public",
                "null_when_left_out": plain,
            }
            for name, plain in self.COLUMNS.items()
        ]

    @contextlib.asynccontextmanager
    async def transaction(self):
        self._open = []
        try:
            yield
            self.fail("commit", self._open)
            self.rows += self._open
        finally:
            self._open = None

    def _write(self, how, columns, rows):
        self.held()
        self.statements.append((how, tuple(columns), len(rows)))
        self.fail(how, rows)
        written = [dict(zip(columns, row)) for row in rows]
        (self.rows if self._open is None else self._open).extend(written)

    async def copy_records_to_table(self, table, *, records, columns, schema_name):
        assert (schema_name, table) == ("public", "orders")
        self._write("copy", columns, records)

    async def executemany(self, sql, rows):
        columns = sql[sql.index("(") + 1 : sql.index(")")].split(", ")
        self._write("insert", columns, rows)


_sleep = asyncio.sleep


async def _no_wait(seconds):
    """The second of back-off after a failed write, made short."""
    await _sleep(min(seconds, 0.01))


async def _join(run_until, conn, batches, **options):
    """Runs a sink over `batches`, all waiting at its start, until it wrote them."""
    acquire = MagicMock()
    acquire.__aenter__ = AsyncMock(return_value=conn)
    acquire.__aexit__ = AsyncMock(
        side_effect=options.pop("give_back", None), return_value=False
    )
    pool = MagicMock(acquire=MagicMock(return_value=acquire), close=AsyncMock())
    ending = options.pop("ending", False)
    sink = PostgresEgress("postgresql://u:p@h/db", "orders", **options)
    sink._ending = ending
    waiting = queue.Queue()
    for batch in batches:
        waiting.put(batch)
    with (
        patch(
            "desflow.connectors.egress.postgres.asyncpg.create_pool",
            AsyncMock(return_value=pool),
        ),
        patch("desflow.connectors.egress.postgres.asyncio.sleep", _no_wait),
    ):
        await run_until(
            sink.run(waiting), lambda: waiting.empty() and not sink.active_tasks
        )
    return sink


def _batches(count, size=2):
    return [[_event({"id": n * size + i}) for i in range(size)] for n in range(count)]


@pytest.mark.asyncio
async def test_waiting_batches_are_written_in_one_copy_in_their_order(run_until):
    """A column that a row lacks is null in the joined rows, because the table gives it
    no default. A row that sets a column with a default is a statement of its own. The
    records are not changed, since other sinks hold them."""
    held = []
    conn = _JoinConn(held=lambda: held.append(sink_of["it"].active_tasks))
    sink_of = {}
    original = PostgresEgress._take

    def take(self, waiting):
        sink_of["it"] = self
        return original(self, waiting)

    batches = [
        [_event({"id": 1, "At": "2026-01-02T03:04:05+00:00", "other": 1})],
        [_event({"NAME": "a", "id": 2}, key="k"), _event({"other": 1})],
        [_event({"id": 3, "made": "x"}), _event({"id": 4})],
    ]
    before = [[dict(record["value"]) for record in batch] for batch in batches]
    with patch.object(PostgresEgress, "_take", take):
        sink = await _join(run_until, conn, batches)

    assert [row.get("id") for row in conn.rows] == [1, 2, None, 3, 4]
    assert conn.rows[0]["at"].isoformat() == "2026-01-02T03:04:05+00:00"
    assert conn.rows[1] == {"id": 2, "name": "a", "at": None, "event_id": "k"}
    assert [(how, rows) for how, _, rows in conn.statements] == [
        ("copy", 3),
        ("copy", 1),
        ("copy", 1),
    ]
    assert ["made" in columns for _, columns, _ in conn.statements] == [0, 1, 0]
    assert held == [3, 3, 3] and sink.active_tasks == 0 and sink.lost_records == 0
    assert [[r["value"] for r in batch] for batch in batches] == before


@pytest.mark.asyncio
async def test_a_refused_joined_write_loses_only_the_bad_row(run_until):
    """The batches of a joined write that failed are written one at a time, the one at
    fault in halves, and COPY is used again, because the refusal was for a record."""

    def fail(how, rows):
        if any(row[0] == 3 for row in rows if type(row) is tuple):
            raise asyncpg.DataError("bad row")

    conn = _JoinConn(fail)
    sink = await _join(run_until, conn, _batches(4))

    assert [row["id"] for row in conn.rows] == [0, 1, 2, 4, 5, 6, 7]
    assert sink.lost_records == 1 and sink._copies


@pytest.mark.asyncio
async def test_copy_is_given_up_when_the_rows_alone_are_accepted(run_until):
    """A row whose key exists fails a COPY and is skipped by an INSERT, so the later
    batches are joined in INSERT statements."""

    def fail(how, rows):
        if how == "copy":
            raise asyncpg.UniqueViolationError("key exists")

    conn = _JoinConn(fail)
    with patch("desflow.connectors.egress.postgres._FIRST_JOINED", 4):
        sink = await _join(run_until, conn, _batches(4))

    assert [row["id"] for row in conn.rows] == list(range(8))
    assert sink.lost_records == 0
    assert [(how, rows) for how, _, rows in conn.statements] == [
        ("copy", 4),
        ("insert", 2),
        ("insert", 2),
        ("insert", 4),
    ]


@pytest.mark.asyncio
async def test_rows_written_beside_a_refused_one_are_not_sent_again(run_until):
    """The halves of a refused statement commit on their own, so after a lost connection
    only the rest is sent."""
    lost = iter([asyncpg.ConnectionDoesNotExistError("gone")])

    def fail(how, rows):
        if any(row[0] == 1 for row in rows):
            raise asyncpg.DataError("bad row")
        if [row[0] for row in rows] == [2, 3]:
            for error in lost:
                raise error

    conn = _JoinConn(fail)
    sink = await _join(run_until, conn, _batches(1, 4))

    assert [row["id"] for row in conn.rows] == [0, 2, 3]
    assert sink.lost_records == 1


@pytest.mark.asyncio
async def test_a_connection_lost_as_it_is_given_back_sends_no_row_again(
    run_until, caplog
):
    conn, given_back = _JoinConn(), []

    async def give_back(*_):
        given_back.append(1)
        if len(given_back) == 2:  # the first one read the columns
            raise asyncpg.ConnectionDoesNotExistError("gone")
        return False

    with patch("desflow.connectors.egress.postgres._FIRST_JOINED", 4):
        sink = await _join(run_until, conn, _batches(4), give_back=give_back)

    assert [row["id"] for row in conn.rows] == list(range(8))
    assert sink.lost_records == 0 and "a connection was lost: gone" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("ending,rows", [(False, list(range(8))), (True, [])])
async def test_a_connection_lost_in_the_commit_sends_the_rows_again(
    run_until, ending, rows, caplog
):
    """The server may have stored the rows, so they can arrive twice, and none is lost.
    At the end of a run they count as lost, and the batches behind them are dropped and
    counted too."""
    failures = iter([asyncpg.ConnectionDoesNotExistError("gone")])

    def fail(how, rows):
        if how == "commit":
            for error in failures:
                raise error

    conn = _JoinConn(fail)
    with patch("desflow.connectors.egress.postgres._FIRST_JOINED", 4):
        sink = await _join(run_until, conn, _batches(4), ending=ending)

    assert [row["id"] for row in conn.rows] == rows
    assert sink.lost_records == 8 - len(rows)
    assert ("were dropped" in caplog.text) is ending


@pytest.mark.asyncio
async def test_a_database_that_is_down_at_the_end_drops_the_batches_taken(
    run_until, caplog
):
    """The batches that the sink took to write together are dropped with those in the
    queue, each record counted once."""

    def fail(how, rows):
        raise ConnectionRefusedError("down")

    with patch("desflow.connectors.egress.postgres._FIRST_JOINED", 4):
        sink = await _join(run_until, _JoinConn(fail), _batches(8), ending=True)

    assert sink.lost_records == 16
    assert "8 batches were dropped" in caplog.text


@pytest.mark.asyncio
async def test_joined_upserts_keep_missing_columns_and_skip_null_keys(
    run_until, caplog
):
    """A null in place of a missing column would replace the value of the row that
    exists, so an upsert joins only rows with the same columns, and never uses COPY."""
    conn = _JoinConn()
    batches = [
        [_event({"id": 1, "name": "a"}), _event({"id": None, "name": "b"})],
        [_event({"id": 1, "name": "c"}), _event({"name": "d"}), _event({"id": 1})],
    ]
    with caplog.at_level(logging.WARNING):
        sink = await _join(run_until, conn, batches, upsert_keys="id")

    assert [(how, rows) for how, _, rows in conn.statements] == [
        ("insert", 2),
        ("insert", 1),
    ]
    assert "name" not in conn.rows[2]
    assert caplog.text.count("1 had a null or missing key column") == 2
    assert sink.lost_records == 0


@pytest.mark.parametrize(
    "item",
    [
        {"stream_type": "label", "sim_ts": 1.0, "path": "p"},
        {"stream_type": "telemetry", "path_id": "p", "value": {"id": 1}},
        {"stream_type": "event", "key": "k", "value": 3},
        {"stream_type": "event", "sim_ts": 1.0, "value": {"id": 1}},
        _event({"id": 1, "__table__": 7}),
        _event({"id": 1, 5: 2}),
        _event({"quoted": 1}),
    ],
    ids=["label", "reading", "not mapping", "no key", "route", "key type", "no column"],
)
def test_a_record_that_needs_more_than_its_values_is_left_to_the_single_write(item):
    """The joined write takes only plain events. A batch with any other record is
    written as before, with its warnings and its row."""
    sink = PostgresEgress("postgresql://u:p@h/db", "orders")
    sink.valid_columns = {"id", "event_id", "quoted"}
    sink._joined_columns = {"id": True, "event_id": True}
    assert sink._plain_runs([_event({"id": 1})]) is not None
    assert sink._plain_runs([_event({"id": 1}), item]) is None


@pytest.mark.parametrize(
    "extra,together",
    [
        ({"name": "z"}, True),
        ({"made": "x"}, False),
        ({"id": 9, "ID": 8}, True),
        ({"ID": 8}, False),
        ({"id": 9, "__table__": "orders"}, False),
    ],
    ids=["nulls", "default", "two spellings", "other spelling", "route"],
)
def test_records_with_other_fields_are_read_as_one_run(extra, together):
    """One run for the whole batch holds the rows that a run for each shape gives. Where
    a null or one key cannot stand for all of them, each shape keeps its own."""
    sink = PostgresEgress("postgresql://u:p@h/db", "orders")
    sink._joined_columns = {"id": True, "name": True, "at": True, "made": False}
    sink.valid_columns = set(sink._joined_columns)
    sink.time_columns = {"at": "timestamptz"}
    day = "2026-01-02T03:04:05+00:00"
    batch = [_event({"id": 1}), _event({"at": day, "id": 2}), _event(extra)]
    runs, skipped = sink._plain_runs(batch)
    assert (len(runs) == 1, skipped) == (together, 0)
    with patch.object(PostgresEgress, "_rows_together", return_value=None):
        apart, _ = sink._plain_runs(batch)
    assert len(apart) == 3

    def rows(found):
        return [
            {column: value for column, value in zip(columns, row) if value is not None}
            for columns, some in sink._joined_runs(found)
            for row in some
        ]

    assert rows(runs) == rows(apart)
