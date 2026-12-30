"""The records that a sink cannot write are counted, and only those; and what the
connectors of PostgreSQL ask the server."""

import asyncio
import queue
import sys
import threading
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest
from test_egress_kafka_batches import Producer, event, send_all

from desflow import PostgresEgress, PostgresIngress
from desflow.connectors.egress import kafka
from desflow.connectors.egress.kafka import KafkaEgress
from desflow.core.environment import _SWITCH_SECONDS, _quick_switches

DSN = "postgresql://u:p@localhost/db"


async def until(true):
    """Waits until `true()`, for at most 20 seconds."""
    for _ in range(2000):
        if true():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("waited too long")


@pytest.fixture
def pool(monkeypatch):
    """A pool of one connection to a server that holds nothing, as `pool.conn`."""
    conn = AsyncMock()
    conn.fetch.return_value = []
    conn.fetchval.return_value = None
    acquired = AsyncMock()
    acquired.__aenter__.return_value = conn
    found = MagicMock(conn=conn, close=AsyncMock())
    found.acquire.return_value = acquired
    monkeypatch.setattr(asyncpg, "create_pool", AsyncMock(return_value=found))
    return found


# PostgreSQL


@pytest.mark.asyncio
async def test_the_records_of_a_table_that_does_not_exist_are_lost(pool, run_until):
    sink, batches = PostgresEgress(DSN, "orders"), queue.Queue()
    records = [
        {"stream_type": "event", "key": str(n), "value": {"n": n}} for n in range(5)
    ]
    batches.put(records[:3])
    batches.put(records[3:])
    await run_until(sink.run(batches), lambda: sink.lost_records >= 5)
    assert sink.lost_records == 5
    pool.conn.executemany.assert_not_called()


@pytest.mark.asyncio
async def test_records_with_no_column_of_a_table_that_exists_are_not_lost(
    pool, run_until, caplog
):
    pool.conn.fetch.return_value = [{"column_name": "other", "data_type": "text"}]
    sink, batches = PostgresEgress(DSN, "orders"), queue.Queue()
    batches.put([{"stream_type": "event", "key": "a", "value": {"n": 1}}])
    await run_until(
        sink.run(batches), lambda: "No matching columns for table" in caplog.text
    )
    assert "No matching columns for table" in caplog.text
    assert sink.lost_records == 0


def statements(pool):
    return [" ".join(call.args[0].split()) for call in pool.conn.execute.call_args_list]


@pytest.mark.parametrize(
    "table, index",
    [
        ("params", "params_not_applied"),
        ("live.Params", "params_not_applied"),
        ('"Shop Params"', "shop params_not_applied"),
        ("p" * 60, "p" * 48 + "_not_applied"),
    ],
)
@pytest.mark.asyncio
async def test_the_changes_not_applied_yet_have_an_index(pool, table, index):
    await PostgresIngress(DSN, table)._init_pool()
    made = statements(pool)
    expected = (
        f'CREATE INDEX IF NOT EXISTS "{index}" ON {table} (id) WHERE is_applied = FALSE'
    )
    assert made[-1] == expected
    assert made[-2].startswith(f"CREATE TABLE IF NOT EXISTS {table} (")
    assert len(index) <= 63  # what PostgreSQL keeps of a name


@pytest.mark.asyncio
async def test_a_server_that_refuses_the_index_still_gives_the_changes(pool, run_until):
    """The user of the connector may own no table."""
    rows = [[], [{"id": 1, "path": "S.variables.open", "value": "1"}]]

    async def execute(sql, *args):
        if sql.startswith("CREATE INDEX"):
            raise asyncpg.InsufficientPrivilegeError("must be owner of table params")
        return "UPDATE 1"

    pool.conn.execute.side_effect = execute
    pool.conn.fetch.side_effect = lambda *args: rows.pop(0) if rows else []
    changes = queue.Queue()
    ingress = PostgresIngress(DSN, "params", poll_interval=0.01)
    await run_until(ingress.run(changes), lambda: not changes.empty())
    assert changes.get_nowait() == ("S.variables.open", 1)


# Kafka


@pytest.mark.asyncio
async def test_a_topic_router_that_raises_costs_its_record_alone(caplog):
    def route(record):
        if record["key"] == "k2":
            raise KeyError("region")
        return "orders"

    producer = Producer()
    sink = await send_all(
        producer,
        [event(n) for n in range(5)],
        until=lambda sink: len(producer.keys) == 4,
        topic_router=route,
    )
    assert producer.keys == ["k0", "k1", "k3", "k4"]
    assert sink.lost_records == 1
    assert "its topic_router failed with KeyError('region')" in caplog.text
    # The connection is not at fault, so it is not made again
    assert producer.starts == 1


class Refusing:
    """The sink's own process, ready, which cannot take the batches it is given."""

    def __init__(self):
        self.ready, self.gone, self.error = True, False, None
        self.lost = self.waiting = self.unwritten = 0
        self.given = []

    def hear(self):
        pass

    def give(self, batches):
        self.given += batches
        raise TypeError("cannot pickle '_thread.lock' object")

    def end(self):
        self.gone = True


@pytest.mark.asyncio
async def test_batches_the_process_gives_back_are_lost_at_a_cancel(monkeypatch):
    """The process of the sink cannot take two batches, and the producer that would send
    them from the run's process has not connected when the run ends."""
    monkeypatch.setattr(kafka, "_MANY_RECORDS", 2)
    worker, waiting = Refusing(), queue.Queue()
    never = threading.Event()

    class Away(Producer):
        async def start(self):
            self.starts += 1
            if self.starts > 1:
                never.set()
                await asyncio.sleep(999)

    producer = Away()
    sink = KafkaEgress("localhost:9092", topic_policy="manual")
    monkeypatch.setattr(sink, "_start_worker", lambda: worker)
    monkeypatch.setattr(sink, "_may_work_apart", lambda: True)
    with patch.object(kafka, "AIOKafkaProducer", return_value=producer):
        waiting.put([event(0), event(1)])
        task = asyncio.create_task(sink.run(waiting))
        await until(lambda: producer.keys == ["k0", "k1"])
        waiting.put([event(2), event(3)])
        waiting.put([event(4)])
        await until(never.is_set)
        here = len(producer.keys)
        given = sum(map(len, worker.given))
        assert given and here + given + sum(map(len, waiting.queue)) == 5
        assert sink.active_tasks > 0  # the end of a run waits for them
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert sink.lost_records == given


# The switch interval of Python


@pytest.fixture
def interval():
    before = sys.getswitchinterval()
    yield before
    sys.setswitchinterval(before)


def test_the_switch_interval_is_put_back_after_the_last_of_two_runs(interval):
    first, second = _quick_switches(), _quick_switches()
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert sys.getswitchinterval() == pytest.approx(_SWITCH_SECONDS)
    second.__exit__(None, None, None)
    assert sys.getswitchinterval() == interval


def test_the_switch_interval_is_put_back_after_an_error(interval):
    with pytest.raises(RuntimeError), _quick_switches():
        raise RuntimeError
    assert sys.getswitchinterval() == interval
