import asyncio
import json
import queue
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from redis import exceptions as redis_exceptions

from desflow.connectors.egress.redis import RedisEgress


@pytest.mark.asyncio
async def test_redis_egress(run_until):
    egress_queue = queue.Queue()

    # Put two batches
    egress_queue.put(
        [
            {"stream_type": "event", "key": "e1", "value": "v1"},
            {"stream_type": "telemetry", "key": "t1", "value": "v2"},
        ]
    )
    egress_queue.put([{"__stream__": "custom_stream", "key": "c1"}])

    egress = RedisEgress(url="redis://localhost:6379/0", stream_name="default_stream")

    with patch("desflow.connectors.egress.redis.redis.from_url") as mock_from_url:
        from unittest.mock import MagicMock

        mock_client = AsyncMock()
        # xadd is synchronous on a redis-py pipeline; only execute is awaited
        mock_pipe = MagicMock()
        mock_pipe.execute = AsyncMock()
        mock_client.pipeline = MagicMock(return_value=mock_pipe)
        mock_from_url.return_value = mock_client

        await run_until(
            egress.run(egress_queue),
            lambda: mock_pipe.execute.called and egress_queue.empty(),
        )

        mock_from_url.assert_called_once_with("redis://localhost:6379/0")
        assert mock_pipe.xadd.call_count == 3
        # Check first call (default stream)
        args, _ = mock_pipe.xadd.call_args_list[0]
        assert args[0] == "default_stream"
        assert "payload" in args[1]

        # Check third call (custom stream)
        args, _ = mock_pipe.xadd.call_args_list[2]
        assert args[0] == "custom_stream"


@pytest.mark.asyncio
async def test_stream_key_is_read_from_the_nested_payload(run_until):
    """`publish_event` nests the caller's dict under `value`, so `__stream__` is there
    rather than at the top level. Reading only the top level sent every record to the
    default stream and the documented routing silently did nothing."""
    egress = RedisEgress("redis://localhost:6379", stream_name="default_events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock()
    egress.client.pipeline = MagicMock(return_value=pipe)

    q: queue.Queue = queue.Queue()
    q.put(
        [
            {
                "stream_type": "event",
                "key": "part-1",
                "value": {"__stream__": "part_events", "status": "queued"},
            },
            {"stream_type": "telemetry", "value": {"metric": 1}},
        ]
    )

    await run_until(egress.run(q), lambda: pipe.execute.called and q.empty())

    targets = [call.args[0] for call in pipe.xadd.call_args_list]
    assert targets == ["part_events", "default_events"]

    routed = json.loads(pipe.xadd.call_args_list[0].args[1]["payload"])
    assert "__stream__" not in routed["value"], "the key should not reach the stream"
    assert routed["value"] == {"status": "queued"}


@pytest.mark.asyncio
async def test_reserved_keys_other_than_stream_are_not_written(run_until, caplog):
    """`__table__` and the other reserved keys are dropped with one warning, as every
    other sink does, and `__stream__` still routes."""
    egress = RedisEgress("redis://localhost:6379", stream_name="default_events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock()
    egress.client.pipeline = MagicMock(return_value=pipe)
    q: queue.Queue = queue.Queue()
    q.put(
        [
            {
                "stream_type": "event",
                "key": "k1",
                "value": {"order": 1, "__table__": "shop.orders", "__stream__": "s1"},
            }
        ]
    )

    await run_until(egress.run(q), lambda: pipe.execute.called and q.empty())

    assert pipe.xadd.call_args_list[0].args[0] == "s1"
    written = json.loads(pipe.xadd.call_args_list[0].args[1]["payload"])
    assert written["value"] == {"order": 1}
    assert "RedisEgress drops the payload key '__table__'" in caplog.text


@pytest.mark.asyncio
async def test_a_record_json_cannot_hold_is_skipped_alone(run_until, caplog):
    """An integer over 64 bits cannot be written as JSON. Its record is skipped with
    a warning and the rest of the batch is published."""
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock()
    egress.client.pipeline = MagicMock(return_value=pipe)
    q: queue.Queue = queue.Queue()
    q.put(
        [
            {"stream_type": "event", "key": "a", "value": {"x": 1}},
            {"stream_type": "event", "key": "b", "value": {"x": 2**64}},
            {"stream_type": "event", "key": "c", "value": {"x": 3}},
        ]
    )

    await run_until(egress.run(q), lambda: pipe.execute.called and q.empty())

    keys = [json.loads(c.args[1]["payload"])["key"] for c in pipe.xadd.call_args_list]
    assert keys == ["a", "c"]
    assert "skipped the record with key b" in caplog.text
    assert "Error publishing batch" not in caplog.text


@pytest.mark.asyncio
async def test_envelope_false_stores_the_value_alone(run_until):
    """With `envelope` off the `payload` field holds the event's value as JSON,
    without `__stream__`, and a value that is not a mapping is stored too, a null
    value as JSON `null`."""
    egress_queue = queue.Queue()
    egress_queue.put(
        [
            {"stream_type": "event", "key": "e1", "value": {"__stream__": "s", "n": 1}},
            {"stream_type": "event", "key": "e2", "value": "text"},
            {"stream_type": "event", "key": "e3", "value": None},
        ]
    )
    egress = RedisEgress(url="redis://localhost:6379/0", stream_name="default")
    egress.envelope = False

    with patch("desflow.connectors.egress.redis.redis.from_url") as from_url:
        client = AsyncMock()
        pipe = MagicMock()
        pipe.execute = AsyncMock()
        client.pipeline = MagicMock(return_value=pipe)
        from_url.return_value = client
        await run_until(
            egress.run(egress_queue),
            lambda: pipe.execute.called and egress_queue.empty(),
        )

    assert [
        (c.args[0], json.loads(c.args[1]["payload"])) for c in pipe.xadd.call_args_list
    ] == [
        ("s", {"n": 1}),
        ("default", "text"),
        ("default", None),
    ]


@pytest.mark.asyncio
async def test_an_empty_or_refused_batch_leaves_the_sink_running(run_until, caplog):
    """An empty batch writes nothing, and a batch Redis refuses is logged. The sink
    goes on with the next batch, with no write counted as in progress."""
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock(side_effect=[Exception("down"), None])
    egress.client.pipeline = MagicMock(return_value=pipe)
    egress_queue = queue.Queue()
    for batch in ([], [{"key": "a", "value": 1}], [{"key": "b", "value": 2}]):
        egress_queue.put(batch)

    await run_until(egress.run(egress_queue), lambda: pipe.execute.call_count == 2)

    assert pipe.xadd.call_count == 2
    assert "Error publishing batch to Redis: down" in caplog.text
    assert egress.active_tasks == 0


@pytest.mark.asyncio
async def test_a_sink_that_cannot_write_at_teardown_drops_its_backlog_at_once(
    run_until, caplog
):
    """Redis is down and teardown has begun: the 8 queued batches are dropped with one
    warning that counts them, not one for each second of back-off."""
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock(side_effect=redis_exceptions.ConnectionError("down"))
    egress.client.pipeline = MagicMock(return_value=pipe)
    egress._ending = True
    egress_queue = queue.Queue()
    for n in range(8):
        egress_queue.put([{"key": f"k{n}", "value": n}])

    await run_until(egress.run(egress_queue), lambda: egress_queue.empty())

    assert pipe.execute.call_count == 1
    assert caplog.text.count("RedisEgress could not write at teardown") == 1
    assert "8 batches were dropped" in caplog.text


@pytest.mark.asyncio
async def test_a_batch_that_redis_refuses_at_teardown_does_not_drop_the_others(
    run_until, caplog
):
    """Redis is up and refuses the first batch alone, during teardown: the other
    batches are still written and nothing is dropped."""
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock(
        side_effect=[redis_exceptions.ResponseError("bad batch"), None, None]
    )
    egress.client.pipeline = MagicMock(return_value=pipe)
    egress._ending = True
    egress_queue = queue.Queue()
    for n in range(3):
        egress_queue.put([{"key": f"k{n}", "value": n}])

    await run_until(egress.run(egress_queue), lambda: pipe.execute.call_count == 3)

    assert pipe.execute.call_count == 3
    assert "were dropped" not in caplog.text


@pytest.mark.asyncio
async def test_a_stream_that_is_not_text_is_ignored_with_a_warning(run_until, caplog):
    """redis-py refuses a stream name that is not text only when the pipeline runs,
    which lost the whole batch. The record goes to the default stream with one
    warning, and the rest of the batch is published."""
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock()
    egress.client.pipeline = MagicMock(return_value=pipe)
    q: queue.Queue = queue.Queue()
    q.put(
        [
            {"stream_type": "event", "key": "a", "value": {"__stream__": "custom"}},
            {"stream_type": "event", "key": "b", "value": {"__stream__": True}},
            {"stream_type": "event", "key": "c", "value": {"__stream__": ["x"]}},
        ]
    )

    await run_until(egress.run(q), lambda: pipe.execute.called and q.empty())

    assert [c.args[0] for c in pipe.xadd.call_args_list] == [
        "custom",
        "events",
        "events",
    ]
    assert caplog.text.count("RedisEgress ignores __stream__") == 1
    assert "Error publishing batch" not in caplog.text


@pytest.mark.asyncio
async def test_a_setting_redis_py_refuses_ends_the_sink(caplog):
    """A `TypeError` from redis-py, such as a misspelt keyword, ends the task with its
    error instead of logging every batch as not published."""
    egress = RedisEgress(
        "redis://localhost:6379", stream_name="events", socket_timout=2
    )
    q: queue.Queue = queue.Queue()
    q.put([{"stream_type": "event", "key": "a", "value": {"x": 1}}])

    with pytest.raises(TypeError, match="socket_timout"):
        await asyncio.wait_for(egress.run(q), timeout=5)

    assert "Error publishing batch" not in caplog.text


class _Server:
    """A stand-in for a redis-py client that keeps what each pipeline adds. `answers`
    holds, for each `execute`, None to add the records, an error to raise, or a list with
    the answer of each script."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.added = []
        self.commands = []
        self.transactions = []
        self.aclose = AsyncMock()

    def pipeline(self, transaction=True):
        self.transactions.append(transaction)
        sent = []
        pipe = MagicMock()
        pipe.xadd = lambda stream, fields: sent.append(
            ("xadd", [(stream, fields["payload"])])
        )

        def script(text, count, *given):
            streams, lines = given[:count], given[count:]
            sent.append(
                (
                    "eval",
                    [(s, r) for s, t in zip(streams, lines) for r in t.split("\n")],
                )
            )

        async def execute(raise_on_error=True):
            self.commands.append([kind for kind, _ in sent])
            await asyncio.sleep(0)
            answer = self.answers.pop(0) if self.answers else None
            if isinstance(answer, Exception):
                raise answer
            answers = answer or [None] * len(sent)
            for one, (_, records) in zip(answers, sent):
                if not isinstance(one, Exception):
                    self.added += [(s, json.loads(r)["key"]) for s, r in records]
            return answers

        pipe.eval = script
        pipe.execute = execute
        return pipe


def _large(name, size=100, **value):
    """A batch large enough for a script."""
    return [
        {"stream_type": "event", "key": f"{name}{n}", "value": {"n": n, **value}}
        for n in range(size)
    ]


def _sink(server, *batches):
    egress = RedisEgress("redis://localhost:6379", stream_name="events")
    egress.client = server
    egress_queue = queue.Queue()
    for batch in batches:
        egress_queue.put(batch)
    return egress, egress_queue


def _keys(*batches):
    return [record["key"] for batch in batches for record in batch]


@pytest.mark.asyncio
async def test_large_batches_that_wait_are_written_together_in_order(run_until):
    """Each large batch is one script, and those that wait are sent together, with no
    transaction, so the server serves others in between. A small batch at the front goes
    alone, as a transaction with a command for each record."""
    batches = [_large("a", 3), _large("b"), _large("c", 250), _large("d", 2)]
    server = _Server()
    egress, egress_queue = _sink(server, *batches)

    await run_until(
        egress.run(egress_queue), lambda: len(server.added) == 355, timeout=5
    )

    assert server.commands == [["xadd"] * 3, ["eval"] * 3]
    assert server.transactions == [True, False]
    assert server.added == [("events", key) for key in _keys(*batches)]
    assert egress.active_tasks == 0 and egress.lost_records == 0


@pytest.mark.asyncio
async def test_batches_written_together_stop_at_20000_records(run_until):
    batches = [_large(f"{n}-", 8000) for n in range(4)]
    server = _Server()
    egress, egress_queue = _sink(server, *batches)

    await run_until(
        egress.run(egress_queue), lambda: len(server.added) == 32000, timeout=5
    )

    assert server.commands == [["eval"] * 3, ["eval"]]
    assert [key for _, key in server.added] == _keys(*batches)


@pytest.mark.asyncio
async def test_a_script_keeps_the_order_of_each_stream(run_until):
    """`__stream__` routes the records of a large batch, a line break in a value stays in
    its record, and the records of the caller are not changed."""
    batch = _large("k", 120, text="one\ntwo")
    for record in batch[::3]:
        record["value"]["__stream__"] = "third"
    before = [{**record, "value": dict(record["value"])} for record in batch]
    server = _Server()
    egress, egress_queue = _sink(server, batch)

    await run_until(
        egress.run(egress_queue), lambda: len(server.added) == 120, timeout=5
    )

    for stream, records in (
        ("third", batch[::3]),
        ("events", [r for n, r in enumerate(batch) if n % 3]),
    ):
        assert [k for s, k in server.added if s == stream] == _keys(records)
    assert batch == before


@pytest.mark.asyncio
@pytest.mark.parametrize("raised", [True, False], ids=["raised", "answered"])
async def test_a_server_that_refuses_scripts_gets_a_command_for_each_record(
    run_until, raised
):
    """A server can refuse the script as it is queued, which fails the pipeline, or
    as it runs. Every record still arrives once and in order, and no script is sent
    again."""
    refusal = redis_exceptions.NoPermissionError("no permissions to run 'eval'")
    batches = [_large("a"), _large("b"), _large("c")]
    server = _Server(refusal if raised else [refusal] * 3)
    egress, egress_queue = _sink(server, *batches)

    await run_until(
        egress.run(egress_queue), lambda: len(server.added) == 300, timeout=5
    )

    assert server.commands == [["eval"] * 3] + [["xadd"] * 100] * 3
    assert [key for _, key in server.added] == _keys(*batches)
    assert egress.lost_records == 0


@pytest.mark.asyncio
async def test_a_lost_connection_costs_none_of_the_batches_written_together(
    run_until, caplog
):
    batches = [_large("a"), _large("b", 150), _large("c")]
    server = _Server(redis_exceptions.ConnectionError("gone"))
    egress, egress_queue = _sink(server, *batches)
    active = []

    def arrived():
        active.append(getattr(egress, "active_tasks", 0) if not server.added else 1)
        return len(server.added) == 350

    await run_until(egress.run(egress_queue), arrived, timeout=5)

    assert [key for _, key in server.added] == _keys(*batches)
    assert egress.lost_records == 0
    assert caplog.text.count("Error publishing batch to Redis: gone") == 1
    # The sink holds all three while it waits, and says so
    assert 3 in active and 0 not in active[2:]


@pytest.mark.asyncio
async def test_an_error_of_xadd_in_a_script_loses_its_batch_alone(run_until, caplog):
    batches = [_large("a"), _large("b", 150), _large("c")]
    server = _Server([None, b"XADD to the stream events failed: WRONGTYPE", None])
    egress, egress_queue = _sink(server, *batches)

    await run_until(egress.run(egress_queue), lambda: egress.lost_records, timeout=5)

    assert egress.lost_records == 150
    assert server.commands == [["eval"] * 3]
    assert "Error publishing batch to Redis: XADD to the stream events" in caplog.text


@pytest.mark.asyncio
async def test_a_refused_batch_is_counted_when_the_next_one_meets_an_outage(run_until):
    """The script of the second batch is refused, so its records go again one by one,
    and the connection is lost."""
    server = _Server(
        [b"XADD failed: WRONGTYPE", redis_exceptions.ResponseError("no scripts")],
        redis_exceptions.ConnectionError("gone"),
    )
    egress, egress_queue = _sink(server, _large("a"), _large("b"))

    await run_until(egress.run(egress_queue), lambda: egress.lost_records, timeout=5)

    assert egress.lost_records == 100
    assert [key for _, key in server.added][-100:] == _keys(_large("b"))
    assert server.commands[1] == ["xadd"] * 100


@pytest.mark.asyncio
async def test_batches_written_together_are_dropped_and_counted_at_teardown(
    run_until, caplog
):
    batches = [_large(f"{n}-", 2000) for n in range(5)]
    server = _Server(redis_exceptions.ConnectionError("down"))
    egress, egress_queue = _sink(server, *batches)
    egress._ending = True

    await run_until(
        egress.run(egress_queue), lambda: egress.lost_records == 10000, timeout=5
    )

    assert server.commands == [["eval"] * 3]
    assert "5 batches were dropped" in caplog.text
    assert egress.active_tasks == 0


@pytest.mark.asyncio
async def test_a_sink_that_is_stopped_counts_the_batches_it_had_not_begun():
    """The batches after the one being written would have waited in the queue, where the
    environment counts them, so the sink counts them itself."""
    server = _Server()
    begun = asyncio.Event()

    async def never(raise_on_error=True):
        begun.set()
        await asyncio.Event().wait()

    pipe = MagicMock(execute=never)
    server.pipeline = lambda transaction: pipe
    egress, egress_queue = _sink(server, _large("a"), _large("b", 150), _large("c"))
    task = asyncio.create_task(egress.run(egress_queue))
    await asyncio.wait_for(begun.wait(), 5)
    assert egress.active_tasks == 3
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert egress.lost_records == 250
    assert egress.active_tasks == 0


def _slow(server):
    """The first write of the server waits for the event that this returns."""
    made, go_on = server.pipeline, asyncio.Event()

    def pipeline(transaction=True):
        pipe = made(transaction)
        execute = pipe.execute

        async def waits(*args, **kwargs):
            await go_on.wait()
            return await execute(*args, **kwargs)

        pipe.execute = waits
        return pipe

    server.pipeline = pipeline
    return go_on


async def _until(condition):
    async def look():
        while not condition():
            await asyncio.sleep(0.001)

    await asyncio.wait_for(look(), 5)


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", [False, True], ids=["answered", "connection lost"])
async def test_the_next_batches_are_taken_during_a_write(lost):
    """The sink encodes the next batches while the server works, and writes each record
    once and in order, also when that write fails and is sent again."""
    batches = [_large(f"{n}-", 8000) for n in range(5)]
    server = _Server(*([redis_exceptions.ConnectionError("gone")] if lost else []))
    go_on = _slow(server)
    egress, egress_queue = _sink(server, *batches)
    task = asyncio.create_task(egress.run(egress_queue))
    await _until(egress_queue.empty)
    assert egress.active_tasks == 5 and not server.added

    go_on.set()
    await _until(lambda: len(server.added) == 40000 and not egress.active_tasks)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert [key for _, key in server.added] == _keys(*batches)
    assert egress.lost_records == 0


@pytest.mark.asyncio
async def test_a_failing_server_does_not_get_ever_more_batches_from_the_queue():
    """The batches of a write that fails are kept, so what the sink holds has a limit."""
    batches = [_large(f"{n}-", 8000) for n in range(20)]
    egress, egress_queue = _sink(_Server(), *batches)
    tries = []

    async def fails(raise_on_error=True):
        tries.append(egress_queue.qsize())
        await asyncio.sleep(0.02)
        raise redis_exceptions.ConnectionError("gone")

    egress.client.pipeline = lambda transaction: MagicMock(execute=fails)
    with patch.object(egress, "_wait_to_retry", AsyncMock()):
        task = asyncio.create_task(egress.run(egress_queue))
        await _until(lambda: len(tries) == 8)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert tries[-1] == tries[-4] >= 11


@pytest.mark.asyncio
async def test_a_sink_stopped_during_a_write_counts_the_batches_taken_meanwhile():
    batches = [_large(f"{n}-", 8000) for n in range(5)]
    server = _Server()
    _slow(server)
    egress, egress_queue = _sink(server, *batches)
    task = asyncio.create_task(egress.run(egress_queue))
    await _until(egress_queue.empty)
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert egress.lost_records == 32000 and egress.active_tasks == 0
