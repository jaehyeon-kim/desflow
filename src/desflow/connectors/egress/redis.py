import asyncio
import logging
import queue
from collections import deque
from typing import Any, Deque, Dict, List, Tuple

import orjson
import redis.asyncio as redis
from redis.exceptions import AuthorizationError

from desflow.connectors.egress.base import BaseEgress, drop_reserved_keys

logger = logging.getLogger(__name__)

# From this many records a batch is written by a script. A smaller one costs little
# as a pipeline
_SCRIPT_FROM = 100
# The batches that wait are sent together until they hold this many records. While a
# model runs, the sink waits for the interpreter lock several times for each answer of
# the server, so few large writes let it keep up with a fast model. Each batch is a
# script of its own, with no transaction around them, so Redis serves others in between
_MOST_TOGETHER = 20_000
# At the end no model runs, and smaller writes show a slow server's progress sooner: a
# sink without any is stopped
_MOST_AT_THE_END = 5_000
# After this many seconds the server has the records, and the sink encodes the next ones.
# Without this, the sink stands still while the server works, and a fast model waits for it
_SENT_AFTER = 0.002
# Adds the records of each stream, which are the lines of its argument. It answers with
# the first error of an XADD, or nothing. As in a transaction, the other records are
# still added after an error
_SCRIPT = r"""
local failure = false
for at, stream in ipairs(KEYS) do
  local lines, from = ARGV[at], 1
  while from <= #lines do
    local to = string.find(lines, '\n', from, true) or #lines + 1
    local added = redis.pcall(
      'XADD', stream, '*', 'payload', string.sub(lines, from, to - 1))
    if not failure and type(added) == 'table' and added.err then
      failure = 'XADD to the stream ' .. stream .. ' failed: ' .. added.err
    end
    from = to + 1
  end
end
return failure
"""

# The stream and the payload of each record of a batch
_Encoded = Tuple[List[str], List[bytes]]


def _is_temporary(error: Exception) -> bool:
    """Whether Redis could not be reached, and not that it refused the login or a
    command."""
    return isinstance(
        error, (OSError, redis.ConnectionError, redis.TimeoutError)
    ) and not isinstance(error, (redis.AuthenticationError, AuthorizationError))


class RedisEgress(BaseEgress):
    """
    Sends the events and the telemetry of a run to Redis Streams.

    This connector utilizes `redis.asyncio` for asynchronous I/O and publishes batched
    simulation results (events and telemetry) to Redis Streams (`XADD`) for real-time consumers.
    A batch of fewer than 100 records is one transaction (`MULTI`) of `XADD` commands. A
    larger one is added by a Lua script (`EVAL`), and such batches that wait are sent
    together, up to 20,000 records. A server that refuses the script gets every batch as
    `XADD` commands.

    By default, it uses a unified stream, but supports dynamic stream multiplexing
    by reading the `__stream__` key from the data payloads.

    Attributes:
        url (str): The connection URL for the Redis server (e.g., redis://127.0.0.1:6379/0).
        stream_name (str): The default target Redis Stream name.
        client (redis.Redis | None): The underlying redis-py asynchronous client instance.
        **kwargs: Additional configuration dictionary passed to `redis.from_url`.
    """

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

    async def _init_client(self) -> None:
        if self.client is None:
            self.client = redis.from_url(self.url, **self.kwargs)
            logger.info(f"RedisEgress connected to stream '{self.stream_name}'")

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

    def _warn_stream_field(self, chosen: Any) -> None:
        """Warns once that `__stream__` held something other than a stream name."""
        if not self.__dict__.get("_stream_field_warned"):
            self._stream_field_warned = True
            logger.warning(
                "RedisEgress ignores __stream__ %r: it must be the name of a stream, "
                "so the record goes to the stream %s.",
                chosen,
                self.stream_name,
            )

    async def _close_client(self) -> None:
        """Closes the client and forgets it, so the next run makes its own in its own
        event loop."""
        client, self.client = self.client, None
        if client is not None:
            await client.aclose()

    def _routed(self, item: dict) -> Tuple[str, dict]:
        """The stream that a record with `__stream__` names, and the record without it."""
        # `item` is an EventPayload or TelemetryPayload dict, and the caller's own data
        # sits under `value`, so `__stream__` is looked for there first
        value = item.get("value")
        nested = value if isinstance(value, dict) else {}
        # A null or empty `__stream__` is no route
        target = nested.get("__stream__") or item.get("__stream__")
        if target is not None and type(target) is not str:
            # redis-py refuses a name that is not text only when the batch is sent,
            # which would lose the whole batch
            self._warn_stream_field(target)
            target = None
        # Other sinks hold the same record, so it is copied
        item = item.copy()
        item.pop("__stream__", None)
        if "__stream__" in nested:
            item["value"] = {k: v for k, v in nested.items() if k != "__stream__"}
        return target or self.stream_name, item

    def _encoded(self, batch: list) -> _Encoded:
        """The stream of each record of a batch, and the JSON of its `payload` field.

        Redis Streams expect a mapping of text fields, so the entire record is one
        field. With envelope off the field holds the event's value alone, whatever its
        type.
        """
        streams: List[str] = []
        payloads: List[bytes] = []
        whole, default = self.envelope, self.stream_name
        # Redis routes by __stream__, and writes no other reserved key
        for item in drop_reserved_keys(batch, self, keep=("__stream__",)):
            value, stream = item.get("value"), default
            if "__stream__" in item or (
                isinstance(value, dict) and "__stream__" in value
            ):
                stream, item = self._routed(item)
            if not whole and item.get("stream_type") != "label":
                body = item.get("value")
            else:
                body = item
            try:
                payloads.append(orjson.dumps(body))
            except TypeError as error:
                # A record JSON cannot hold costs only itself, as in the Kafka and
                # JSONL sinks
                logger.warning(
                    f"RedisEgress skipped the record with key {item.get('key')}: it "
                    f"cannot be encoded as JSON: {error}"
                )
                self.lost_records += 1
                continue
            streams.append(stream)
        return streams, payloads

    async def _take(self, egress_queue: queue.Queue, held: Deque[_Encoded]) -> None:
        """Takes the next batch of the queue, and after a large one those that wait too,
        until they hold enough records to be written together.

        Raises:
            queue.Empty: If no batch waits.
        """
        records = 0
        while True:
            batch = egress_queue.get_nowait()
            if batch:
                failure = None
                with self._writing():
                    try:
                        encoded = self._encoded(batch)
                    except Exception as error:
                        failure = error
                    else:
                        if encoded[1]:
                            held.append(encoded)
                            self.active_tasks += 1
                            records += len(encoded[1])
                if failure is not None:
                    await self._note_lost(egress_queue, held, failure, len(batch))
            # The queue is not asked when it is empty: that tells the environment that
            # the sink has written what it took
            if (
                not held
                or not self._scripts
                or len(held[0][1]) < _SCRIPT_FROM
                or records >= (_MOST_AT_THE_END if self._ending else _MOST_TOGETHER)
                or egress_queue.empty()
            ):
                return

    def _release(self, held: Deque[_Encoded], count: int) -> None:
        """Forgets the first batches, which are written or lost."""
        for _ in range(count):
            held.popleft()
            self.active_tasks -= 1

    async def _run_scripts(
        self,
        held: Deque[_Encoded],
        egress_queue: queue.Queue,
        ahead: Deque[_Encoded],
    ) -> List[Any]:
        """Adds the records of the batches with a script for each, sent together, and
        while the server adds them, takes the next batches to `ahead`.

        redis-py builds, packs and reads the answer of a command in Python, which for a
        command per record costs more than the model takes to make the record. So one
        command takes a whole batch.

        Returns:
            List[Any]: For each batch None, the text of its first `XADD` error, or the
                error with which the server refused the script.
        """
        assert self.client is not None
        pipe = self.client.pipeline(transaction=False)
        for streams, payloads in held:
            lines: Dict[str, List[bytes]] = {}
            if streams.count(streams[0]) == len(streams):
                lines[streams[0]] = payloads
            else:
                for stream, payload in zip(streams, payloads):
                    lines.setdefault(stream, []).append(payload)
            # JSON holds a line break only as an escape, so each line is one record
            texts = [b"\n".join(found).decode() for found in lines.values()]
            pipe.eval(_SCRIPT, len(lines), *lines, *texts)
        sent = asyncio.ensure_future(pipe.execute(raise_on_error=False))
        try:
            await asyncio.wait({sent}, timeout=_SENT_AFTER)
            # While Redis cannot be reached, the batches are kept, so there is a limit
            waiting = sum(len(payloads) for _, payloads in held)
            if (
                not sent.done()
                and waiting < 2 * _MOST_TOGETHER
                and not egress_queue.empty()
            ):
                await self._take(egress_queue, ahead)
            return await sent
        finally:
            if not sent.done():
                sent.cancel()
                await asyncio.wait({sent})

    async def _publish(
        self,
        held: Deque[_Encoded],
        failures: List[Tuple[Any, int]],
        egress_queue: queue.Queue,
        ahead: Deque[_Encoded],
    ) -> None:
        """Writes the batches, or only the first when it is small or the server refuses
        scripts, and takes those written off `held`.

        Args:
            held: The batches.
            failures: Receives the error of each batch with a record that Redis did not
                add, and the number of its records.
            egress_queue: The queue of the sink.
            ahead: Receives the batches taken from the queue during the write.

        Raises:
            Exception: The error of the first batch. The others are not written.
        """
        assert self.client is not None
        refused = None
        if self._scripts and len(held[0][1]) >= _SCRIPT_FROM:
            answers: List[Any]
            try:
                answers = await self._run_scripts(held, egress_queue, ahead)
            except redis.ResponseError as error:
                answers = [error] * len(held)
            again = []
            for batch, answer in zip(held, answers):
                if isinstance(answer, redis.ResponseError):
                    # The script returns an error of XADD and does not raise it, so the
                    # server did not run it and no record of the batch was added
                    refused = answer
                    again.append(batch)
                elif answer:
                    if isinstance(answer, bytes):
                        answer = answer.decode(errors="replace")
                    failures.append((answer, len(batch[1])))
            self._release(held, len(held) - len(again))
            if refused is None:
                return
            held.clear()
            held.extend(again)
        pipe = self.client.pipeline()
        for stream, payload in zip(*held[0]):
            pipe.xadd(stream, {"payload": payload.decode()})
        await pipe.execute()
        self._release(held, 1)
        if refused is not None:
            self._scripts = False
            logger.info(
                f"RedisEgress adds its records with a command for each, because the "
                f"server refused a script: {refused}"
            )

    async def _note_lost(
        self, egress_queue: queue.Queue, held: Deque[_Encoded], error: Any, count: int
    ) -> None:
        """Logs a batch that was not written, and waits a second before the next. When
        Redis is down as the run ends, drops every batch that waits."""
        logger.error(f"Error publishing batch to Redis: {error}")
        self.lost_records += count
        service_unavailable = isinstance(
            error, (OSError, redis.ConnectionError, redis.TimeoutError)
        )
        waiting = egress_queue
        if held and self._ending and service_unavailable:
            waiting = queue.Queue()
            for _, payloads in held:
                waiting.put(payloads)
            self._release(held, len(held))
            while not egress_queue.empty():
                waiting.put(egress_queue.get_nowait())
        if not self._drop_backlog(waiting, "RedisEgress", service_unavailable):
            await asyncio.sleep(1)

    async def _write_forever(self, egress_queue: queue.Queue) -> None:
        """Publishes the batches of the queue until the task is cancelled."""
        # The batches taken from the queue and not written yet
        held: Deque[_Encoded] = deque()
        # Those of them that were taken during the write of the others
        ahead: Deque[_Encoded] = deque()
        writing = False
        # The batches with a record that Redis did not add, until they are counted
        failures: List[Tuple[Any, int]] = []
        try:
            while True:
                if not held:
                    try:
                        await self._take(egress_queue, held)
                    except queue.Empty:
                        await asyncio.sleep(0.1)
                    if not held:
                        continue
                writing = True
                try:
                    try:
                        await self._publish(held, failures, egress_queue, ahead)
                    finally:
                        held.extend(ahead)
                        ahead.clear()
                except TypeError:
                    # redis-py refused a keyword setting, such as a misspelt
                    # `socket_timeout`, when it made the connection: no wait fixes it
                    raise
                except Exception as error:
                    if _is_temporary(error) and not self._ending:
                        writing = False
                        await self._wait_to_retry(
                            "Error publishing batch to Redis", error
                        )
                        continue
                    failures.append((error, len(held[0][1])))
                    self._release(held, 1)
                else:
                    self._note_answer()
                writing = False
                while failures:
                    failure, count = failures.pop(0)
                    await self._note_lost(egress_queue, held, failure, count)
        except BaseException as error:
            # The environment counts the batch taken last when a sink stops with an
            # error, and the batch being written when it is cancelled is not known to
            # be lost
            known = [len(payloads) for _, payloads in held]
            if isinstance(error, asyncio.CancelledError):
                known = known[1:] if writing else known
            else:
                known = known[:-1]
            self.lost_records += sum(known) + sum(count for _, count in failures)
            self._release(held, len(held))
            raise
