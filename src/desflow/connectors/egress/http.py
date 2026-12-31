import asyncio
import logging
import queue
import threading
import time
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, List, Optional, Tuple, Union

import httpx
import orjson

from desflow.connectors._checks import checked_headers, checked_poll, checked_whole
from desflow.connectors._logs import without_httpx_log
from desflow.connectors._retry import FIRST_DELAY, next_delay
from desflow.connectors._threads import run_in_daemon_thread
from desflow.connectors.egress.base import (
    BaseEgress,
    drop_reserved_keys,
    extract_dict,
)

logger = logging.getLogger(__name__)

# The longest wait a `Retry-After` header can ask for
LONGEST_RETRY_AFTER = 30.0
# How long a request is tried again once the run has ended. It is below the 30 seconds
# without progress after which teardown stops waiting for a sink.
ENDING_SECONDS = 25.0
# The longest wait between two of those requests
LONGEST_ENDING_DELAY = 5.0


# What came of a request: the answer, or why there is none that can be read
_Outcome = Union[httpx.Response, httpx.TransportError, httpx.DecodingError]


class _GiveUp(Exception):
    """The server did not take a request before the end of the run."""


class _Pause:
    """The wait that the requests of a sink share while the server refuses them.

    Several requests are sent at once, and all of them fail when the server is down.
    The first failure starts the wait, and the others join it.
    """

    def __init__(self) -> None:
        self.delay = FIRST_DELAY
        self.until = 0.0
        # Whether the server named the wait in `Retry-After`
        self.asked = False
        # How many waits have started, so a request knows whether its own failure is
        # the first since it was sent
        self.count = 0
        self.failing_since: Optional[float] = None
        self.ending_since: Optional[float] = None

    def begin(self, asked: Optional[float], ending: bool) -> float:
        """Starts a wait and returns its seconds."""
        wait = self.delay if asked is None else asked
        if ending and asked is None:
            wait = min(wait, LONGEST_ENDING_DELAY)
        self.asked = asked is not None
        self.delay = next_delay(self.delay)
        self.until = time.monotonic() + wait
        self.count += 1
        if self.failing_since is None:
            self.failing_since = time.monotonic()
        return wait

    def extend(self, asked: float) -> None:
        """Makes the wait longer when another request was told a later time."""
        until = time.monotonic() + asked
        if until > self.until:
            self.until, self.asked = until, True

    def end(self) -> None:
        """Forgets the failures, after a request the server took."""
        self.delay = FIRST_DELAY
        self.failing_since = None


class _Stream:
    """The batches that a thread sends one after the other while the server takes them.

    While a model runs, each step between the event loop and a thread waits for the
    interpreter lock. A sink that takes these steps for each request falls behind a fast
    model, so the thread also takes the next batch and encodes it.
    """

    def __init__(self, unsent: int) -> None:
        self._lock = threading.Lock()
        self._stopped = False
        self._unsent = unsent

    def take(self, egress_queue: queue.Queue) -> Optional[list]:
        """The next batch, or None when none waits or the sink was stopped."""
        with self._lock:
            self._unsent = 0
            if self._stopped or egress_queue.empty():
                return None
            batch: list = egress_queue.get_nowait()
            self._unsent = len(batch)
            return batch

    def note(self, count: int) -> None:
        """Notes the records that the server has not taken yet."""
        with self._lock:
            self._unsent = count

    def refuse(self) -> bool:
        """Takes a record out that cannot be sent. False when the sink was stopped, which
        has counted it as lost already."""
        with self._lock:
            if not self._stopped:
                self._unsent -= 1
            return not self._stopped

    def stop(self) -> int:
        """Lets the thread take no more, and returns the records it has not sent."""
        with self._lock:
            self._stopped = True
            return self._unsent


def _ask(
    client: httpx.Client, method: str, address: httpx.URL, body: bytes
) -> _Outcome:
    """Sends one request."""
    try:
        return client.request(method, address, content=body)
    except (httpx.TransportError, httpx.DecodingError) as error:
        return error


def _retry_after(response: httpx.Response) -> Optional[float]:
    """The seconds the server asks to wait, up to 30, or None when it names none."""
    text = response.headers.get("Retry-After", "").strip()
    if not text:
        return None
    if text.isdecimal():
        seconds = float(text)
    else:
        try:
            moment = parsedate_to_datetime(text)
        except ValueError:
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        seconds = (moment - datetime.now(timezone.utc)).total_seconds()
    return min(max(seconds, 0.0), LONGEST_RETRY_AFTER)


class HttpEgress(BaseEgress):
    """
    Sends the records of a run to an HTTP address as JSON.

    By default each batch is one request whose body is a JSON array of the records.
    With `batch=False` each record is a request of its own, whose body is the record.

    A request is sent again when the server answers 429 or a status of 500 or above,
    when it does not answer within `timeout`, and when the connection fails. The wait
    before it doubles from one second to one minute, or is the server's `Retry-After`,
    up to 30 seconds. A request that timed out may have arrived, so a record can be
    delivered twice. A redirect and any other status of 400 or above are logged with
    the number of records, and the request is not sent again.

    The sink finishes a batch before it takes the next one. With `batch=False` the
    requests of a batch run at the same time, so the records arrive in order only with
    `max_in_flight=1`.

    The log names the server without the path, the parameters and the headers, because
    each of them can hold a secret.

    Attributes:
        url (str): The address the records are sent to.
        method (str): The HTTP method.
        batch (bool): Whether a request holds a whole batch.
        max_in_flight (int): The largest number of requests at the same time.
        timeout (float): Seconds a request waits for each step.

    Examples:
        ```python
        from desflow import HttpEgress, SimulationContext

        app = SimulationContext.from_yaml("shop.yaml").add_egress(
            HttpEgress("http://127.0.0.1:8080/orders")
        )
        ```
    """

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
                        if self.batch:
                            await self._send_waiting(
                                client, address, batch, egress_queue
                            )
                        else:
                            await self._send_all(client, address, self._bodies(batch))
                    except _GiveUp:
                        self._drop_backlog(egress_queue, "HttpEgress", True)

    def _bodies(
        self, batch: list, stream: Optional[_Stream] = None
    ) -> List[Tuple[bytes, int]]:
        """The body of each request of a batch, with the number of its records."""
        batch = drop_reserved_keys(batch, self)
        if self.batch and self.envelope and batch:
            try:
                # One call for the array gives the same bytes as one for each record, in
                # less time
                return [(orjson.dumps(batch), len(batch))]
            except TypeError:
                # A record is no dictionary, or JSON cannot hold it: found below
                pass
        records = []
        for data in batch:
            record = extract_dict(data)
            # With envelope off an event is its value alone; a label keeps its envelope
            plain = not self.envelope and record.get("stream_type") != "label"
            try:
                records.append(orjson.dumps(record.get("value") if plain else record))
            except TypeError as error:
                # A record JSON cannot hold costs only itself, as in the Kafka sink
                logger.warning(
                    "HttpEgress skipped the record with key %s: it cannot be encoded "
                    "as JSON: %s",
                    record.get("key"),
                    error,
                )
                if stream is None or stream.refuse():
                    self.lost_records += 1
        if not self.batch:
            return [(record, 1) for record in records]
        return [(b"[" + b",".join(records) + b"]", len(records))] if records else []

    async def _send_waiting(
        self,
        client: httpx.Client,
        address: httpx.URL,
        batch: list,
        egress_queue: queue.Queue,
    ) -> None:
        """Sends a batch and those that wait after it, each as one request, until none
        waits or the server does not take one. That one is then sent again or logged."""
        stream = _Stream(len(batch))

        def send() -> Optional[Tuple[Tuple[bytes, int], _Outcome]]:
            waiting: Optional[list] = batch
            while waiting is not None:
                for body, count in self._bodies(waiting, stream):
                    stream.note(count)
                    outcome = _ask(client, self.method, address, body)
                    if not (isinstance(outcome, httpx.Response) and outcome.is_success):
                        return (body, count), outcome
                    stream.note(0)
                    self._pause.end()
                    self._note_answer()
                waiting = stream.take(egress_queue)
            return None

        try:
            with without_httpx_log():
                failed = await run_in_daemon_thread(send)
        except asyncio.CancelledError:
            self.lost_records += stream.stop()
            raise
        if failed is not None:
            request, outcome = failed
            await self._send_all(client, address, [request], outcome)

    async def _send_all(
        self,
        client: httpx.Client,
        address: httpx.URL,
        requests: List[Tuple[bytes, int]],
        outcome: Optional[_Outcome] = None,
    ) -> None:
        """Sends the requests of one batch, and logs once what the server refused.
        `outcome` is what came of the only request, when it was sent already."""
        bodies = iter(requests)
        refused: Counter = Counter()
        # Teardown sees that a slow server still takes requests, because each one
        # counts as a task
        left = len(requests)
        self.active_tasks += left
        unsent = sum(count for _, count in requests)

        async def sender() -> None:
            nonlocal left, unsent
            for body, count in bodies:
                reason = await self._send(client, address, body, outcome)
                left -= 1
                self.active_tasks -= 1
                unsent -= count
                if reason is not None:
                    refused[reason] += count

        senders = [
            asyncio.ensure_future(sender())
            for _ in range(self.max_in_flight if not self.batch else 1)
        ]
        try:
            await asyncio.gather(*senders)
        except (_GiveUp, asyncio.CancelledError):
            self.lost_records += unsent
            raise
        finally:
            for one in senders:
                one.cancel()
            await asyncio.gather(*senders, return_exceptions=True)
            self.active_tasks -= left
            self.lost_records += sum(refused.values())
            for reason, count in refused.items():
                logger.error(
                    "HttpEgress lost %d records: %s %s.", count, self._server, reason
                )

    async def _send(
        self,
        client: httpx.Client,
        address: httpx.URL,
        body: bytes,
        outcome: Optional[_Outcome] = None,
    ) -> Optional[str]:
        """Sends one request until the server takes or refuses it. With an `outcome` it
        was sent already.

        Returns:
            Optional[str]: Why the server refused it, or None when it took it.

        Raises:
            _GiveUp: The run has ended and the server still does not take it.
        """
        while True:
            if outcome is None:
                await self._wait()
            waits = self._pause.count
            if outcome is None:
                with without_httpx_log():
                    outcome = await run_in_daemon_thread(
                        _ask, client, self.method, address, body
                    )
            response, outcome = outcome, None
            asked, unreachable = None, False
            if isinstance(response, httpx.TransportError):
                unreachable = isinstance(
                    response, (httpx.ConnectError, httpx.ConnectTimeout)
                )
                reason = f"could not be reached ({type(response).__name__})"
                if isinstance(response, httpx.TimeoutException) and not unreachable:
                    reason = f"did not answer within {self.timeout:g} s"
            elif isinstance(response, httpx.DecodingError):
                self._pause.end()
                self._note_answer()
                return "gave an answer that cannot be read"
            else:
                assert response is not None
                status = response.status_code
                if status != 429 and status < 500:
                    self._pause.end()
                    self._note_answer()
                    if response.is_success:
                        return None
                    if response.is_redirect:
                        return (
                            f"answered {status}, a redirect, which is not followed; "
                            "set url to the final address"
                        )
                    return f"answered {status}"
                reason = f"answered {status}"
                asked = _retry_after(response)
            self._away = self._answered
            if self._pause.count == waits:
                wait = self._pause.begin(asked, self._ending)
                logger.error(
                    "HttpEgress: %s %s. Retrying in %.3gs", self._server, reason, wait
                )
            elif asked is not None:
                self._pause.extend(asked)
            if self._ending and unreachable:
                raise _GiveUp

    async def _wait(self) -> None:
        """Waits until the shared pause ends.

        When the run ends, a wait the server did not ask for ends at once, and the
        requests are given up when the server has taken none for 25 seconds.
        """
        started = self._ending
        while True:
            now = time.monotonic()
            if self._ending:
                if self._pause.ending_since is None:
                    self._pause.ending_since = now
                failing_since = self._pause.failing_since
                if (
                    failing_since is not None
                    and now - max(failing_since, self._pause.ending_since)
                    > ENDING_SECONDS
                ):
                    raise _GiveUp
            left = self._pause.until - now
            if left <= 0 or (self._ending and not started and not self._pause.asked):
                return
            await asyncio.sleep(min(left, 0.1))
