"""Decisions: a value the model asks a program outside it for, and waits for.

`env.decide(...)` sends a request to a source, a `BaseDecisions` such as
`KafkaDecisions` or `PythonDecisions`, or a `DecisionLog` of an earlier run, and gives
an event that succeeds with the answer. `DecisionDesk` holds the open requests of a run.

While the factor is 0 the clock stops until the answers come. In a paced run the clock
goes on, and an answer applies when it arrives. Either way one event, after every normal
event of its time, applies all the answers of that time in the order of the requests, so
a run repeated from its log goes the same way.
"""

import asyncio
import contextlib
import json
import logging
import queue
import threading
import uuid
from collections import deque
from dataclasses import dataclass, field
from functools import partial
from heapq import heappush
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Deque,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    Union,
)

import simpy
import simpy.rt
from simpy.events import NORMAL, EventPriority

from desflow.connectors.decisions.base import BaseDecisions
from desflow.core.observer import WAIT_SLICE
from desflow.core.streams import worth_logging
from desflow.utils import checked_seconds

if TYPE_CHECKING:
    from desflow.core.environment import DynamicRealtimeEnvironment

logger = logging.getLogger(__name__)

# How often a paced run looks for answers while a request is open, in real seconds
_LOOK_EVERY = 0.005
# How long the end of a run waits for the thread of the sources
_STOP_SECONDS = 5.0
# The status in the event record of a decision, and of a request that ended without one
DECIDED = "decided"
UNDECIDED = "undecided"


@dataclass(frozen=True)
class _Logged:
    """A request of an earlier run, and how it ended."""

    asked_at: float
    ended_at: float
    decided: bool
    answer: Any = None

    def same_as(self, other: "_Logged") -> bool:
        """Whether both are the record of one request, in a file of any kind."""
        mine = (self.asked_at, self.ended_at, self.decided)
        theirs = (other.asked_at, other.ended_at, other.decided)
        return mine == theirs and (
            _without_none(self.answer) == _without_none(other.answer)
        )


class DecisionLog:
    """
    The decisions of an earlier run, which give each one again after the same delay.

    A decision is found by the entity's key, the task and the number of the entity's
    visit to that task. The records are the events with the status `decided`, and those
    with the status `undecided` for a request that an interrupt or the end of the run
    ended first. Every sink that takes events receives both.
    """

    def __init__(self, source: Union[str, Path, Iterable[Mapping[str, Any]]]):
        """
        Reads the decisions.

        Args:
            source: A JSONL or Parquet file of records, a folder of such files, or the
                records themselves.

        Raises:
            ValueError: If the file does not exist or cannot be read, or it holds no
                decision or those of more than one run.
        """
        self._requests: Dict[Tuple[str, str, int, int], _Logged] = {}
        for record in _log_records(source):
            found = _logged(record)
            if found is None:
                continue
            place, request = found
            # A folder can hold the same records twice, as JSONL and as Parquet
            if not self._requests.setdefault(place, request).same_as(request):
                key, task, visit, _ = place
                raise ValueError(
                    f"the log holds the decisions of more than one run: '{key}' at "
                    f"task '{task}', visit {visit}, has two; give the records of one run"
                )
        if not self._requests:
            shown = source if isinstance(source, (str, Path)) else "the records given"
            raise ValueError(
                f"{shown} holds no decision; a log is the events of an earlier run, "
                f"with the status '{DECIDED}'"
            )

    def _request(self, place: Tuple[str, str, int, int]) -> Optional[_Logged]:
        """A request by its key, task, visit and number in the visit, or None."""
        return self._requests.get(place)


def _without_none(value: Any) -> Any:
    """A value without the empty fields of its mappings, which Parquet adds."""
    if isinstance(value, Mapping):
        return {k: _without_none(v) for k, v in value.items() if v is not None}
    return [_without_none(v) for v in value] if isinstance(value, list) else value


def _logged(record: Any) -> Optional[Tuple[Tuple[str, str, int, int], _Logged]]:
    """The place and the request of a record, or None for a record of another kind. An
    event of the model itself can have the same status."""
    if not isinstance(record, Mapping):
        return None
    # A storage sink writes each field of the value in a column of its own
    value = record if "asked_at" in record else record.get("value")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, Mapping):
        return None
    decided = value.get("status") == DECIDED
    if not decided and value.get("status") != UNDECIDED:
        return None
    try:
        place = (
            str(value["key"]),
            str(value["task"]),
            int(value["visit"]),
            int(value["request"]),
        )
        return place, _Logged(
            asked_at=float(value["asked_at"]),
            ended_at=float(value["answered_at" if decided else "ended_at"]),
            decided=decided,
            answer=value["answer"] if decided else None,
        )
    except (KeyError, TypeError, ValueError):
        return None


def _log_records(source: Any) -> Iterable[Any]:
    """The records of a log: of one file, of every file in a folder, or as given."""
    if not isinstance(source, (str, Path)):
        yield from source
        return
    path = Path(source)
    if path.is_dir():
        # The answer of a JSONL file is used where both hold one, because it is exact
        files = [*sorted(path.rglob("*.jsonl")), *sorted(path.rglob("*.parquet"))]
    else:
        files = [path]
    for file in files:
        if file.suffix == ".parquet":
            import pyarrow.parquet as pq

            yield from pq.read_table(file).to_pylist()
            continue
        try:
            with file.open(encoding="utf-8") as lines:
                for number, line in enumerate(lines, 1):
                    if line.strip():
                        try:
                            yield json.loads(line)
                        except ValueError:
                            raise ValueError(
                                f"{file}, line {number}: it is not JSON"
                            ) from None
        except OSError as error:
            raise ValueError(f"{file} could not be read: {error}") from None


Source = Union[BaseDecisions, DecisionLog]


def _checked_timeout(value: Any) -> Optional[float]:
    if value is None:
        return None
    seconds = float(checked_seconds(value, "a decision's timeout", ends=True))
    if seconds == 0:
        raise ValueError("a decision's timeout must be above 0")
    return seconds


@dataclass(frozen=True)
class Decide:
    """What a task asks a source, its `decide` key.

    Attributes:
        source: The name of the source, `from` in the mapping.
        send: The values the source decides on, each a constant or a generator.
        into: The entity attribute that holds the answer.
        timeout: Simulation seconds after which `default` is the answer, or None.
        default: The answer when none came.
    """

    source: str
    into: str
    send: Dict[str, Any] = field(default_factory=dict)
    timeout: Optional[float] = None
    default: Any = None

    @classmethod
    def of(cls, given: Union["Decide", Mapping[str, Any]]) -> "Decide":
        """Reads the mapping a task gives.

        Args:
            given: The keys `from`, `into`, `send`, `timeout` and `default`.

        Raises:
            ValueError: If a key is unknown, missing or malformed.
        """
        if isinstance(given, Decide):
            return given
        keys = {"from", "into", "send", "timeout", "default"}
        if not isinstance(given, Mapping) or not {*given} <= keys:
            raise ValueError(
                "decide is a mapping of from, into, send, timeout and default, got "
                f"{given!r}"
            )
        for key in ("from", "into"):
            if not isinstance(given.get(key), str) or not given[key]:
                raise ValueError(f"decide needs {key}, a name")
        send = {} if given.get("send") is None else given["send"]
        if not isinstance(send, Mapping):
            raise ValueError(f"decide send is a mapping of values, got {send!r}")
        return cls(
            source=given["from"],
            into=given["into"],
            send=dict(send),
            timeout=_checked_timeout(given.get("timeout")),
            default=given.get("default"),
        )


class Decision(simpy.Event):
    """The wait for one answer, which `env.decide(...)` returns.

    It succeeds with the answer, or with the default when none came in time.

    Attributes:
        request: What was sent: `id`, `key`, `visit`, `task`, `sim_ts` and `send`.
    """

    def __init__(
        self,
        env: "DynamicRealtimeEnvironment",
        request: Dict[str, Any],
        number: int,
        default: Any,
        instance: Any,
        close: Callable[["Decision"], None],
    ) -> None:
        super().__init__(env)
        self.request = request
        self._number = number
        self.default = default
        self.instance = instance
        self.asked_at = env.now
        self._close = close

    def cancel(self) -> None:
        """Ends the request. An answer that comes later is dropped. A process that was
        interrupted, or stopped waiting for another reason, calls it. It does nothing
        once the answer has come."""
        if not self.triggered:
            self._close(self)


@dataclass
class _Reply:
    """One answer, as the thread of the sources gives it to the simulation."""

    request_id: str
    value: Any = None
    error: Any = None


def _asked_as(request_id: str) -> int:
    """The number of a request in its run, which its id ends with."""
    return int(request_id.rpartition("-")[2])


class DecisionDesk:
    """The sources of a run's decisions, and its open requests.

    Args:
        env: The run's environment.
        sources: Each source under its name.
        ingress: Whether the run has its ingress. Without it, a source outside the
            process gives the default of each decision.
    """

    def __init__(
        self,
        env: "DynamicRealtimeEnvironment",
        sources: Mapping[str, Source],
        ingress: bool = True,
    ) -> None:
        self._env = env
        self.sources = dict(sources)
        self._off = {
            name
            for name, source in self.sources.items()
            if isinstance(source, BaseDecisions)
            and source.needs_ingress
            and not ingress
        }
        self._open: Dict[str, Tuple[Decision, str]] = {}
        self._visits: Dict[Tuple[str, str], int] = {}
        self._replies: "queue.SimpleQueue[_Reply]" = queue.SimpleQueue()
        # A part no other run has, so an answer left on a topic matches no request
        self._run = uuid.uuid4().hex[:12]
        self._asked = 0
        self._unknown = 0
        self._failed = 0
        self._missing = 0
        # Real time each open request was sent at, for the wait at factor 0
        self._sent: Dict[str, float] = {}
        # The answers that apply at a time, and the events scheduled to apply them. The
        # second part of a time is True for the requests that got no answer in a log.
        self._due: Dict[Tuple[float, bool], Dict[str, Tuple[Any, str]]] = {}
        self._woken: Set[Tuple[float, bool, bool]] = set()
        # How many requests each visit has made
        self._numbers: Dict[Tuple[str, str, int], int] = {}
        self._looking = False
        self._dead: Dict[str, str] = {}
        self._inboxes: Dict[str, "asyncio.Queue[Dict[str, Any]]"] = {}
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        live = {
            name: source
            for name, source in self.sources.items()
            if isinstance(source, BaseDecisions) and name not in self._off
        }
        for name in sorted(self._off):
            _warn_no_ingress(name)
        if live:
            ready = threading.Event()
            self._thread = threading.Thread(
                target=self._serve, args=(live, ready), daemon=True
            )
            self._thread.start()
            ready.wait()

    @property
    def waits(self) -> bool:
        """Whether a request is open, so a run with no end of its own goes on."""
        return bool(self._open)

    # The thread of the sources

    def _serve(self, live: Dict[str, BaseDecisions], ready: threading.Event) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        self._inboxes = {name: asyncio.Queue() for name in live}
        loop.call_soon(ready.set)

        async def serve(name: str, source: BaseDecisions) -> None:
            # A `run` that is not `async` fails here, in the task of its source
            await source.run(self._inboxes[name], self._reply)

        tasks = []
        for name, source in live.items():
            task = loop.create_task(serve(name, source))
            task.add_done_callback(partial(self._ended, name))
            tasks.append(task)
        try:
            loop.run_forever()
        finally:
            for task in tasks:
                task.cancel()
            loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
            loop.close()

    def _reply(self, request_id: str, value: Any = None, error: Any = None) -> None:
        if error is None:
            try:
                # A copy, because the source may change what it answered before the
                # simulation reads it
                value = self._env.json_value(value)
            except (TypeError, ValueError):
                error = f"a record cannot hold the answer, a {type(value).__name__}"
        self._replies.put(_Reply(request_id, value, error))

    def _ended(self, name: str, task: "asyncio.Task[None]") -> None:
        """Notes that a source stopped, so its requests get their default at once."""
        if task.cancelled():
            return
        reason = str(task.exception() or "it returned")
        logger.error(f"Decisions '{name}' stopped: {reason}")
        self._dead[name] = reason
        self._replies.put(_Reply(""))

    def finish(self) -> None:
        """Ends the open requests at the end of the run, while the sinks still take
        their records."""
        if self._open:
            logger.warning(f"The run ended with {len(self._open)} decisions open")
        for decision, _ in list(self._open.values()):
            self._withdraw(decision)

    def close(self) -> None:
        """Stops the sources, and counts the answers that came too late."""
        if self._thread is None or self._loop is None:
            return
        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
        except RuntimeError:
            pass  # the loop has closed
        self._thread.join(timeout=_STOP_SECONDS)
        while not self._replies.empty():
            self._read(self._replies.get_nowait(), {})

    # The simulation

    def visit(self, key: Any, task: str) -> int:
        """Counts one more visit of an entity to a task, from 1.

        Args:
            key: The entity's key.
            task: The task's name.
        """
        place = (str(key), task)
        self._visits[place] = self._visits.get(place, 0) + 1
        return self._visits[place]

    def ask(
        self,
        source: str,
        send: Optional[Mapping[str, Any]] = None,
        *,
        key: Any = "",
        task: str = "",
        visit: Optional[int] = None,
        instance: Any = None,
        timeout: Optional[float] = None,
        default: Any = None,
    ) -> Decision:
        """Sends a request and returns the wait for its answer.

        Args:
            source: The name of the source.
            send: The values the source decides on.
            key: The entity's key.
            task: The task's name.
            visit: The number of the entity's visit to the task; None counts it here.
            instance: The task's instance id, for the record.
            timeout: Simulation seconds after which `default` is the answer. The clock
                stands still during a wait at factor 0, where `wait_limit` applies.
            default: The answer when none came.

        Raises:
            ValueError: If there is no source of that name, or `timeout` is not above 0.
        """
        if source not in self.sources:
            known = ", ".join(sorted(self.sources)) or "none"
            raise ValueError(f"there are no decisions '{source}'; there are: {known}")
        timeout = _checked_timeout(timeout)
        env = self._env
        self._asked += 1
        request = {
            "id": f"{self._run}-{self._asked}",
            "key": str(key),
            "visit": self.visit(key, task) if visit is None else visit,
            "task": task,
            "sim_ts": float(env.now),
            "send": env.json_value(dict(send or {})),
        }
        place = (request["key"], task, request["visit"])
        number = self._numbers[place] = self._numbers.get(place, 0) + 1
        decision = Decision(env, request, number, default, instance, self._withdraw)
        self._open[request["id"]] = (decision, source)
        kept = self.sources[source]
        if isinstance(kept, DecisionLog):
            self._from_log(kept, decision)
        elif source in self._off or source in self._dead:
            self._settle_at(float(env.now), decision, default, "default")
        else:
            self._sent[request["id"]] = simpy.rt.monotonic()
            assert self._loop is not None
            self._loop.call_soon_threadsafe(self._inboxes[source].put_nowait, request)
            if env.factor == 0:
                self._wake(float(env.now))
            else:
                self._look()
                if timeout is not None:
                    # An event of desflow's own, so a run with no end of its own does
                    # not go on for a timeout whose answer has come
                    when = float(env.now + timeout)
                    self._settle_at(when, decision, default, "default", own=True)
        return decision

    def _from_log(self, log: DecisionLog, decision: Decision) -> None:
        """Gives a request what the same request of the earlier run got, and when."""
        request, now = decision.request, float(self._env.now)
        place = (request["key"], request["task"], request["visit"], decision._number)
        logged = log._request(place)
        if logged is not None:
            # The time itself, because a delay added again can differ in its last digit
            when = max(logged.ended_at, now)
            if logged.asked_at != now:
                when = now + max(logged.ended_at - logged.asked_at, 0.0)
            if logged.decided:
                self._settle_at(when, decision, logged.answer, "log")
            else:
                # What ended the request ends it again, unless the model has changed
                default = decision.default
                self._settle_at(when, decision, default, "default", last=True)
            return
        self._missing += 1
        if worth_logging(self._missing):
            logger.warning(
                f"The log has no decision for '{request['key']}' at task "
                f"'{request['task']}', visit {request['visit']}, so its default is "
                f"used; {self._missing} so far."
            )
        self._settle_at(now, decision, decision.default, "default")

    def _settle_at(
        self,
        when: float,
        decision: Decision,
        value: Any,
        how: str,
        last: bool = False,
        own: bool = False,
    ) -> None:
        """Settles a decision at a time, unless it has ended by then.

        Args:
            when: The simulation time.
            decision: The decision.
            value: Its answer.
            how: The `source` of its record.
            last: Whether it comes after what the other answers of that time cause.
            own: Whether the event is one of desflow's own, which keeps no run going.
        """
        self._due.setdefault((when, last), {})[decision.request["id"]] = (value, how)
        self._wake(when, last, own)

    def _wake(self, when: float, last: bool = False, own: bool = False) -> None:
        """Schedules one event that applies the answers of a time, after every normal
        event of that time."""
        if (when, last, own) in self._woken:
            return
        self._woken.add((when, last, own))
        env = self._env
        event = env.internal_event() if own else simpy.Event(env)
        event._ok, event._value = True, None
        assert event.callbacks is not None
        event.callbacks.append(lambda _: self._apply_due(when, last, own))
        priority = EventPriority(NORMAL + (2 if last else 1))
        # Not `env.schedule`, which takes a delay and would round the time
        heappush(env._queue, (when, priority, next(env._eid), event))

    def _apply_due(self, when: float, last: bool, own: bool) -> None:
        """Applies the answers of a time, at factor 0 after a wait for those that have
        not come."""
        self._woken.discard((when, last, own))
        found = self._due.pop((when, last), {})
        if self._env.factor == 0 and self._sent:
            self._gather(found)
        # In the order they were asked, which is that of `_open`
        for request_id in sorted(found.keys() & self._open.keys(), key=_asked_as):
            if request_id in self._open:
                self._settle(self._open[request_id][0], *found[request_id])

    def _drop(self, decision: Decision) -> None:
        self._open.pop(decision.request["id"], None)
        self._sent.pop(decision.request["id"], None)

    def _withdraw(self, decision: Decision) -> None:
        """Ends a request without an answer, and records that, so a log repeats it."""
        if decision.request["id"] not in self._open:
            return
        self._drop(decision)
        self._record(decision, UNDECIDED, {"ended_at": float(self._env.now)})

    def _record(self, decision: Decision, status: str, end: Dict[str, Any]) -> None:
        """Publishes how a request ended."""
        request = decision.request
        self._env.publish_decision(
            request["key"],
            {
                "status": status,
                "key": request["key"],
                "visit": request["visit"],
                "request": decision._number,
                "task": request["task"],
                "asked_at": float(decision.asked_at),
                **end,
            },
            task=request["task"] or None,
            instance=decision.instance,
        )

    def _settle(self, decision: Decision, value: Any, how: str) -> None:
        """Gives a decision its answer and writes the record of it.

        The model gets what the record holds, so a run repeated from its log gets the
        same. It is a copy, so an entity that changes its answer changes no other's.
        """
        self._drop(decision)
        value = self._env.json_value(value)
        now = float(self._env.now)
        end = {"answered_at": now, "answer": value, "source": how}
        self._record(decision, DECIDED, end)
        decision.succeed(value)

    def _read(self, reply: _Reply, found: Dict[str, Tuple[Any, str]]) -> None:
        """Puts the answer of one reply under its request."""
        if reply.request_id not in self._open or reply.request_id in found:
            if reply.request_id:
                self._unknown += 1
                if worth_logging(self._unknown):
                    logger.warning(
                        f"Dropped the answer of request '{reply.request_id}', which "
                        f"is not open; {self._unknown} dropped so far."
                    )
            return
        decision, source = self._open[reply.request_id]
        if reply.error is None:
            found[reply.request_id] = (reply.value, "answer")
            return
        self._failed += 1
        if worth_logging(self._failed):
            logger.warning(
                f"Decisions '{source}' gave no answer: {reply.error}; the default is "
                f"used, {self._failed} times so far."
            )
        found[reply.request_id] = (decision.default, "default")

    # Factor 0

    def _gather(self, found: Dict[str, Tuple[Any, str]]) -> None:
        """Waits for the answer of every open request that was sent."""
        env = self._env
        # The requests of each source, the one sent first at the front. Its limit ends
        # before those behind it, so each turn looks at the front alone
        waiting: Dict[str, Deque[str]] = {}
        for request_id in self._sent:
            waiting.setdefault(self._open[request_id][1], deque()).append(request_id)
        while not env._ending():
            # An answer that is here already is not late, however long the model took
            with contextlib.suppress(queue.Empty):
                while True:
                    self._read(self._replies.get_nowait(), found)
            now = simpy.rt.monotonic()
            left = []
            for source, requests in waiting.items():
                kept = self.sources[source]
                assert isinstance(kept, BaseDecisions)
                while requests and source not in self._dead:
                    request_id = requests[0]
                    # A callback of the observer's step can cancel a request
                    if request_id in self._sent and request_id not in found:
                        until = self._sent[request_id] + kept.wait_limit
                        if until > now:
                            left.append(until - now)
                            break
                        self._read(
                            _Reply(
                                request_id,
                                error=f"none came in {kept.wait_limit:g} real seconds",
                            ),
                            found,
                        )
                    requests.popleft()
            if not left:
                break
            try:
                reply = self._replies.get(timeout=min(WAIT_SLICE, *left))
            except queue.Empty:
                observer = env._observer
                if observer is not None and observer.while_waiting():
                    observer.before_step()
                continue
            self._read(reply, found)
        else:
            # The run ends here; one that goes on later waits again
            self._wake(float(env.now))
        self._add_dead(found)

    def _add_dead(self, found: Dict[str, Tuple[Any, str]]) -> None:
        """Gives the default to the open requests of a source that stopped."""
        if not self._dead:
            return
        for request_id, (decision, source) in self._open.items():
            if source in self._dead and request_id not in found:
                found[request_id] = (decision.default, "default")

    # A paced run

    def _look(self) -> None:
        if not self._looking:
            self._looking = True
            self._env.start_internal(self._look_for_answers())

    def _look_for_answers(self) -> Any:
        """Applies the answers that have come, while a request is open."""
        env = self._env
        while self._sent:
            found: Dict[str, Tuple[Any, str]] = {}
            while True:
                try:
                    self._read(self._replies.get_nowait(), found)
                except queue.Empty:
                    break
            self._add_dead(found)
            if found:
                now = float(env.now)
                self._due.setdefault((now, False), {}).update(found)
                self._wake(now)
            yield env.internal_timeout(_LOOK_EVERY / env.factor)
        self._looking = False


_WARNED: List[str] = []


def _warn_no_ingress(name: str) -> None:
    """Says once for a source that a run without its ingress uses the defaults."""
    if name in _WARNED:
        return
    _WARNED.append(name)
    logger.warning(
        f"Decisions '{name}' come from outside the process, and this run has no "
        "ingress, so each one is its default"
    )
