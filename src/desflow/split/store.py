"""The runs of a job on several computers, which swap their changes through Redis.

Each part of the job is one command on one computer. A part holds a key of its own in the
store while it runs, and renews it. All parts write to one stream and read all of it, so
each change is written once whatever the number of runs. Nothing of an earlier start of
the job is read again: the name of the stream is made from the keys of all parts, and each
start of a part has a new one.
"""

import dataclasses
import functools
import hashlib
import json
import logging
import threading
import time
import uuid
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, TypeVar, cast

import redis

from desflow.split.encoding import pack, unpack
from desflow.split.job import SplitFailed
from desflow.split.link import Failure, JobStopped, RunEnd
from desflow.split.windows import Swap, Taken
from desflow.split.worker import Job, run_one

logger = logging.getLogger(__name__)

_Method = TypeVar("_Method", bound=Callable[..., Any])

# How long a part may be silent, in seconds, and how often it renews its key
_ALIVE = 30
_RENEW = 10
# How long one read of the stream waits, in milliseconds, before the keys are looked at
_LOOK = 1000
# Seconds after which the log says again who the others wait for
_LONG_WAIT = 60.0

# The kinds of message in the stream: a part has seen all others, the first part has
# prepared the sinks, the changes of a window, and the end of the job with its reason
_READY, _PREPARED, _WINDOW, _FAILED = range(4)


_NO_ADDRESS = (
    "the store is not the address of a Redis server, such as redis://host:6379"
)
# What the library raises for an option or a host name that cannot be right
_WRONG_ADDRESS = (TypeError, ValueError, AttributeError)


# A key is changed only while this part holds it. Between a read and a change of its own,
# the key could run out and another start of the part could take it
_GIVE_BACK = """
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end
return 0
"""
_KEEP = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('expire', KEYS[1], ARGV[2])
end
return 0
"""


class StoreError(RuntimeError):
    """The store cannot be used, or another part does not fit to this one."""


def run_in_store(
    job: Job,
    index: int,
    url: str,
    name: str,
    given_seed: Optional[int],
    before: List[Callable[[], Any]],
) -> Tuple[Job, RunEnd]:
    """Does one part of a job in this process, and swaps its changes with the others
    through a store.

    Args:
        job: What to run. The seed and the start are those of the first part.
        index: The number of the part, from 0.
        url: The address of the Redis server.
        name: The name of the job, the same for each part.
        given_seed: The seed that the model or the command gives, or None.
        before: The functions that prepare the sinks, which the first part calls.

    Returns:
        Tuple[Job, RunEnd]: The job as it ran, with the seed of the first part, and what
            this part gave.

    Raises:
        SplitFailed: If this part or another one fails. The sinks are closed.
        StoreError: If the store cannot be used, or the parts do not fit together.
    """
    try:
        client = redis.Redis.from_url(url, socket_connect_timeout=10, socket_timeout=30)
    except ValueError:
        # The error of the library can hold a piece of the password
        raise StoreError(_NO_ADDRESS) from None
    link = StoreLink(client, job, index, name)
    try:
        job = link.join(given_seed)
        if index == 0:
            for setup in before:
                setup()
        link.prepared()
        return job, run_one(job, index, link)
    except JobStopped as stopped:
        raise SplitFailed(str(stopped)) from None
    except (KeyboardInterrupt, StoreError) as error:
        link.fail(Failure(f"{job.name(index)} was stopped: {error}".rstrip(": ")))
        raise
    except BaseException as error:
        # run_one has told the others of an error of the run itself
        text = f"{job.name(index)} failed: {type(error).__name__}: {error}"
        link.fail(Failure(text))
        assert link.failure is not None  # fail() keeps the first
        if link.failure.trace is not None:
            logger.error(link.failure.trace.rstrip())
        raise SplitFailed(link.failure.message) from None
    finally:
        link.leave()


def _reaches(method: _Method) -> _Method:
    """Has a method that talks to the server raise `StoreError` for an error of it. A
    model can use a server of its own, whose errors are the model's."""

    @functools.wraps(method)
    def called(*args: Any, **kwargs: Any) -> Any:
        try:
            return method(*args, **kwargs)
        except redis.RedisError as error:
            raise StoreError(f"the store does not answer: {error}") from None

    return cast(_Method, called)


class StoreLink:
    """The link of a part to the others through a stream in Redis.

    Args:
        client: The client of the server.
        job: What to run.
        index: The number of the part, from 0.
        name: The name of the job.

    Attributes:
        failure: Why this part failed, or None.
    """

    def __init__(self, client: Any, job: Job, index: int, name: str):
        self._client = client
        self._job = job
        self._index = index
        self._name = name
        self._id = uuid.uuid4().hex
        self._keys = [
            f"desflow:split:{name}:part:{i + 1}" for i in range(job.split.runs)
        ]
        self._mine = b""
        # What each part wrote in its key, once all are there
        self._parts: List[bytes] = []
        self._stream = ""
        self._last = b"0"
        self._active: Set[int] = set(range(job.split.runs))
        # The changes that came for a later window than this run waits for
        self._came: Dict[Tuple[int, int], Swap] = {}
        # The number of the window that this run is in
        self._number = 1
        # What came before this part had seen that all others are ready
        self._early: List[Tuple[Any, ...]] = []
        self.failure: Optional[Failure] = None
        # Set when another program holds the key, or it was not renewed in time
        self._lost = False
        self._left = threading.Event()

    # ------------------------------------------------- the start

    def join(self, given_seed: Optional[int]) -> Job:
        """Waits until every part of the job has started.

        Args:
            given_seed: The seed that the model or the command gives, or None.

        Returns:
            Job: The job with the seed and the start of the first part.

        Raises:
            StoreError: If this part runs already, or a part has other settings.
        """
        job = self._job
        settings = {
            "split": dataclasses.asdict(job.split),
            "until": str(job.until),
            "drain": str(job.drain),
            "seed": given_seed,
            "version": _version(),
        }
        mine = {
            "id": self._id,
            "settings": settings,
            "seed": job.seed,
            "now": job.now.isoformat(),
            "start": None if job.start is None else job.start.isoformat(),
        }
        self._mine = json.dumps(mine).encode()
        self._take_place()
        threading.Thread(target=self._renew, daemon=True).start()
        first = self._wait_for_all(settings)
        start = first["start"] and datetime.fromisoformat(first["start"])
        if start is not None and job.start is not None and job.start.tzinfo:
            # The text has only the offset of that moment, and the run needs the zone
            start = start.astimezone(job.start.tzinfo)
        self._job = dataclasses.replace(
            job,
            seed=first["seed"],
            now=datetime.fromisoformat(first["now"]),
            start=start,
        )
        return self._job

    @_reaches
    def _take_place(self) -> None:
        """Writes the key of this part. A key that is there belongs to a part that runs,
        or to one that ended without a word: then it is gone after `_ALIVE` seconds."""
        key = self._keys[self._index]
        until, said = time.monotonic() + _ALIVE + _RENEW, False
        while not self._set(key):
            what = f"part {self._index + 1} of job '{self._name}'"
            if time.monotonic() > until:
                raise StoreError(f"{what} runs already")
            if not said:
                logger.info(
                    f"The store holds a key of {what} from an earlier start. Waiting "
                    f"up to {_ALIVE} s until it is gone."
                )
                said = True
            time.sleep(0.5)

    def _set(self, key: str) -> Any:
        """Writes a key that is not there, and returns whether it did. This is the first
        call to the server."""
        try:
            return self._client.set(key, self._mine, nx=True, ex=_ALIVE)
        except _WRONG_ADDRESS:
            raise StoreError(_NO_ADDRESS) from None

    def _wait_for_all(self, settings: Dict[str, Any]) -> Dict[str, Any]:
        """Waits until all parts have seen the same keys, and returns what the first part
        wrote. A key can be left from a part that ended without a word, so a part counts
        only once it has answered."""
        ready: Set[int] = set()
        said = time.monotonic() - _LONG_WAIT + 5
        while True:
            self._check_place()
            parts = self._held()
            there = [part for part in parts if part is not None]
            if len(there) == len(parts) and there != self._parts:
                self._parts, ready, self._last = there, set(), b"0"
                self._early = []
                self._check_settings(settings)
                digest = hashlib.sha256(b"".join(there)).hexdigest()[:16]
                self._stream = f"desflow:split:{self._name}:{digest}"
                self._write((_READY, self._index))
            if self._stream:
                # A part that had seen all others can have failed and left since, and its
                # messages say so
                for message in self._read(wait=None not in parts):
                    if message[0] == _READY:
                        ready.add(message[1])
                    else:
                        self._early.append(message)
                if len(ready) == len(self._keys):
                    for message in self._early:
                        if message[0] == _FAILED:
                            self._keep(message)
                    return json.loads(self._parts[0])
            if None in parts:
                time.sleep(0.2)
            if time.monotonic() - said >= _LONG_WAIT:
                said = time.monotonic()
                late = [i + 1 for i, part in enumerate(parts) if part is None]
                late = late or [i + 1 for i in sorted(self._active - ready)]
                logger.info(
                    f"Waiting for part {', '.join(map(str, late))} of job "
                    f"'{self._name}' to start."
                )

    def _check_settings(self, settings: Dict[str, Any]) -> None:
        """Refuses a part that was started with other settings."""
        for number, part in enumerate(self._parts, start=1):
            others = json.loads(part)["settings"]
            for key, value in settings.items():
                if others.get(key) != value:
                    raise StoreError(
                        f"part {number} of job '{self._name}' has another {key}: "
                        f"{others.get(key)}, and this part has {value}"
                    )

    def prepared(self) -> None:
        """Says in the first part that the sinks are prepared, and waits for that in the
        others."""
        if self._index == 0:
            self._write((_PREPARED, 0))
            return
        messages, self._early = self._early, []
        while True:
            for message in messages:
                self._keep(message)
            if any(message[0] == _PREPARED for message in messages):
                return
            messages = self._read()
            if not messages:
                self._check_alive({0})

    # ------------------------------------------------- the windows

    def swap(self, number: int, swap: Swap) -> Taken:
        """See `Link.swap`.

        Args:
            number: The number of the window, from 1.
            swap: The changes of this run.
        """
        self._number = number
        self._write((_WINDOW, self._index, number, swap.changes, swap.leaves))
        self._came[number, self._index] = swap
        since = time.monotonic()
        while True:
            missing = {i for i in self._active if (number, i) not in self._came}
            if not missing:
                break
            messages = self._read()
            for message in messages:
                self._keep(message)
            if not messages:
                self._check_alive(missing)
                if time.monotonic() - since > _LONG_WAIT:
                    since = time.monotonic()
                    late = ", ".join(str(i + 1) for i in sorted(missing))
                    logger.info(f"Waiting for the changes of part {late}.")
        taken: Taken = []
        for index in sorted(self._active):
            theirs = self._came.pop((number, index))
            taken.append((index, theirs.changes))
            if theirs.leaves:
                self._active.discard(index)
        return taken

    def _keep(self, message: Tuple[Any, ...]) -> None:
        """Keeps the changes of a window, or ends the run with the reason of another."""
        if message[0] == _WINDOW:
            _, index, number, changes, leaves = message
            # A write that the client had to repeat can come twice
            if number >= self._number:
                self._came[number, index] = Swap(changes, leaves)
        elif message[0] == _FAILED and message[1] != self._index:
            raise JobStopped(f"{message[2]}. This run was stopped")

    def _check_alive(self, missing: Set[int]) -> None:
        """Ends the run when a part that it waits for is gone. The part may have written
        its last changes just before, so the stream is read once more first."""
        self._check_place()
        parts = self._held()
        gone = [i for i in sorted(missing) if parts[i] != self._parts[i]]
        if not gone:
            return
        for message in self._read(wait=False):
            self._keep(message)
        for index in gone:
            if (self._number, index) not in self._came:
                raise JobStopped(
                    f"{self._job.name(index)} ended without a word. This run was stopped"
                )

    def _check_place(self) -> None:
        if self._lost:
            raise JobStopped(
                f"{self._job.name(self._index)} did not reach the store for {_ALIVE} s, "
                f"so the others take it for gone. This run was stopped"
            )

    # ------------------------------------------------- the end

    def fail(self, failure: Failure) -> None:
        """See `Link.fail`.

        Args:
            failure: Why.
        """
        if self.failure is not None:
            return
        self.failure = failure
        if not self._stream:
            return  # nobody listens yet
        try:
            self._write((_FAILED, self._index, failure.message))
        except StoreError:
            pass  # the others find that the key of this part is gone

    def closing(self) -> None:
        """See `Link.closing`. The key stays until the sinks are closed."""

    def leave(self) -> None:
        """Gives the place of this part back, so the job can start again at once."""
        self._left.set()
        key = self._keys[self._index]
        try:
            self._client.eval(_GIVE_BACK, 1, key, self._mine)
        except (redis.RedisError, *_WRONG_ADDRESS):
            pass  # it is gone after `_ALIVE` seconds
        self._client.close()

    # ------------------------------------------------- the store

    @_reaches
    def _held(self) -> List[Optional[bytes]]:
        """What the key of each part holds now."""
        return self._client.mget(self._keys)

    @_reaches
    def _write(self, message: Tuple[Any, ...]) -> None:
        """Adds a message to the stream. A part is at most one window ahead of another,
        so nobody misses a message that leaves at the length given here."""
        length = 8 * len(self._keys)
        pipe = self._client.pipeline(transaction=False)
        pipe.xadd(self._stream, {b"m": pack(message)}, maxlen=length, approximate=False)
        pipe.expire(self._stream, 2 * _ALIVE)
        pipe.execute()

    @_reaches
    def _read(self, wait: bool = True) -> List[Tuple[Any, ...]]:
        """The messages since the last call, waiting up to a second for one."""
        block = _LOOK if wait else None
        found = self._client.xread({self._stream: self._last}, block=block)
        messages = []
        # With RESP3 the library gives a mapping, some versions with a list around the
        # entries of a stream
        streams = found.items() if isinstance(found, dict) else found or ()
        for _, entries in streams:
            if entries and isinstance(entries[0], list):
                (entries,) = entries
            for place, fields in entries:
                self._last = place
                messages.append(unpack(fields[b"m"]))
        return messages

    def _renew(self) -> None:
        """Keeps the key of this part and the stream, on a thread, while the run goes on:
        a window can take longer than their time limit."""
        renewed, key = time.monotonic(), self._keys[self._index]
        while not self._left.wait(_RENEW):
            try:
                if not self._client.eval(_KEEP, 1, key, self._mine, _ALIVE):
                    self._lost = True
                    return
                if self._stream:
                    self._client.expire(self._stream, 2 * _ALIVE)
                renewed = time.monotonic()
            except redis.RedisError as error:
                logger.warning(f"The store did not answer: {error}")
                if time.monotonic() - renewed > _ALIVE:
                    self._lost = True
                    return


def _version() -> str:
    from desflow import __version__

    return __version__
