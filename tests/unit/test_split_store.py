"""The parts of a job on several computers find each other in a store, swap their changes
through it, and end together. `tests/integration/test_split_store.py` does the same with a
real server."""

import datetime
import re
import threading
import time
from collections import defaultdict
from functools import partial
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
import redis

from desflow import Split
from desflow.loading import load_context
from desflow.split import store
from desflow.split.encoding import pack
from desflow.split.job import SplitFailed
from desflow.split.link import Failure, JobStopped
from desflow.split.store import StoreError, StoreLink, run_in_store
from desflow.split.windows import Swap
from desflow.split.worker import Job


class Server:
    """What a Redis server does with the commands that a job uses."""

    def __init__(self):
        self.values, self.until = {}, {}
        self.streams = defaultdict(list)
        self.lock = threading.RLock()
        self.numbers = 0
        self.away = False

    def client(self, *args, **kwargs):
        return Client(self)


class Client:
    def __init__(self, server):
        self.server = server

    def _held(self, key):
        if self.server.away:
            raise redis.ConnectionError("no route to the store")
        if self.server.until.get(key, time.monotonic()) < time.monotonic():
            self.server.values.pop(key, None)
        return self.server.values.get(key)

    def set(self, key, value, nx, ex):
        with self.server.lock:
            if nx and self._held(key) is not None:
                return None
            self.server.values[key] = value
            self.server.until[key] = time.monotonic() + ex
            return True

    def get(self, key):
        with self.server.lock:
            return self._held(key)

    def mget(self, keys):
        return [self.get(key) for key in keys]

    def eval(self, script, count, key, mine, *seconds):
        with self.server.lock:
            if self._held(key) != mine:
                return 0
            if "'del'" in script:
                self.server.values.pop(key, None)
            else:
                self.expire(key, *seconds)
            return 1

    def expire(self, key, seconds):
        self.server.until[key] = time.monotonic() + seconds

    def pipeline(self, transaction):
        return self

    def execute(self):
        pass

    def xadd(self, key, fields, maxlen, approximate):
        with self.server.lock:
            self._held(key)
            self.server.numbers += 1
            entries = self.server.streams[key]
            entries.append((self.server.numbers, fields))
            del entries[:-maxlen]

    def xread(self, places, block):
        ((key, last),) = places.items()
        until = time.monotonic() + (block or 0) / 1000
        while True:
            self._held(key)
            found = [e for e in self.server.streams[key] if e[0] > int(last)]
            if found or time.monotonic() >= until:
                return [(key, found)] if found else []
            time.sleep(0.002)

    def close(self):
        pass


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(store, "_ALIVE", 0.6)
    monkeypatch.setattr(store, "_RENEW", 0.1)
    monkeypatch.setattr(store, "_LOOK", 30)
    found = Server()
    with patch("desflow.split.store.redis.Redis.from_url", found.client):
        yield found


NOW = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)


def job(source=None, runs=2, seed=7, until=100.0, **split):
    return Job(source, Split(runs, 10, **split), seed, NOW, NOW, until)


def link(server, index, name="january", **settings):
    return StoreLink(server.client(), job(**settings), index, name)


def together(*calls):
    """Calls each function in a thread, and gives what each returned or raised."""
    found = [None] * len(calls)

    def do(place, call):
        try:
            found[place] = call()
        except BaseException as error:
            found[place] = error

    threads = [
        threading.Thread(target=do, args=each, daemon=True) for each in enumerate(calls)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(20)
        assert not thread.is_alive()
    return found


def joined(server, runs=2, **settings):
    links = [link(server, i, runs=runs, **settings) for i in range(runs)]
    found = together(*(lambda each=each: each.join(7) for each in links))
    assert all(isinstance(each, Job) for each in found), found
    return links


def test_the_parts_swap_their_changes_window_by_window(server):
    links = joined(server, runs=3)

    def go(each):
        taken = []
        for number in range(1, 40):
            data = f"{each._index} in {number}".encode()
            taken.append(each.swap(number, Swap(data, False)))
        return taken

    found = together(*(lambda each=each: go(each) for each in links))
    assert found[0] == found[1] == found[2]
    assert found[0][4] == [(0, b"0 in 5"), (1, b"1 in 5"), (2, b"2 in 5")]
    # Old messages leave the stream
    assert max(map(len, server.streams.values())) <= 24
    for each in links:
        each.leave()
    assert not server.values


def test_a_part_that_leaves_is_not_waited_for(server):
    first, second = joined(server)
    ends = together(
        lambda: first.swap(1, Swap(b"a", False)),
        lambda: second.swap(1, Swap(b"b", True)),
    )
    assert ends[0] == ends[1] == [(0, b"a"), (1, b"b")]
    second.leave()
    assert first.swap(2, Swap(b"c", False)) == [(0, b"c")]
    first.leave()


def test_the_seed_and_the_start_are_those_of_the_first_part(server):
    later = NOW + datetime.timedelta(seconds=5)
    first = StoreLink(server.client(), job(seed=11), 0, "january")
    second = StoreLink(
        server.client(), Job(None, Split(2, 10), 0, later, later, 100.0), 1, "january"
    )
    found = together(lambda: first.join(None), lambda: second.join(None))
    assert [(each.seed, each.now, each.start) for each in found] == [(11, NOW, NOW)] * 2
    first.leave(), second.leave()


def test_the_start_keeps_the_zone_that_the_model_names(server):
    zone = ZoneInfo("Australia/Sydney")
    start = datetime.datetime(2026, 4, 1, tzinfo=zone)
    links = [
        StoreLink(server.client(), Job(None, Split(2, 10), 7, NOW, start, 9.0), i, "a")
        for i in range(2)
    ]
    found = together(*(lambda each=each: each.join(7) for each in links))
    assert [(each.start, each.start.tzinfo) for each in found] == [(start, zone)] * 2
    for each in links:
        each.leave()


@pytest.mark.parametrize("wrap", [lambda e: e, lambda e: [e]], ids=["plain", "nested"])
def test_the_answers_of_resp3_are_read(server, monkeypatch, wrap):
    read = Client.xread
    monkeypatch.setattr(
        Client,
        "xread",
        lambda *args, **kwargs: {
            key: wrap(entries) for key, entries in read(*args, **kwargs)
        },
    )
    first, second = joined(server)
    ends = together(
        lambda: first.swap(1, Swap(b"a", False)),
        lambda: second.swap(1, Swap(b"b", False)),
    )
    assert ends[0] == ends[1] == [(0, b"a"), (1, b"b")]
    first.leave(), second.leave()


def test_the_others_wait_until_the_first_part_has_prepared_the_sinks(server):
    first, second = joined(server)
    waits = threading.Thread(target=second.prepared, daemon=True)
    waits.start()
    time.sleep(0.2)
    assert waits.is_alive()
    first.prepared()
    waits.join(5)
    assert not waits.is_alive()
    first.leave(), second.leave()


def test_a_message_that_comes_with_the_last_ready_one_is_kept(server):
    first, second = link(server, 0), link(server, 1)
    read = second._read

    def late(wait=True):
        time.sleep(0.3)  # so everything that the first part writes comes at once
        return read(wait)

    second._read = late

    def begin():
        first.join(7)
        first.prepared()
        return first.swap(1, Swap(b"a", False))

    def go_on():
        second.join(7)
        second.prepared()
        return second.swap(1, Swap(b"b", False))

    assert together(begin, go_on) == [[(0, b"a"), (1, b"b")]] * 2
    first.leave(), second.leave()


def test_a_part_that_runs_already_is_refused(server):
    first, second = joined(server)
    with pytest.raises(StoreError, match="part 2 of job 'january' runs already"):
        link(server, 1).join(7)
    first.leave(), second.leave()


@pytest.mark.parametrize(
    "settings, named",
    [
        (dict(until=200.0), "another until: 200.0, and this part has 100.0"),
        (dict(share=["tasks.x"]), "another split"),
        (dict(seed=8), "another seed: 8, and this part has 7"),
    ],
)
def test_parts_with_other_settings_do_not_start(server, settings, named):
    first, second = link(server, 0), link(server, 1, **settings)
    seed = settings.get("seed", 7)
    found = together(lambda: first.join(7), lambda: second.join(seed))
    assert all(isinstance(each, StoreError) for each in found)
    assert named in str(found[0])
    first.leave(), second.leave()


def test_a_part_that_is_gone_ends_the_others(server):
    first, second = joined(server)
    second._left.set()  # it renews its key no more, as after a power cut
    with pytest.raises(JobStopped, match="run 2 of 2 ended without a word"):
        first.swap(1, Swap(b"a", False))
    first.leave()


def test_the_last_changes_of_a_part_that_has_left_are_not_lost(server):
    first, second = joined(server)
    second._write((store._WINDOW, 1, 1, b"b", True))
    second.leave()
    assert first.swap(1, Swap(b"a", False)) == [(0, b"a"), (1, b"b")]
    first.leave()


def test_a_start_after_a_crash_waits_for_the_old_key_and_reads_nothing_old(server):
    first, second = joined(server)
    second._write((store._WINDOW, 1, 1, b"old", False))
    second._left.set()
    first._left.set()
    first, second = joined(server)
    found = together(
        lambda: first.swap(1, Swap(b"a", False)),
        lambda: second.swap(1, Swap(b"b", False)),
    )
    assert found == [[(0, b"a"), (1, b"b")]] * 2
    first.leave(), second.leave()


def test_a_failure_ends_the_others_with_its_message(server):
    first, second = joined(server)
    second.fail(Failure("run 2 of 2 failed at 5 s", "Traceback"))
    with pytest.raises(JobStopped, match="^run 2 of 2 failed at 5 s. This run was"):
        first.swap(1, Swap(b"a", False))
    first.leave(), second.leave()


def test_a_failure_before_the_first_part_has_joined_ends_it(server):
    first, second = link(server, 0), link(server, 1)
    read, failed = first._read, threading.Event()

    def late(wait=True):
        failed.wait(10)  # so the readiness and the failure come at once
        return read(wait)

    first._read = late

    def begin():
        first.join(7)
        first.prepared()
        first.swap(1, Swap(b"a", False))

    def fail():
        second.join(7)
        second.fail(Failure("run 2 of 2 failed at 0 s"))
        second.leave()
        failed.set()

    ended, _ = together(begin, fail)
    assert isinstance(ended, JobStopped)
    assert "run 2 of 2 failed at 0 s" in str(ended)
    first.leave()


def test_a_part_that_lost_the_store_for_long_ends(server):
    first, second = joined(server)
    server.away = True
    time.sleep(1)
    server.away = False
    with pytest.raises(JobStopped, match="run 1 of 2 did not reach the store"):
        first.swap(1, Swap(b"a", False))
        first.swap(2, Swap(b"a", False))
    first.leave(), second.leave()


def test_a_message_that_comes_twice_is_used_once(server):
    first, second = joined(server)
    second._write((store._WINDOW, 1, 1, b"b", False))
    second._write((store._WINDOW, 1, 1, b"b", False))
    assert first.swap(1, Swap(b"a", False)) == [(0, b"a"), (1, b"b")]
    second._write((store._WINDOW, 1, 1, b"b", False))
    second._write((store._WINDOW, 1, 2, b"d", False))
    assert first.swap(2, Swap(b"c", False)) == [(0, b"c"), (1, b"d")]
    assert not first._came
    first.leave(), second.leave()


def test_a_message_that_names_a_function_is_not_run(server):
    import pickle

    first, second = joined(server)
    entry = {b"m": pickle.dumps(print)}
    server.client().xadd(first._stream, entry, maxlen=9, approximate=False)
    with pytest.raises(ValueError, match="print is not data"):
        first.swap(1, Swap(b"a", False))
    first.leave(), second.leave()
    assert pack(1)


# --------------------------------------------------- whole parts

MODEL = """
simulation: {sim_id: Shop, factor: 0}
variables: {stock: 1000}
arrivals:
  reviews: {dist: exponential, rate: 0.5, spawn: review}
  orders: {dist: exponential, rate: 1, spawn: order}
tasks:
  review:
    payload: {customer: {gen: integer, bounds: [1, 9]}, number: {gen: sequence}}
  order:
    vars: {found: {gen: lookup, task: review, latest_by: customer}}
    payload:
      number: {gen: expr, expr: "found['number']"}
    on:
      - path: Shop.variables.stock
        value: {gen: expr, expr: "registry['Shop.variables.stock'] - 1"}
"""


def parts(server, path, begin=lambda: None, **settings):
    split = dict(share=["tasks.review"], add=["variables.stock"])
    given = job(path, **{**split, **settings})
    return together(
        *(
            lambda i=i: run_in_store(given, i, "redis://store", "january", 7, [begin])
            for i in range(2)
        )
    )


def test_two_parts_run_a_model(server, tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(MODEL)
    begun = []
    found = parts(server, path, lambda: begun.append(1))
    assert begun == [1]
    assert [end.index for _, end in found] == [0, 1]
    assert [end.result.ended_at for _, end in found] == [100, 100]
    assert not server.values


def test_a_model_that_fails_in_one_part_ends_both(server, tmp_path):
    path = tmp_path / "shop.yaml"
    bad = "1 / (t < 40)"
    path.write_text(MODEL.replace("found['number']", bad))
    found = parts(server, path)
    assert all(isinstance(each, SplitFailed) for each in found), found
    assert "failed at 4" in str(found[0]) and "failed at 4" in str(found[1])
    assert not server.values


def test_an_error_of_a_server_of_the_model_is_not_one_of_the_store(
    server, tmp_path, caplog
):
    path = tmp_path / "shop.py"
    path.write_text(
        """
import redis

from desflow import LowLevelModel


def shop(env, sampler):
    def ask():
        yield env.timeout(12)
        raise redis.ConnectionError("no route to features:6379")

    return [env.process(ask())]


model = LowLevelModel(shop, "Shop")
"""
    )
    found = parts(server, partial(load_context, tmp_path, "shop.py"), share=[], add=[])
    assert all(isinstance(each, SplitFailed) for each in found), found
    for each in found:
        # The parts are threads here, and either can be the first to fail
        assert re.search("run [12] of 2 failed at 12 s", str(each)), each
        assert "ConnectionError: no route to features:6379" in str(each)
    assert "Traceback" in caplog.text


def test_an_error_while_the_sinks_are_prepared_ends_both(server, tmp_path):
    def broken():
        raise OSError("no such table")

    found = parts(server, tmp_path / "shop.yaml", broken)
    assert "run 1 of 2 failed: OSError: no such table" in str(found[0])
    assert "run 1 of 2 failed: OSError: no such table" in str(found[1])


def test_a_store_that_does_not_answer(server, tmp_path):
    server.away = True
    found = parts(server, tmp_path / "shop.yaml")
    assert all(isinstance(each, StoreError) for each in found)
    assert "the store does not answer: no route to the store" in str(found[0])


@pytest.mark.parametrize(
    "url",
    [
        "http://store",
        "redis://user:secret@store:port",
        "redis://user:secret@localhost:9/0?nonsense=1",
        "redis://user:secret@localhost:9/0?retry=1",
        f"redis://user:secret@{'a' * 64}.example:9",
    ],
)
def test_an_address_that_is_none_does_not_show_its_password(url):
    with pytest.raises(StoreError, match="not the address of a Redis") as caught:
        run_in_store(job(), 0, url, "january", 7, [])
    assert "secret" not in str(caught.value)
    assert caught.value.__suppress_context__


def test_a_part_that_fails_at_once_is_not_waited_for(server):
    """The first part sees all others, fails and leaves before the second one has looked
    at the store again."""
    first, second = link(server, 0), link(server, 1)
    read, gone = second._read, threading.Event()

    def read_later(wait=True):
        if not gone.is_set():
            assert gone.wait(10)
            return []  # so it looks at the keys again before it reads
        return read(wait=wait)

    second._read = read_later

    def fail():
        first.join(7)
        first.fail(Failure("run 1 of 2 failed at 0 s"))
        first.leave()
        gone.set()

    _, found = together(fail, lambda: second.join(7))
    assert isinstance(found, JobStopped), found
    assert "run 1 of 2 failed at 0 s" in str(found)


def test_a_part_gives_back_its_own_key_only(server):
    first, _ = joined(server)
    server.values[first._keys[0]] = b"another start"
    first.leave()
    assert server.values[first._keys[0]] == b"another start"
