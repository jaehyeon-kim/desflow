"""The parts of the server that need no server: the storage folder, the locks, and what
the child and the server share."""

import math
import subprocess
import sys

import pytest

from desflow.server.child.protocol import (
    History,
    StopClock,
    close_limit,
    decode,
    encode,
)
from desflow.server.config import read_settings
from desflow.server.live import KEPT_RECORDS, LiveRun
from desflow.server.locks import take_lock
from desflow.server.storage import Storage, digests, version_of


@pytest.fixture
def storage(tmp_path):
    return Storage(read_settings({"DESFLOW_WORK_DIR": str(tmp_path)}))


def test_a_folder_is_listed_without_the_files_no_version_holds(storage):
    for path in ("main.py", "data/a.csv", ".git/x", "__pycache__/main.pyc", "a.pyc"):
        storage.write(f"sims/shop/{path}", path.encode())
    assert set(storage.list("sims/shop")) == {"main.py", "data/a.csv"}
    content = storage.read_folder("sims/shop")
    assert content == {"main.py": b"main.py", "data/a.csv": b"data/a.csv"}
    assert storage.read("sims/shop/none") is None
    assert storage.list("sims/none") == {} and storage.size("sims/none") == 0
    storage.delete_folder("sims/shop")
    storage.delete_folder("sims/shop")
    assert storage.list("sims") == {}


def test_a_version_depends_on_the_paths_and_the_content():
    files = digests({"a": b"1", "b": b"2"})
    assert version_of(files) == version_of(dict(reversed(files.items())))
    assert len(version_of(files)) == 16
    others = [{"a": b"2", "b": b"1"}, {"a": b"1"}, {"a": b"1", "c": b"2"}]
    versions = {version_of(digests(other)) for other in others}
    assert len(versions | {version_of(files)}) == 4


def test_a_local_copy_is_made_once_and_only_from_the_recorded_files(storage, tmp_path):
    storage.write("versions/shop/v1/main.py", b"x = 1")
    files = digests({"main.py": b"x = 1"})
    to = tmp_path / "copy" / "v1"
    storage.fill_cache("shop", "v1", files, to)
    assert (to / "main.py").read_bytes() == b"x = 1"
    storage.write("versions/shop/v1/main.py", b"x = 2")
    storage.fill_cache("shop", "v1", files, to)
    assert (to / "main.py").read_bytes() == b"x = 1"
    with pytest.raises(OSError, match="no longer holds version v1"):
        storage.fill_cache("shop", "v1", files, tmp_path / "copy" / "other")
    assert [path.name for path in (tmp_path / "copy").iterdir()] == ["v1"]


def test_a_lock_is_free_again_once_its_process_has_ended(tmp_path):
    path = tmp_path / "x.lock"
    code = (
        "import sys, pathlib; from desflow.server.locks import take_lock; "
        "held = take_lock(pathlib.Path(sys.argv[1])); "
        "print(held is not None, flush=True); sys.stdin.read()"
    )
    words = [sys.executable, "-c", code, str(path)]
    pipe = subprocess.PIPE
    with subprocess.Popen(words, stdin=pipe, stdout=pipe, text=True) as other:
        assert other.stdout.readline().strip() == "True"
        assert take_lock(path) is None
        other.stdin.close()
        other.wait()
    held = take_lock(path)
    assert held is not None
    held.close()


def test_a_message_keeps_what_json_cannot_hold():
    values = {"cap": math.inf, "nan": math.nan, "text": "é", "list": (1, 2)}
    assert decode(encode(values)) == {
        "cap": None,
        "nan": None,
        "text": "é",
        "list": [1, 2],
    }


def test_a_value_json_has_no_form_for_is_sent_as_text():
    message = {"n": 2**70, "bad": "a\ud800", "list": [{"x": 2**64}], "ok": 5}
    assert decode(encode(message)) == {
        "n": str(2**70),
        "bad": "a\\ud800",
        "list": [{"x": str(2**64)}],
        "ok": 5,
    }


def test_a_message_that_cannot_be_sent_does_not_end_the_writer(capsys):
    from desflow.server.child.link import Link

    class Pipe:
        sent = []

        def send_bytes(self, data):
            self.sent += decode(data)

    class Odd:
        def __str__(self):
            raise RuntimeError("no text")

    link = Link(Pipe())
    link._post([{"type": "change", "x": Odd()}, {"type": "status"}])
    assert Pipe.sent == [{"type": "status"}]
    assert "Not sent to the server (change)" in capsys.readouterr().out


@pytest.mark.parametrize(
    "uri",
    [
        "s3://key:sec%2Fret@bucket/x",
        "s3://key:sec/ret@bucket/x",
        "s3://key:sec[ret@bucket/x",
        "s3://bucket/x?access_key=key&secret_key=sec",
    ],
)
def test_the_keys_in_a_storage_uri_are_not_shown(uri):
    settings = read_settings({"DESFLOW_STORAGE_URI": uri})
    assert "sec" not in repr(settings)
    text = settings.without_keys(f"{uri} is wrong: cannot parse '{uri}'")
    assert text == "s3://bucket/x is wrong: cannot parse 's3://bucket/x'"


def test_a_wrong_storage_option_is_a_value_error():
    from desflow.server.storage import _open

    env = {
        "DESFLOW_STORAGE_URI": "s3://bucket/x?nothing=1",
        "DESFLOW_STORAGE_ACCESS_KEY_ID": "k",
        "DESFLOW_STORAGE_SECRET_ACCESS_KEY": "s",
    }
    with pytest.raises(ValueError):
        _open(read_settings(env))
    env["DESFLOW_STORAGE_URI"] = "s3://bucket/x?allow_bucket_creation=true&region=a"
    assert _open(read_settings(env))[1] == "bucket/x"


def test_a_login_browsers_send_in_different_ways_is_refused():
    from desflow.server.errors import ConfigError

    for env in ({"DESFLOW_PASSWORD": "pässword"}, {"DESFLOW_USER": "a:b"}):
        with pytest.raises(ConfigError, match="ASCII"):
            read_settings(env)


def test_a_history_is_the_same_at_both_ends_of_the_pipe():
    child, server = History(10.0), History(10.0)
    for step in range(30_000):
        child.add("queue", step * 1.0, step)
        if step % 700 == 0:
            news = child.unsent()
            if news:
                server.merge(decode(encode({"type": "history", **news})))
    server.merge(decode(encode({"type": "history", **child.unsent()})))
    assert encode(server.document()) == encode(child.document())
    series = server.document()["series"]["queue"]
    points = [tuple(point) for point in series["points"]]
    assert len(points) <= 1000 and points[-1] == (29_999.0, 29_999)
    assert points == sorted(set(points))
    # The last reading of each interval, and no interval twice
    intervals = [int(at // series["interval"]) for at, _ in points]
    assert len(set(intervals)) == len(intervals)


def test_a_history_holds_a_limited_number_of_paths():
    history = History(10.0)
    for number in range(600):
        history.add(f"path{number}", 1.0, number)
    history.add("text", 1.0, "not a number")
    document = history.document()
    assert len(document["series"]) == 500 and document["omitted_paths"] == 100


def test_a_stopping_run_is_killed_only_when_nothing_moves():
    clock = StopClock(0.0)
    assert not clock.expired(1.0)
    assert clock.expired(3600.0)
    clock = StopClock(0.0)
    limit = close_limit(1, 30.0)
    assert limit == 120.0
    clock.closing(10, limit, 5.0)
    # Fewer batches start the limit again, and the same number does not
    clock.closing(9, limit, 100.0)
    clock.closing(9, limit, 200.0)
    assert not clock.expired(219.0)
    assert clock.expired(221.0)


def test_a_live_run_gives_the_newest_items_after_a_number():
    live = LiveRun()
    records = [
        {"stream_type": "telemetry", "path_id": "q", "value": n}
        for n in range(KEPT_RECORDS + 10)
    ]
    live.take({"type": "records", "records": records})
    live.add_status("running")
    assert live.telemetry == {"q": KEPT_RECORDS + 9}
    everything = live.since(0)
    assert len(everything) == KEPT_RECORDS
    assert everything[-1] == (
        KEPT_RECORDS + 11,
        "status",
        {"status": "running", "error": None},
    )
    assert live.since(live.last_number) == []
    assert [item[0] for item in live.since(live.last_number - 2)] == [
        live.last_number - 1,
        live.last_number,
    ]
    assert [item[1] for item in live.since(0, ["status"])] == ["status"]


def test_a_live_run_merges_the_changed_keys_of_a_mapping():
    live = LiveRun()
    live.take({"type": "status", "values": {"m": {"a": 1, "b": 2}, "n": 1}})
    first = live.values["m"]
    live.take({"type": "change", "change": {"path": "m", "key": "a", "new": 5}})
    assert live.values["m"] == {"a": 5, "b": 2} and first == {"a": 1, "b": 2}
    progress = {"type": "progress", "sim_ts": 1.0, "last_step_at": 0.0, "dropped": 0}
    progress |= {"events": 0, "telemetry": 0, "values": {"n": 2}}
    live.take({**progress, "entries": {"m": {"b": [], "c": [3]}}})
    assert live.values == {"m": {"a": 5, "c": 3}, "n": 2}
    # Infinity comes as null, which is not a removal
    live.take({**progress, "entries": {"m": {"a": [None]}}})
    assert live.values["m"] == {"a": None, "c": 3}
    removal = {"path": "m", "key": "a", "new": None, "removed": True}
    live.take({"type": "change", "change": removal})
    live.take(progress)  # as a worker of 1.6.0 wrote it
    assert live.values["m"] == {"c": 3}
