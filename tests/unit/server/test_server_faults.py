"""Faults of one model, one file or one service do not reach the rest of the server."""

import asyncio
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from desflow.server import child, domain, locks, views

NOW = datetime(2026, 3, 2, tzinfo=timezone.utc)

CONTROLLER = """
from desflow import SimulationContext

app = SimulationContext("Own", factor=1.0).add_variable("speed", 1)

@app.add_process
def change(context):
    number = 1
    while True:
        yield context.env.timeout(0.2)
        number += 1
        context.env.registry.update("Own.variables.speed", number, source="controller")
"""


def test_a_change_with_a_source_of_its_own_is_stored(api):
    api.upload("own", {"main.py": CONTROLLER.encode()})
    run_id = api.start("own")
    api.until(run_id, "running")
    changes = api.wait(
        lambda: api("GET", f"/runs/{run_id}/changes").json(),
        lambda found: len(found) > 1,
    )
    assert {(one["source"], one["actor"]) for one in changes} == {
        ("model", "controller")
    }


def test_a_whole_number_that_does_not_fit_is_refused():
    entry = {"path": "Shop.resources.a.max_cap", "type": "int", "nullable": False}
    entry["value"] = 1
    assert domain._converted(4.0, entry) == 4
    with pytest.raises(ValueError, match="64 bits"):
        domain._converted(1e30, entry)


@pytest.mark.asyncio
async def test_a_storage_that_does_not_answer_keeps_one_thread(monkeypatch):
    begun, go = [], threading.Event()

    def check():
        begun.append(1)
        go.wait(10)

    class Broken:
        def read(self):
            raise OSError("no database here")

    server = SimpleNamespace(
        storage=SimpleNamespace(check=check),
        storage_look=None,
        database=Broken(),
        clock=lambda: NOW,
        scheduler_pass_at=None,
        started_at=NOW,
    )
    monkeypatch.setattr(asyncio, "wait_for", _soon(asyncio.wait_for))
    found = [await views.get_health(server) for _ in range(5)]
    go.set()
    assert {one.storage for one in found} == {"error"}
    assert len(begun) == 1


def _soon(wait_for):
    return lambda awaited, _limit: wait_for(awaited, 0.05)


@pytest.mark.asyncio
async def test_the_watch_over_the_locks_goes_on_after_any_error(monkeypatch, caplog):
    monkeypatch.setattr(locks, "CHECK_EVERY", 0.01)
    watched = locks.DatabaseLocks.__new__(locks.DatabaseLocks)
    watched._connection = None
    tries = []

    async def take():
        tries.append(1)
        if len(tries) < 3:
            raise RuntimeError("password refused")
        return 7

    watched.take = take
    lost = []
    await asyncio.wait_for(watched.hold(lambda: lost.append(1)), 5)
    assert lost == [1] and len(tries) == 3
    assert "The locks cannot be taken again" in caplog.text


def test_an_inspection_is_ended_with_its_processes(monkeypatch):
    ended = []
    monkeypatch.setattr(child.sys, "platform", "linux")
    # Windows has neither of the two
    monkeypatch.setattr(child.signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(
        child.os, "killpg", lambda pid, sign: ended.append(pid), raising=False
    )
    process = SimpleNamespace(pid=12, kill=lambda: ended.append("process"))
    child.kill(process)
    assert ended == [12, "process"]
