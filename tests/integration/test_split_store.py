"""The parts of a split job swap their changes through a real Redis server."""

import json
import os
import signal
import subprocess
import sys
import time
import uuid

import pytest
import redis

pytestmark = [pytest.mark.integration, pytest.mark.services]

MODEL = """
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 5
  logical_start_time: "2026-01-01T00:00:00+00:00"
run:
  until: 400
  split:
    runs: 3
    window: 20
    share: [tasks.review]
    add: [variables.stock]
variables: {stock: 1000}
arrivals:
  reviews: {dist: exponential, rate: 0.5, spawn: review}
  orders: {dist: exponential, rate: 1, spawn: order}
tasks:
  review:
    payload:
      customer: {gen: integer, bounds: [1, 9]}
      number: {gen: sequence}
  order:
    vars: {found: {gen: lookup, task: review, latest_by: customer}}
    payload:
      number: {gen: expr, expr: "found['number']"}
      stock: {gen: param, path: Shop.variables.stock}
    on:
      - path: Shop.variables.stock
        value: {gen: expr, expr: "registry['Shop.variables.stock'] - 1"}
egress:
  - {type: Jsonl, config: {default_path: "${OUT}/records.jsonl"}}
"""


# The processes of the test that runs, which the fixture ends when the test fails
_STARTED: list = []


@pytest.fixture
def job(redis_container, tmp_path):
    """A name for a job that no other test has; its keys are deleted at the end."""
    (tmp_path / "shop.yaml").write_text(MODEL)
    name = f"test-{uuid.uuid4().hex[:8]}"
    yield name
    for each in _STARTED:
        if each.poll() is None:
            each.kill()
        each.communicate()
    _STARTED.clear()
    client = redis.Redis.from_url(redis_container)
    for key in client.scan_iter(f"desflow:split:{name}:*"):
        client.delete(key)
    client.close()


def begin(folder, url, out, *args):
    started = subprocess.Popen(
        [sys.executable, "-c", "from desflow.cli import app; app()", "run", "shop.yaml"]
        + list(args),
        cwd=folder,
        env={**os.environ, "OUT": out, "DESFLOW_SPLIT_STORE": url},
        stderr=subprocess.PIPE,
        text=True,
    )
    _STARTED.append(started)
    return started


def part(folder, url, job, number, *args, out="parts"):
    return begin(folder, url, out, "--part", str(number), "--job", job, *args)


def records(folder):
    return sorted(
        line
        for path in folder.glob("*.jsonl")
        for line in path.read_text().splitlines()
    )


def test_the_records_are_those_of_a_job_on_one_computer(redis_container, job, tmp_path):
    one = begin(tmp_path, redis_container, "pipes")
    _, log = one.communicate(timeout=60)
    assert one.returncode == 0, log
    parts = [part(tmp_path, redis_container, job, i) for i in (3, 1, 2)]
    for each in parts:
        _, log = each.communicate(timeout=60)
        assert each.returncode == 0, log
        assert "password" not in log
    found = records(tmp_path / "parts")
    assert found == records(tmp_path / "pipes")
    assert len(found) > 500
    client = redis.Redis.from_url(redis_container)
    keys = list(client.scan_iter(f"desflow:split:{job}:*"))
    # The key of each part is gone, and the stream goes away by itself
    assert len(keys) == 1 and 0 < client.ttl(keys[0]) <= 60
    client.close()


def test_a_part_that_is_killed_ends_the_others_and_the_job_can_start_again(
    redis_container, job, tmp_path
):
    long = ["--until", "1e9"]
    parts = [part(tmp_path, redis_container, job, i, *long, out="a") for i in (1, 2, 3)]
    until = time.monotonic() + 60
    while len(records(tmp_path / "a")) < 1000:
        assert time.monotonic() < until and all(p.poll() is None for p in parts)
        time.sleep(0.1)
    parts[1].send_signal(signal.SIGTERM if sys.platform == "win32" else signal.SIGKILL)
    parts[1].communicate(timeout=30)
    # At once, while the store still holds the key of the part that was killed
    for each in (parts[0], parts[2]):
        _, log = each.communicate(timeout=60)
        assert each.returncode == 1
        assert "Error: run 2 of 3 ended without a word" in log
    again = [part(tmp_path, redis_container, job, i, out="b") for i in (1, 2, 3)]
    for each in again:
        _, log = each.communicate(timeout=90)
        assert each.returncode == 0, log
    assert json.loads(records(tmp_path / "b")[0])["sim_ts"] < 400


@pytest.mark.skipif(sys.platform == "win32", reason="cannot send Ctrl+C to one process")
def test_a_part_that_is_stopped_ends_the_others(redis_container, job, tmp_path):
    parts = [
        part(tmp_path, redis_container, job, i, "--until", "1e9") for i in (1, 2, 3)
    ]
    until = time.monotonic() + 60
    while len(records(tmp_path / "parts")) < 1000:
        assert time.monotonic() < until and all(p.poll() is None for p in parts)
        time.sleep(0.1)
    parts[0].send_signal(signal.SIGINT)
    logs = [each.communicate(timeout=60)[1] for each in parts]
    assert [each.returncode for each in parts] == [0, 1, 1]
    assert "Simulation stopped by user." in logs[0]
    assert "Error: run 1 of 3 was stopped from outside. This run was stopped" in logs[1]
