"""`desflow profile`: its lines mean what they say, add up, and leave the sinks alone."""

import asyncio
import contextlib
import cProfile
import json
import os
import pickle
import queue
import signal
import subprocess
import sys
import time
from collections import deque
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import simpy
from typer.testing import CliRunner

from desflow import SimulationContext
from desflow.cli import app
from desflow.core import environment
from desflow.profile import groups
from desflow.connectors.egress import _worker
from desflow.connectors.egress.storage import JsonlStorageEgress
from desflow.profile.cases import (
    CaseFailed,
    Measured,
    Spans,
    Window,
    _check_written,
    _read,
    _Watch,
)
from desflow.profile.groups import Step
from desflow.profile.report import (
    RunProfile,
    _rounded,
    run_profile,
    split_profile,
    waits,
)
from desflow.profile.sinks import (
    ProcessTimes,
    SinkTimes,
    SinkWatch,
    _own_program,
    around,
)

YAML = """
simulation: {sim_id: Shop, factor: 0, random_seed: 3}
run:
  until: 4000
  before: [!python prepare.prepare]
  split: {runs: 2, window: 1000, add: [variables.stock]}
variables: {stock: 1000}
arrivals:
  orders: {dist: exponential, rate: 1, spawn: order}
tasks:
  order:
    payload: {number: {gen: sequence}}
    on:
      - path: Shop.variables.stock
        value: {gen: expr, expr: "registry['Shop.variables.stock'] - 1"}
egress:
  - {type: Jsonl, config: {default_path: out/records.jsonl}}
"""

PREPARE = """
from pathlib import Path


def prepare():
    Path("prepared").touch()
"""

BUILDER = """
from desflow import JsonlStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
app.add_variable("stock", 1000)
app.add_arrival("orders", "exponential", rate=1, spawn="order")
app.add_egress(JsonlStorageEgress("out/records.jsonl"))
app.split(runs=2, window=1000, add=["variables.stock"])


@app.task(name="order")
def order(task_id):
    registry = app.env.registry
    registry.change("Shop.variables.stock", registry.get("Shop.variables.stock").value - 1)
    return {"number": task_id}
"""

# The first run works half a second longer than the second in each of its four windows,
# and each run does the 0.4 seconds of `whole` for itself
LOW_LEVEL = """
import time

from desflow import JsonlStorageEgress, LowLevelModel, SimParameter, Split, part


def shop(env, sampler):
    index, runs = part()
    env.registry.register_sim_parameter(
        SimParameter(sim_id="Shop", variables={"stock": 1000})
    )
    env.setup_egress([JsonlStorageEgress("out/records.jsonl")])

    def orders():
        for number in range(index, 40, runs):
            yield env.timeout(100 * runs - 1 if number < runs else 100 * runs)
            env.registry.change(
                "Shop.variables.stock", env.registry.get("Shop.variables.stock").value - 1
            )
            env.publish_event(f"orders-{number}", {"number": number}, "order", number)

    def slow():
        while runs > 1 and index == 0:
            yield env.timeout(500)
            time.sleep(0.25)

    def whole():
        yield env.timeout(1)
        time.sleep(0.4)

    return [env.process(orders()), env.process(slow()), env.process(whole())]


model = LowLevelModel(
    shop, sim_id="Shop", split=Split(runs=2, window=1000, add=["variables.stock"])
)
"""


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """A folder with the model in its three forms, which are too short to measure."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("desflow.cli.profile._LEAST_WORK", 0.0)
    for name, text in {
        "shop.yaml": YAML,
        "prepare.py": PREPARE,
        "shop.py": BUILDER,
        "shop_low_level.py": LOW_LEVEL,
    }.items():
        Path(name).write_text(text, "utf-8")
    return tmp_path


def profile(*arguments, code=0):
    """What the command prints on stdout, or on stderr when it fails."""
    result = CliRunner().invoke(app, ["profile", *arguments])
    assert result.exit_code == code, result.output
    return result.stderr if code else result.stdout


class Count:
    """A sink that takes the records and keeps none."""

    async def run(self, egress_queue):
        while True:
            try:
                egress_queue.get_nowait()
            except queue.Empty:
                await asyncio.sleep(0.001)


# ------------------------------------------------- the command


@pytest.mark.parametrize("file", ["shop.yaml", "shop.py", "shop_low_level.py"])
def test_the_shares_of_one_run_add_up_and_nothing_is_written(folder, file):
    found = json.loads(profile(file, "--until", "4000", "--json"))
    assert found["sim_id"] == "Shop"
    assert found["sinks"] == "left out"
    assert sum(found["shares"].values()) == pytest.approx(1)
    assert found["shares"]["start"] > 0
    assert found["shares"]["event loop"] > 0
    assert found["shares"]["records"] > 0
    assert not (folder / "out").exists()
    assert not (folder / "prepared").exists()


@pytest.mark.parametrize("file", ["shop.yaml", "shop.py"])
def test_the_lines_of_a_split_add_up_and_nothing_is_written(folder, file):
    found = json.loads(profile(file, "--until", "4000", "--split", "2", "--json"))
    assert (found["runs"], found["window_seconds"]) == (2, 1000)
    assert sum(found["parts"].values()) == pytest.approx(found["seconds"])
    for part in ("perfect_share", "start", "exchange", "waiting"):
        assert found["parts"][part] > 0
    assert not (folder / "out").exists()
    assert not (folder / "prepared").exists()


def test_each_line_of_a_split_holds_the_time_it_names(folder):
    found = json.loads(
        profile("shop_low_level.py", "--until", "4000", "--split", "2", "--json")
    )
    parts = found["parts"]
    assert sum(parts.values()) == pytest.approx(found["seconds"])
    # As one run: `whole`. Each run of the split does it too, and the first one also has
    # some 7 sleeps of a quarter second, for which the second waits
    slow = 7 * 0.25 / 2
    assert parts["perfect_share"] == pytest.approx(0.2, abs=0.1)
    assert parts["not_divided"] == pytest.approx(0.2 + slow, abs=0.3)
    assert parts["waiting"] == pytest.approx(slow, abs=0.3)
    assert abs(parts["at_once"]) < 0.3
    assert parts["exchange"] < 0.3
    assert not (folder / "out").exists()


def _written(folder, name="out"):
    """The numbers of the orders in the files of a sink."""
    return [
        json.loads(line)["number"]
        for file in (folder / name).iterdir()
        for line in file.read_text("utf-8").splitlines()
    ]


@pytest.mark.parametrize("file", ["shop.yaml", "shop.py", "shop_low_level.py"])
def test_the_option_sinks_writes_each_record_once(folder, file):
    found = json.loads(profile(file, "--until", "4000", "--sinks", "--json"))
    assert found["sinks"] == "written"
    # The sink takes some 4 ms here. Windows counts processor time in steps of 16 ms
    assert found["shares"]["sink jsonl"] > 0 or sys.platform == "win32"
    assert sum(found["shares"].values()) == pytest.approx(1)
    # Only one of the three measured runs writes, also what it holds back for the sink
    written = _written(folder)
    assert len(written) == len(set(written)) == found["records"] > 0
    assert (folder / "prepared").exists() == (file == "shop.yaml")


def test_each_of_several_sinks_has_its_own_steps(folder):
    more = 'app.add_egress(JsonlStorageEgress("also/records.jsonl"))\n'
    Path("shop.py").write_text(
        BUILDER + SLOW + more + "app.add_egress(Slow())\n", "utf-8"
    )
    found = json.loads(profile("shop.py", "--until", "20000", "--sinks", "--json"))
    names = [sink["name"] for sink in found["sink_times"]]
    assert names == ["jsonl 1", "jsonl 2", "slow"]
    assert sorted(_written(folder)) == sorted(_written(folder, "also"))
    # Its own function takes most of its time, and is no step of another sink
    steps = found["steps"]
    assert steps["sink slow"][0]["name"] == "count_letters"
    assert steps["sink slow"][0]["does"] == "Counts the letters of a record"
    for name in names[:2]:
        assert "count_letters" not in [step["name"] for step in steps[f"sink {name}"]]
    assert found["shares"]["sink slow"] > found["shares"]["sink jsonl 1"]
    assert sum(found["shares"].values()) == pytest.approx(1)


SLOW = """
import asyncio
import queue

from desflow.connectors.egress.base import BaseEgress


def count_letters(record):
    \"\"\"Counts the letters of a record. It takes its time.\"\"\"
    return sum(len(str(record)) for _ in range(20))


class Slow(BaseEgress):
    async def run(self, egress_queue):
        while True:
            try:
                for record in egress_queue.get_nowait():
                    count_letters(record)
            except queue.Empty:
                await asyncio.sleep(0.001)
"""


def test_a_sink_that_loses_records_gives_no_table(folder):
    broken = SLOW.replace(
        "    count_letters(record)", "    raise ValueError('no paper')"
    )
    Path("shop.py").write_text(BUILDER + broken + "app.add_egress(Slow())\n", "utf-8")
    output = profile("shop.py", "--until", "4000", "--sinks", code=1)
    assert "Lost: " in output and "Slow" in output


def test_records_that_are_lost_are_named():
    _check_written({})
    with pytest.raises(CaseFailed, match="Lost: 1,124 of RedisEgress, some of X. The"):
        _check_written({"RedisEgress": 1124, "X": 0})


def test_a_split_shows_the_steps_of_its_first_run(folder):
    options = ("--until", "4000", "--split", "2")
    found = json.loads(profile("shop.yaml", *options, "--json"))
    assert found["store"] is False
    assert found["first_run"]["sim_id"] == "Shop, run 1 of 2,"
    assert sum(found["first_run"]["shares"].values()) == pytest.approx(1)
    assert found["first_run"]["shares"]["changes"] > 0
    assert not (folder / "out").exists()


def test_a_run_that_fails_gives_its_error(folder):
    failing = BUILDER.replace("return {", "raise RuntimeError('no paper'); return {")
    Path("shop.py").write_text(failing, "utf-8")
    assert "no paper" in profile("shop.py", "--until", "400", code=1)


def test_the_reason_of_a_failed_run_is_found_when_another_left_nothing(tmp_path):
    (tmp_path / "1.pickle").write_bytes(pickle.dumps(CaseFailed("no paper")))
    with pytest.raises(CaseFailed, match="no paper"):
        _read(tmp_path, 2)
    (tmp_path / "1.pickle").write_bytes(pickle.dumps(Spans()))
    assert _read(tmp_path, 2) is None


def test_a_sink_that_stops_writing_gets_no_more(monkeypatch, tmp_path):
    monkeypatch.setattr("desflow.profile.sinks._STALL", 0.05)
    run = SimpleNamespace(
        batches=environment.Batches(1),
        failed=False,
        sink=SimpleNamespace(provider=None),
        writes=lambda: False,
    )
    watch, held = SinkWatch(str(tmp_path)), deque([["a"], ["b"], ["c"]])
    for _ in range(2):  # the second time it is not asked again
        asyncio.run(watch._write(run, held, 3))
        assert list(held) == [["b"], ["c"]]
        assert run.batches.qsize() == 1


def test_a_run_whose_measurement_is_stopped_closes_its_sinks():
    class Stopped:
        sinks: list = []

        def on(self):
            return contextlib.nullcontext()

        def set_up(self, env):
            pass

        def measure_each(self, together):
            raise KeyboardInterrupt

    class Noted(Count):
        ended = False

        async def run(self, egress_queue):
            try:
                await super().run(egress_queue)
            finally:
                Noted.ended = True

    context = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
    context.add_arrival("orders", "exponential", rate=1, spawn="order")
    context.add_egress(Noted())
    context.task(name="order")(lambda task_id: {"number": task_id})
    with pytest.raises(KeyboardInterrupt):
        with _Watch(sinks=True, each=Stopped()).on():
            context.start(100)
            context.finish()
    assert Noted.ended


@pytest.mark.parametrize(
    "change, arguments, message",
    [
        ({}, ["--window", "10"], "--window can only be used with --split"),
        (
            {"  split: {runs: 2, window: 1000, add: [variables.stock]}\n": ""},
            ["--split", "2"],
            "window",
        ),
        (
            {"add: [variables.stock]": "add: []"},
            ["--split", "2"],
            "variables.stock",
        ),
        ({"factor: 0": "factor: 1"}, ["--split", "2"], "factor"),
        (
            {"  until: 4000\n": "", "  split": "  drain: false\n  split"},
            [],
            "the run needs an end: give --until",
        ),
        (
            # The second part has no end
            {
                "  until: 4000\n": "  segments: [{until: 1000}, {}]\n",
                "  split: {runs: 2, window: 1000, add: [variables.stock]}\n": "",
            },
            [],
            "the run needs an end: give --until",
        ),
        (
            {
                "{dist: exponential, rate: 1, spawn": "{stream: {}, spawn",
                "factor: 0": "factor: 1",
                "  split: {runs: 2, window: 1000, add: [variables.stock]}\n": "",
                "arrivals:": "ingress:\n  - {type: Kafka, arrival: orders, config: {topic: t, bootstrap_servers: b}}"
                "\narrivals:",
            },
            [],
            "arrival 'orders' starts an entity for a message from another program",
        ),
    ],
)
def test_a_model_that_cannot_be_profiled_is_refused(folder, change, arguments, message):
    text = YAML
    for old, new in change.items():
        assert old in text
        text = text.replace(old, new)
    Path("shop.yaml").write_text(text, "utf-8")
    result = CliRunner().invoke(app, ["profile", "shop.yaml", *arguments])
    assert result.exit_code in (1, 2)
    assert "Measuring" not in result.stderr
    assert message in result.stderr


def test_a_run_too_short_to_measure_is_refused(folder, monkeypatch):
    monkeypatch.setattr("desflow.cli.profile._LEAST_WORK", 60.0)
    message = profile("shop.yaml", "--split", "2", code=1)
    assert (
        "too short to measure. It needs 120.0 s or more for a split into 2" in message
    )


def test_a_model_that_follows_the_clock_runs_at_full_speed(folder):
    paced = YAML.replace("factor: 0", "factor: 1")
    Path("shop.yaml").write_text(paced, "utf-8")
    result = CliRunner().invoke(app, ["profile", "shop.yaml", "--json"])
    assert result.exit_code == 0, result.output
    assert "The model follows the clock" in result.stderr
    # The 4000 seconds of the model would take 4000 seconds
    assert json.loads(result.stdout)["seconds"] < 60


@pytest.mark.skipif(sys.platform == "win32", reason="sends the Ctrl+C of a terminal")
def test_ctrl_c_ends_the_command_with_one_line(folder):
    command = "from desflow.cli import app; app()"
    process = subprocess.Popen(
        [sys.executable, "-c", command, "profile", "shop.yaml", "--until", "1000 days"],
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    assert process.stderr is not None
    try:
        # The measured process starts now. A Ctrl+C in its imports must print no error
        assert process.stderr.readline().startswith("Measuring 1 of 2")
        os.killpg(process.pid, signal.SIGINT)
        _, rest = process.communicate(timeout=60)
    except BaseException:
        os.killpg(process.pid, signal.SIGKILL)
        raise
    assert process.returncode == 1
    assert rest == "Stopped, so there is nothing to show.\n"


# ------------------------------------------------- the sums


def spans(ready, done, *windows):
    return Spans(ready, done, [Window(*each) for each in windows], sinks=1)


def test_the_waits_of_a_split():
    """The second run is ready a second later, is the last at the first end of a window,
    and the first at the second."""
    runs = [
        spans(1, 21, (5, 5.5, 8, 9), (15, 15.5, 16, 17)),
        spans(2, 18, (6, 7.5, 8, 9), (12, 12.5, 16, 17)),
    ]
    # The first waits 2 s at the first end, and one of these is the late start of the
    # second, which waits 3 s at the second end and 3 s for the end of the first
    assert waits(runs) == [1, 6]


def test_the_table_of_a_split():
    split = Measured(
        23,
        [
            spans(1, 21, (5, 5.5, 8, 9), (15, 15.5, 16, 17)),
            spans(2, 18, (6, 7.5, 8, 9), (12, 12.5, 16, 17)),
        ],
    )
    one = Measured(20, [spans(2, 18)])
    alone = [Measured(9, [spans(1, 8, (3, 3, 3, 3.5))]) for _ in range(2)]
    found = split_profile("Shop", 3600, one, alone, split)
    assert found.perfect == 8
    assert found.not_divided == 6.5 - 8
    # 20 less 4 and 2 seconds at the ends of the windows, and 16 less 3 and 5
    assert found.at_once == (14 + 8) / 2 - 6.5
    # What the ends of the windows took less the waits there: 6 - 2 and 8 - 3
    assert found.exchange == 4.5
    assert found.waiting == 3.5
    # From the start to the moment that both are ready, and after the last end
    assert found.start == 2 + 2
    text = found.text()
    assert "20.0 s as one run and 23.0 s as 2 runs with a window of 1 hour" in text
    assert "   8.0 s  a perfect half of the work" in text
    assert "-  1.5 s  a run of the split alone needs less than that" in text
    assert "=  23.0 s" in text or "= 23.0 s  the split" in text
    assert json.loads(found.json())["parts"]["waiting"] == 3.5


def test_a_run_that_leaves_early_waits_for_the_end_of_the_others():
    runs = [spans(0, 4, (4, 4, 4, 4)), spans(0, 9, (4, 4, 4, 4), (8, 8, 8, 8))]
    assert waits(runs) == [5, 0]


def test_memory_that_is_freed_between_windows_is_work():
    run = spans(0, 10, (4, 4, 7, 8, 2))
    assert run.work == 10 - 4 + 2


@pytest.mark.parametrize(
    "values, total", [([1.04, 1.04, 1.04], 3.12), ([2.26, -0.13, 0.36], 2.49)]
)
def test_rounded_lines_add_up_to_the_rounded_total(values, total):
    shown = _rounded(values, total, 1)
    assert sum(shown) == pytest.approx(round(total, 1))
    assert all(abs(a - b) <= 0.1 for a, b in zip(shown, values))


def _measured(**changes):
    """A run of 2 s: what it drops, its profile, and what it does with two sinks."""
    steps = [
        Step("values", "draw", "Draws a number", 0.75),
        Step("records", "make", "Makes a record", 0.25),
    ]
    sinks = [
        SinkTimes("kafka", 1000, 100, 0, 0.0, 0.0002, [Step("rest", "give", "", 1.0)]),
        SinkTimes("redis", 1000, 100, 0, 0.0, 0.0004, [Step("rest", "send", "", 1.0)]),
    ]
    for name, value in changes.items():
        setattr(sinks[0], name, value)
    return (
        Measured(3, [Spans(1, 3, sinks=2, records=1000)]),
        Measured(9, [Spans(1, 8, steps=steps)]),
        Measured(5, [Spans(1, 4.44, sinks=2, model=2.4, each=sinks)]),
    )


def test_the_parts_of_a_run_with_sinks_add_up_to_it():
    found = run_profile("Shop", *_measured())
    # 1 s of start, 3.44 s of the run, and 100 records of each sink after it
    assert found.seconds == pytest.approx(1 + 3.44 + 0.06)
    seconds = {part: share * found.seconds for part, share in found.shares.items()}
    assert seconds == pytest.approx(
        {
            "start": 1,
            "values": 1.8,
            "records": 0.6,
            "sink kafka": 0.2,
            "sink redis": 0.4,
            "waiting": 0.5,
        }
    )
    text = found.text()
    assert "Shop makes 1,000 records in 4.50 s, 222 a second." in text
    assert " 40.0%     1800.000  values" in text
    assert " 40.0%     1800.000    draw" in text
    assert "Slowest: values, 40% of the run. Fewer generated fields" in text


def test_a_sink_that_lets_the_model_wait_is_the_slowest():
    text = run_profile("Shop", *_measured(blocked=1.5)).text()
    assert "Slowest: the sink kafka. The model waited 1.50 s" in text


def test_the_own_process_of_a_sink_has_a_table_of_its_own():
    apart = ProcessTimes(0.001, [Step("rest", "encode", "Encodes a record", 0.6)])
    text = run_profile("Shop", *_measured(apart=apart)).text()
    assert "The sink kafka also works in a process of its own" in text
    assert "1000.000 µs a record." in text
    assert " 60.0%      600.000    encode" in text
    # 1 s in it, against 3 s of the model and the sinks in the run
    assert "Slowest: values" in text
    apart = ProcessTimes(0.004, [])
    text = run_profile("Shop", *_measured(apart=apart)).text()
    assert "Slowest: the sink kafka, in its own process." in text


def test_the_text_leaves_out_a_part_that_takes_no_time():
    text = RunProfile("Shop", 2.0, {"values": 0.9999, "rest": 0.0001}, "none").text()
    assert "Shop takes 2.00 s as one run." in text
    assert "100.0%  values" in text
    assert "rest" not in text
    assert "The model has no sink" in text


@pytest.mark.skipif(sys.platform == "win32", reason="a sink has no process there")
def test_a_sink_in_a_process_of_its_own_measures_itself(tmp_path):
    def heard(until):
        ends = time.monotonic() + 30
        while not until() and time.monotonic() < ends:
            worker.hear()
            time.sleep(0.01)
        assert until()

    with _own_program(str(tmp_path)):
        path = str(tmp_path / "records.jsonl")
        worker = _worker.Worker(JsonlStorageEgress, {"default_path": path}, {})
    assert _worker.PROGRAM == _worker.__name__
    try:
        heard(lambda: worker.ready)
        batch = [{"stream_type": "event", "value": {"number": 1}} for _ in range(500)]
        for signals in (["SIGUSR1"], ["SIGUSR1", "SIGUSR2"], ["SIGUSR2"]):
            for name in signals:
                SinkWatch._tell(worker, name)
                time.sleep(0.1)
            worker.give([batch] * 4)
            heard(lambda: not worker.waiting)
        file = tmp_path / f"sink-{worker._process.pid}.pickle"
        heard(file.exists)
        seconds, steps = pickle.loads(file.read_bytes())
        assert seconds > 0
        assert sum(step.share for step in steps) == pytest.approx(1)
        assert not [step for step in steps if step.name == "switch"]
    finally:
        worker.end()


# ------------------------------------------------- the groups


def _numbers():
    """A function of a model that lets NumPy work."""
    return np.sort(np.random.default_rng(1).random(200_000))


def test_the_time_of_a_library_goes_to_what_calls_it():
    measured = cProfile.Profile()
    measured.runcall(lambda: [_numbers() for _ in range(5)])
    assert groups.shares_of(measured)[groups.MODEL] > 0.99


def test_the_time_of_a_wait_is_left_out_when_asked(tmp_path):
    """In a process of its own: from Python 3.12 on, a profile also has the calls of the
    other threads, such as the one that watches the memory of the tests."""
    file = tmp_path / "shop.py"
    file.write_text(
        """
import cProfile, time
from desflow.profile import groups

def numbers():
    return sorted(range(200_000), key=lambda n: -n)

def waits():
    time.sleep(1)
    numbers()

measured = cProfile.Profile()
measured.runcall(waits)
print(groups.steps_of(measured, waits=False)[0].name)
print(groups.steps_of(measured)[0].name)
""",
        "utf-8",
    )
    done = subprocess.run([sys.executable, file], capture_output=True, text=True)
    assert done.stdout.split() == ["numbers", "waits"], done.stderr


@pytest.mark.parametrize("name", ["<dictcomp>", "<setcomp>", "<listcomp>", "<lambda>"])
def test_a_function_without_a_name_belongs_to_the_one_around_it(tmp_path, name):
    file = tmp_path / "shop.py"
    file.write_text('def prices():\n    """The prices."""\n    return {}\n', "utf-8")
    assert groups._Texts().of((str(file), 3, name)) == ("prices", "The prices")


def test_a_class_stands_for_its_init():
    measured = cProfile.Profile()
    measured.runcall(lambda: [_Heavy() for _ in range(3)])
    step = groups.steps_of(measured)[0]
    assert (step.name, step.does) == ("_Heavy", "Is slow to make")


class _Heavy:
    """Is slow to make. It sorts."""

    def __init__(self):
        np.sort(np.random.default_rng(1).random(400_000))


def test_every_part_of_a_run_is_found():
    context = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    context.add_resource("packers", current_cap=1, max_cap=1)
    context.add_service("packing", dist="exponential", rate=2)
    context.add_arrival("orders", dist="exponential", rate=1, spawn="pack")
    context.add_egress(_Nothing())

    @context.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"number": task_id}

    context.start(until=2000)
    measured = cProfile.Profile()
    measured.runcall(context.advance, 2000)
    context.close()
    shares = groups.shares_of(measured)
    assert sum(shares.values()) == pytest.approx(1)
    for part in (groups.LOOP, groups.RESOURCES, groups.TASKS, groups.VALUES):
        assert shares[part] > 0.01, shares
    assert shares[groups.RECORDS] > 0.01, shares
    # A new package of the engine without a part of its own would show up here
    assert shares.get(groups.REST, 0) < 0.05, shares


class _Nothing:
    """A sink that takes nothing, because the run is short."""

    envelope = True

    def _load_libraries(self):
        pass

    async def run(self, egress_queue):
        while egress_queue.qsize():
            egress_queue.get_nowait()


def test_the_classes_of_the_environment_have_their_parts():
    names = {name for name in groups._CLASSES if hasattr(environment, name)}
    assert names == set(groups._CLASSES)
    assert issubclass(environment.DynamicRealtimeEnvironment, simpy.Environment)
    parts = set(groups._environment_functions().values())
    assert parts == {groups.LOOP, *groups._CLASSES.values()}


def test_a_method_is_itself_again_after_the_measurement():
    before = SimulationContext.start
    with around(SimulationContext, "start", lambda start: lambda *_: None):
        assert SimulationContext.start is not before
    assert SimulationContext.start is before
