"""A split model runs in several processes, which end together whatever happens to one."""

import json
import logging
import os
import re
import signal
import subprocess
import sys
import threading
import time

import pytest

from desflow.cli.run import _run_options, _RunOptions
from desflow.loading import load_context
from desflow.split import job as job_module

YAML = """
simulation: {sim_id: Shop, factor: 0}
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
  - {type: Jsonl, config: {default_path: out/records.jsonl}}
"""

BUILDER = """
import os
import signal
import sys
import time

from desflow import JsonlStorageEgress, SimulationContext, part

FAULT = os.environ.get("FAULT")
index, runs = part()
if FAULT == "import" and index == 1:
    raise ValueError("a mistake at the top of the file")

app = SimulationContext(sim_id="Shop", factor=0)
app.add_variable("status", {"c-0": "new"})
app.add_variable("other", 0)
app.add_arrival("orders", "exponential", rate=1, spawn="order")
app.add_egress(JsonlStorageEgress("out/records.jsonl"))
app.split(runs=3, window=20, share=["variables.status"])


@app.task(name="order")
def order(task_id):
    registry = app.env.registry
    if FAULT and index == 1 and app.env.now > 100:
        if FAULT == "raise":
            raise ValueError("a mistake in the model")
        if FAULT == "kill":
            os.kill(os.getpid(), signal.SIGKILL)
        if FAULT == "exit":
            sys.exit(3)
        if FAULT == "rule":
            registry.change("Shop.variables.other", 1)
        if FAULT == "value":
            registry.change("Shop.variables.status", {"c-0": print})
    key = f"c-{app.sampler.rng.integers(5)}"
    known = registry.get("Shop.variables.status").value.get(key)
    registry.change("Shop.variables.status", f"{task_id}", key=key)
    return {"customer": key, "known": str(known)}
"""

LOW_LEVEL = """
from desflow import JsonlStorageEgress, LowLevelModel, SimParameter, Split, part


def shop(env, sampler):
    env.registry.register_sim_parameter(
        SimParameter(sim_id="Shop", variables={"status": {"c-0": "new"}})
    )
    env.setup_egress([JsonlStorageEgress("out/records.jsonl")])

    def customer(number):
        while True:
            yield env.timeout(float(sampler.rng.exponential(20)))
            known = env.registry.get("Shop.variables.status").value.get("c-0")
            env.registry.change("Shop.variables.status", number, key="c-0")
            env.publish_event(f"c-{number}", {"known": known}, "order", number)

    index, runs = part()
    for number in range(index, 20, runs):
        env.process(customer(number))


model = LowLevelModel(
    shop, "Shop", split=Split(runs=3, window=20, share=["variables.status"])
)
"""

FORMS = {"shop.yaml": YAML, "builder.py": BUILDER, "low_level.py": LOW_LEVEL}


def command(*args):
    return [sys.executable, "-c", "from desflow.cli import app; app()", *args]


def run(folder, file, *args, **env):
    """`desflow run` of one of the models, in a folder."""
    if file in FORMS:
        (folder / file).write_text(FORMS[file])
    return subprocess.run(
        command("run", file, *args),
        cwd=folder,
        env={**os.environ, "PYTHONIOENCODING": "utf-8", **env},
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=90,
    )


def records(folder):
    """Each record that the runs wrote, in one order."""
    lines = [
        line
        for path in (folder / "out").glob("*.jsonl")
        for line in path.read_text().splitlines()
    ]
    return sorted(lines)


def numbers_of(lines):
    """The numbers of the entities, from keys such as `orders-7`."""
    return sorted({int(json.loads(line)["key"].split("-")[-1]) for line in lines})


@pytest.mark.parametrize("file", FORMS)
def test_a_split_job_repeats(tmp_path, file):
    found = []
    for name in ("first", "second"):
        folder = tmp_path / name
        folder.mkdir()
        done = run(folder, file, "--seed", "5", "--until", "400")
        assert done.returncode == 0, done.stderr
        found.append(records(folder))
    first, second = (
        [
            {k: v for k, v in json.loads(line).items() if k != "timestamp"}
            for line in job
        ]
        for job in found
    )
    key = json.dumps
    assert sorted(first, key=key) == sorted(second, key=key)
    assert len(first) > 100


def test_all_runs_start_at_the_same_moment(tmp_path):
    assert run(tmp_path, "shop.yaml", "--seed", "5").returncode == 0
    from datetime import datetime

    starts = []
    for line in records(tmp_path):
        row = json.loads(line)
        at = datetime.fromisoformat(row["timestamp"]).timestamp() - row["sim_ts"]
        starts.append(at)
    assert max(starts) - min(starts) < 0.01  # timestamps hold milliseconds


def test_a_split_job_has_the_arrivals_of_one_run(tmp_path):
    counts = {}
    for runs in ("1", "3"):
        folder = tmp_path / runs
        folder.mkdir()
        done = run(
            folder, "builder.py", "--seed", "5", "--until", "400", "--split", runs
        )
        assert done.returncode == 0, done.stderr
        counts[runs] = numbers_of(records(folder))
    assert counts["1"] == counts["3"]
    assert len(counts["1"]) > 300


def test_a_run_without_a_seed_logs_the_command_that_repeats_it(tmp_path):
    done = run(tmp_path, "shop.yaml", "--split", "2", "--window", "1 minute")
    assert done.returncode == 0, done.stderr
    hint = re.search(r"Repeat it with: desflow run shop.yaml (.*)", done.stderr)
    assert re.fullmatch(r"--seed \d+ --split 2 --window '1 minute'", hint[1])
    assert done.stderr.count("No random_seed was given") == 1


def test_the_command_that_repeats_a_part_names_the_store_without_its_address():
    options = _RunOptions(split=2, part=1, job="january", store="redis://:secret@x")
    assert _run_options(options) == (
        ' --split 2 --part 1 --job january --store "$DESFLOW_SPLIT_STORE"'
    )


def test_the_summary_holds_each_run_and_the_sums_of_the_counts(tmp_path):
    done = run(tmp_path, "shop.yaml", "--seed", "5", "--summary", "sum.json")
    assert done.returncode == 0, done.stderr
    document = json.loads((tmp_path / "sum.json").read_text())
    assert document["settings"]["seed"] == 5
    assert document["settings"]["split"]["runs"] == 3
    assert document["end_time"] == 400
    assert [each["run"] for each in document["runs"]] == [1, 2, 3]
    values = [
        {row["statistic"]: row["value"] for row in each["statistics"]}
        for each in document["runs"]
    ]
    total = {row["statistic"]: row["value"] for row in document["statistics"]}
    name = "tasks.review.finished"
    assert total[name] == sum(each[name] for each in values) > 100
    assert all(row["unit"] == "count" for row in document["statistics"])


# --------------------------------------------------- a run that fails


@pytest.mark.parametrize(
    "fault, message",
    [
        ("import", "failed while it started: ValueError: a mistake at the top"),
        (
            "raise",
            r"failed at 1\d\d.* s of simulated time: task 'order' failed: Val",
        ),
        ("exit", r"failed at 1\d\d.* s of simulated time: SystemExit: 3"),
        ("rule", r"variables.other was changed at 1\d\d.* is in none of share, add"),
        ("value", "a value of Shop.variables.status cannot go to the other runs"),
        pytest.param(
            "kill",
            "ended without a word, with exit code -9",
            marks=pytest.mark.skipif(sys.platform == "win32", reason="has no SIGKILL"),
        ),
    ],
)
def test_a_run_that_fails_ends_the_others(tmp_path, fault, message):
    done = run(tmp_path, "builder.py", "--until", "1e9", FAULT=fault)
    assert done.returncode == 1
    last = done.stderr.strip().splitlines()[-1]
    assert re.search(f"^Error: run 2 of 3.*{message}", last), done.stderr[-2000:]
    assert last.endswith("The other runs were stopped")
    if fault in ("raise", "exit"):
        assert "Traceback" in done.stderr
    if fault != "import":
        # The runs that were stopped wrote all that they had made
        for index in (0, 2):
            own = [n for n in numbers_of(records(tmp_path)) if n % 3 == (index + 1) % 3]
            assert own and own == list(range(own[0], own[-1] + 1, 3))


def test_lost_records_give_exit_code_1(tmp_path):
    (tmp_path / "sink.py").write_text(
        """
import asyncio
from queue import Empty

from desflow import part
from desflow.connectors.egress.base import BaseEgress


class Broken(BaseEgress):
    async def run(self, queue):
        if part()[0] == 1:
            raise OSError("the disk is full")
        while True:
            try:
                queue.get_nowait()
            except Empty:
                await asyncio.sleep(0.001)
"""
    )
    (tmp_path / "model.py").write_text(
        BUILDER.replace(
            'app.add_egress(JsonlStorageEgress("out/records.jsonl"))',
            "from sink import Broken\napp.add_egress(Broken())",
        )
    )
    done = run(tmp_path, "model.py", "--until", "400", "--summary", "sum.json")
    assert done.returncode == 1, done.stderr
    assert "Error: Records of this run are lost: Broken did not" in done.stderr
    assert (tmp_path / "sum.json").exists()


# --------------------------------------------------- a job that is stopped


@pytest.fixture
def endless(tmp_path):
    """A job in a process group of its own, once each run has written records."""
    (tmp_path / "builder.py").write_text(BUILDER)
    with open(tmp_path / "log", "w") as log:
        job = subprocess.Popen(
            command("run", "builder.py", "--until", "1e9", "--summary", "sum.json"),
            cwd=tmp_path,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
    try:
        until = time.monotonic() + 60
        while len({n % 3 for n in numbers_of(whole_lines(tmp_path))}) < 3:
            assert job.poll() is None and time.monotonic() < until
            time.sleep(0.1)
        job.folder = tmp_path
        yield job
    finally:
        kill_group(job)


def kill_group(job):
    """Kills what is left of a job in a process group of its own."""
    try:
        os.killpg(job.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    job.wait()


def whole_lines(folder):
    return [line for line in records(folder) if line.endswith("}")]


def wait_until_gone(group, seconds=20):
    """Waits until no process of the group is left."""
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        try:
            os.killpg(group, 0)
        except (ProcessLookupError, PermissionError):
            return
        time.sleep(0.1)
    raise AssertionError("a process is left")


posix = pytest.mark.skipif(sys.platform == "win32", reason="uses process groups")


@posix
@pytest.mark.parametrize("to_all, stop", [(True, "SIGINT"), (False, "SIGTERM")])
def test_a_stopped_job_closes_the_sinks_of_all_runs(endless, to_all, stop):
    # Ctrl+C reaches every process of the terminal, and SIGTERM only the first
    (os.killpg if to_all else os.kill)(endless.pid, getattr(signal, stop))
    assert endless.wait(40) == 0
    wait_until_gone(endless.pid)
    log = (endless.folder / "log").read_text()
    assert "Simulation stopped by user." in log
    assert "so no summary was written to sum.json" in log
    assert "Traceback" not in log and "killed" not in log
    assert not (endless.folder / "sum.json").exists()
    for rest in range(3):
        own = [n for n in numbers_of(records(endless.folder)) if n % 3 == rest]
        assert own == list(range(own[0], own[-1] + 1, 3))


@posix
def test_a_run_ends_when_the_main_process_is_gone(endless):
    os.kill(endless.pid, signal.SIGKILL)
    endless.wait(10)
    wait_until_gone(endless.pid)
    for rest in range(3):
        own = [n for n in numbers_of(records(endless.folder)) if n % 3 == rest]
        assert own == list(range(own[0], own[-1] + 1, 3))


@posix
def test_a_second_ctrl_c_kills_a_run_that_does_not_close(tmp_path):
    (tmp_path / "sink.py").write_text(
        """
import asyncio
import time
from pathlib import Path

from desflow.connectors.egress.base import BaseEgress


class Stuck(BaseEgress):
    async def run(self, queue):
        while True:
            await asyncio.sleep(0.01)
            if not queue.empty():
                Path("began").touch()
                time.sleep(60)
"""
    )
    (tmp_path / "model.py").write_text(
        BUILDER.replace(
            'app.add_egress(JsonlStorageEgress("out/records.jsonl"))',
            "from sink import Stuck\napp.add_egress(Stuck())",
        )
    )
    job = subprocess.Popen(
        command("run", "model.py", "--until", "1e9"),
        cwd=tmp_path,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        start_new_session=True,
    )
    try:
        until = time.monotonic() + 60
        while not (tmp_path / "began").exists():
            assert job.poll() is None and time.monotonic() < until
            time.sleep(0.1)
        os.killpg(job.pid, signal.SIGINT)
        time.sleep(2)
        began = time.monotonic()
        os.killpg(job.pid, signal.SIGINT)
        _, log = job.communicate(timeout=30)
        assert time.monotonic() - began < 15
        assert "did not stop, so it was killed" in log
        wait_until_gone(job.pid)
    finally:
        kill_group(job)
        job.stderr.close()


# --------------------------------------------------- a script


def script(folder, text):
    (folder / "script.py").write_text(text)
    return subprocess.run(
        [sys.executable, "script.py"],
        cwd=folder,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=90,
    )


GUARDED = BUILDER + '\n\nif __name__ == "__main__":\n    app.run(until=400)\n'
NEEDS_A_FILE = (
    "app.split needs the model at the top level of a file, and app.run() under"
)


def test_a_script_runs_a_split_model(tmp_path):
    done = script(tmp_path, GUARDED)
    assert done.returncode == 0, done.stderr
    numbers = numbers_of(records(tmp_path))
    assert numbers == list(range(1, len(numbers) + 1)) and len(numbers) > 300


def test_a_script_without_a_guard_is_refused(tmp_path):
    done = script(tmp_path, BUILDER + "\n\napp.run(until=400)\n")
    assert done.returncode == 1
    assert NEEDS_A_FILE in done.stderr.strip().splitlines()[-1]
    assert not (tmp_path / "out").exists()


def test_a_model_made_in_a_function_is_refused(tmp_path):
    done = script(
        tmp_path,
        """
from desflow import SimulationContext


def main():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", "constant", value=1)
    app.split(runs=2, window=10)
    app.run(until=100)


if __name__ == "__main__":
    main()
""",
    )
    assert done.returncode == 1
    assert NEEDS_A_FILE in done.stderr.strip().splitlines()[-1]


def test_a_script_gets_the_error_of_a_run(tmp_path):
    done = script(tmp_path, GUARDED.replace('os.environ.get("FAULT")', '"raise"'))
    assert done.returncode == 1
    last = done.stderr.strip().splitlines()[-1]
    assert last.startswith("desflow.split.job.SplitFailed: run 2 of 3 failed at 1")


# --------------------------------------------------- the options


PART = ["--part=1", "--store", "redis://x", "--job"]


@pytest.mark.parametrize(
    "args, message",
    [
        (
            ["--split", "2", "--replications", "3"],
            "--split runs one job in parts; --repl",
        ),
        (["--split", "2", "--watch"], "--split runs one job in parts; --watch"),
        (["--split", "0"], "Invalid value for '--split'"),
        (["--window", "soon"], "run.split.window"),
        (["--part", "1"], "--part needs --store and --job"),
        (["--part", "1", "--job", "a"], "--part needs --store and --job"),
        (["--part", "1", "--store", "redis://x"], "--part needs --store and --job"),
        (["--job", "a"], "--part needs --store and --job"),
        (["--store", "redis://x"], "--part needs --store and --job"),
        (PART + ["a b"], "--job is letters, digits"),
        (PART + ["a", "--stdout"], "--part does one run of a split"),
        (PART + ["a", "--replications", "3"], "--part does one run of a split"),
        (PART + ["a", "--split", "1"], "--part needs --split with more than 1 run"),
        (PART[1:] + ["a", "--part", "4"], "--part 4 is not one of the 3 runs"),
        (["--split", "2", "--window", "0"], "run.split.window is above 0"),
    ],
)
def test_options_that_do_not_fit(tmp_path, args, message):
    done = run(tmp_path, "shop.yaml", *args)
    assert done.returncode == 2
    # Typer writes colour codes under GitHub Actions
    shown = re.sub(r"\x1b\[[0-9;]*m", "", done.stderr)
    assert message in " ".join(re.sub("[│╭╮╰╯─]", " ", shown).split())


def test_the_address_of_a_store_in_the_environment_changes_no_other_run(tmp_path):
    done = run(tmp_path, "shop.yaml", DESFLOW_SPLIT_STORE="redis://nowhere")
    assert done.returncode == 0, done.stderr


def test_the_log_names_the_run_that_the_others_wait_for(tmp_path, monkeypatch, caplog):
    path = tmp_path / "slow.py"
    path.write_text(
        """
import time

from desflow import SimulationContext, part

app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_arrival("orders", "constant", value=1, spawn="order")
app.split(runs=2, window=10)


@app.task(name="order")
def order(task_id):
    if part()[0] == 1 and app.env.now == 12:
        time.sleep(1)
"""
    )
    monkeypatch.setattr(job_module, "_LONG_WAIT", 0.3)
    context = load_context(tmp_path, "slow.py")
    with caplog.at_level(logging.INFO, "desflow.split.job"):
        ends = job_module.run_job(job_module.job_of(context, until=40), [])
    assert [end.index for end in ends] == [0, 1]
    assert "The other runs wait for run 2 of 2" in caplog.text


@pytest.mark.skipif(
    sys.platform == "win32", reason="the end of a pipe is no file there"
)
def test_a_run_that_dies_before_it_takes_its_pipe_is_found(tmp_path, monkeypatch):
    # On Windows the main process still holds the run's end of the pipe then. A copy that
    # stays open does the same here
    (tmp_path / "shop.yaml").write_text(FORMS["shop.yaml"])
    held = []
    pipe = job_module.multiprocessing.get_context("spawn").Pipe

    def pipe_that_stays_open(*args, **kwargs):
        ends = pipe(*args, **kwargs)
        held.append(os.dup(ends[1].fileno()))
        return ends

    context = load_context(tmp_path, "shop.yaml")
    job = job_module.job_of(context, until=40)
    spawn = job_module.multiprocessing.get_context("spawn")
    monkeypatch.setattr(spawn, "Pipe", pipe_that_stays_open, raising=False)
    monkeypatch.setattr(job_module, "start_process", _start_dead)
    try:
        with pytest.raises(
            job_module.SplitFailed, match="run . of 3 ended without a word"
        ):
            job_module.run_job(job, [])
    finally:
        for handle in held:
            os.close(handle)


def _start_dead(process):
    """Starts a process that ends at once with exit code 1."""
    process._target, process._args = sys.exit, (1,)
    process.start()


@pytest.mark.skipif(sys.platform == "win32", reason="has no signal of a thread")
def test_a_ctrl_c_that_another_thread_takes_waits_for_the_end_of_a_start():
    # NumPy has threads of its own on Linux, which the signal mask does not reach
    ended = threading.Event()
    other = threading.Thread(target=ended.wait, daemon=True)
    other.start()
    steps = []

    class Starting:
        def start(self):
            steps.append("begun")
            signal.pthread_kill(other.ident, signal.SIGINT)
            time.sleep(0.2)
            steps.append("started")

    handler = signal.getsignal(signal.SIGINT)
    try:
        with pytest.raises(KeyboardInterrupt):
            job_module.start_process(Starting())
    finally:
        ended.set()
    assert steps == ["begun", "started"]
    assert signal.getsignal(signal.SIGINT) is handler


def test_a_window_needs_a_split(tmp_path):
    (tmp_path / "plain.yaml").write_text("simulation: {sim_id: S, factor: 0}\n")
    done = run(tmp_path, "plain.yaml", "--window", "5", "--until", "9")
    assert done.returncode == 2
    assert "--window needs --split, or run.split in the file" in done.stderr


@pytest.mark.parametrize("option", [["--stdout"], ["--sample", "400"]])
def test_a_preview_runs_the_model_as_one(tmp_path, option):
    done = run(tmp_path, "shop.yaml", "--seed", "5", *option)
    assert done.returncode == 0, done.stderr
    assert "--sample and --stdout run it as one" in done.stderr
    keys = [json.loads(line).get("key", "") for line in done.stdout.splitlines()]
    assert {"reviews-1", "reviews-2", "reviews-3"} <= set(keys)


def test_a_low_level_model_without_a_factor_can_be_split_by_the_command(tmp_path):
    text = LOW_LEVEL.partition("model = ")[0] + 'model = LowLevelModel(shop, "Shop")\n'
    text = text.replace("env.registry.change(", "(lambda *a, **k: None)(")
    (tmp_path / "plain.py").write_text(text)
    done = run(tmp_path, "plain.py", "--split", "2", "--window", "50", "--until", "400")
    assert done.returncode == 0, done.stderr
    assert len(records(tmp_path)) > 100
