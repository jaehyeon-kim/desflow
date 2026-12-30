"""The tuning of a discovered model on logs whose model is known."""

import os
import random
import signal
import subprocess
import sys
import time
from concurrent.futures.process import BrokenProcessPool
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pytest
from mining_desk import DESK, desk_log
from typer.testing import CliRunner

from desflow.cli import app
from desflow.mining import Activity, EventLog
from desflow.mining import tune as tuning
from desflow.mining.discover import discover
from desflow.mining.numbers import measure_arrivals
from desflow.mining.pools import find_pools
from desflow.mining.report import tuned_report
from desflow.mining.settings import Settings
from desflow.mining.tune import Given, tune

DAY = 86400.0
MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
# The runs with the settings of the start. More than these mean that others were tried
ONE_TRIAL = 3


@pytest.fixture(scope="module")
def tuned():
    return tune(desk_log(28), score_runs=3)


def arriving(rates, seed=1):
    """One activity for each case, with this many cases on each day."""
    rng = random.Random(seed)
    found = []
    for day, rate in enumerate(rates):
        at = MONDAY + day * DAY
        while (at := at + rng.expovariate(rate / DAY)) < MONDAY + (day + 1) * DAY:
            found.append(
                Activity(str(len(found)), "A", at + 60, start=at, resource="x")
            )
    return EventLog(tuple(found))


def stage(found, name):
    return next(each for each in found.stages if each.name == name)


def test_a_rare_step_is_found_by_the_tuning(tuned):
    order = stage(tuned, "order")
    assert tuned.settings.noise in (0.0, 0.1)
    assert order.after < order.noise < order.before
    assert "loop" in str(tuned.model.order.tree)
    score = next(each for each in tuned.scores if each.measure == "order")
    assert score.tuned[0] < score.default[0] / 2
    assert "# Settings: noise" in tuned.model.text


def test_the_report_shows_the_settings_the_stages_and_the_score(tuned):
    text = tuned_report(tuned)
    noise = tuned.settings.noise
    assert f"| noise | 0.2 | {noise} |" in text
    assert f"The last {tuned.cases[2]} cases were not used before" in text
    assert "mean distance of 3 runs" in text
    assert "within the noise" in text and "does not prove" in text
    assert text.count("## Notes") <= 1


@pytest.fixture(scope="module")
def small():
    """About 400 cases, on which the default noise is not within the noise of the log."""
    return desk_log(9)


def test_the_limit_of_the_runs_is_kept_and_named(small):
    found = tune(small, runs=5, score_runs=2, payloads=False)
    assert found.runs == ONE_TRIAL
    assert stage(found, "order").note == "the runs were used up"


def test_a_choice_after_few_runs_says_so(small):
    found = tune(small, runs=12, score_runs=2, payloads=False)
    assert ONE_TRIAL < found.runs <= 12
    assert "used up" in stage(found, "order").note


def test_runs_in_processes_give_the_same_result(small):
    alone, together = (
        tune(small, runs=20, score_runs=2, workers=each, payloads=False)
        for each in (1, 2)
    )
    assert alone.runs > ONE_TRIAL and alone.settings.noise == 0.1
    assert tuned_report(alone) == tuned_report(together)
    assert alone.model.text == together.model.text


def test_a_setting_that_is_given_is_not_tuned(small):
    given, other = (
        tune(small, fixed=(name,), score_runs=2, payloads=False)
        for name in ("noise", "overlap")
    )
    assert given.settings.noise == 0.2
    # The same log gets another noise when it is not given
    assert other.runs > ONE_TRIAL and other.settings.noise == 0.1


def test_a_model_that_is_right_keeps_its_settings(small):
    start = Settings(noise=0.1)
    found = tune(small, settings=start, payloads=False, score_runs=2)
    assert found.runs > ONE_TRIAL
    assert found.settings == start
    assert found.scores[0].default == found.scores[0].tuned


def test_the_test_part_decides_no_setting(small):
    cases = sorted(small.cases().values(), key=lambda case: case[0].arrived)
    last = {each.case for case in cases[round(len(cases) * 0.8) :] for each in case}
    changed = tuple(
        replace(each, end=each.start + 9 * (each.end - each.start))
        if each.case in last
        else each
        for each in small.activities
    )
    first, other = (
        tune(each, runs=20, score_runs=2, payloads=False)
        for each in (small, replace(small, activities=changed))
    )
    assert first.runs > ONE_TRIAL and first.settings != Settings()
    assert other.settings == first.settings and other.model.text == first.model.text
    assert other.scores != first.scores


def test_a_log_with_few_cases_is_refused():
    with pytest.raises(ValueError, match="at least 200 cases, and this one has"):
        tune(arriving([10] * 15))


# The settings one by one


@pytest.mark.parametrize("seed", range(5))
def test_the_arrivals_are_those_since_the_last_change(seed):
    log = arriving([15] * 21 + [30] * 49, seed)
    found = measure_arrivals(log, "change")
    assert abs(found.first - MONDAY - 21 * DAY) <= 7 * DAY
    same = arriving([15] * 70, seed)
    assert measure_arrivals(same, "change") == measure_arrivals(same)


def test_a_change_of_the_rate_moves_the_period():
    found = tune(arriving([15] * 21 + [40] * 49), payloads=False, score_runs=2, runs=3)
    assert found.settings.arrival_period != "all"
    assert found.since is not None and "The arrivals are those from" in tuned_report(
        found
    )
    assert found.model.arrivals.times.mean == pytest.approx(DAY / 40, rel=0.1)


def test_a_high_confidence_closes_the_odd_evenings():
    rng = random.Random(3)
    found = []
    for day in range(56):
        hours = [*range(9, 17), *([20] if day % 8 == 0 else [])]
        for hour in hours if day % 7 < 5 else []:
            at = MONDAY + day * DAY + hour * 3600 + rng.uniform(0, 1800)
            found.append(
                Activity(str(len(found)), "A", at + 600, start=at, resource="ann")
            )
    log = EventLog(tuple(found))
    evenings = [
        any(
            hour % 24 == 20
            for hour in find_pools(log, Settings(confidence=each))
            .pools["ann"]
            .open_hours
        )
        for each in (0.1, 0.4)
    ]
    assert evenings == [True, False]


def test_the_size_of_a_delay_can_be_changed_or_left_out():
    log = []
    for case in range(60):
        at = MONDAY + case * 3600
        log += [
            Activity(str(case), "a", at + 60, start=at, resource="x"),
            Activity(str(case), "b", at + 7320, start=at + 7260, resource="y"),
        ]
    log = EventLog(tuple(log))
    means = [
        [
            times.mean
            for times in discover(log, settings=each, run=False).waits.delays.values()
        ]
        for each in (Settings(), Settings(delay_size=0.5), Settings(long_delay=None))
    ]
    assert means == [[7142], [3571], []]


# With a blueprint, and from the command


def test_the_hours_and_arrivals_of_a_given_blueprint_are_tuned(small):
    names = {"Hand Back": "hand_back"}
    found = tune(small, given=Given(DESK, names), score_runs=2)
    assert stage(found, "order").note == "the blueprint is given, so it is kept"
    assert found.scores
    assert found.model.blueprint["tasks"].keys() == DESK["tasks"].keys()
    assert "# Measurement Report" in tuned_report(found)


def test_a_blueprint_with_a_scenario_is_not_tuned(small):
    steps = [{"at": 5, "path": "Desk.resources.clerks.current_cap", "value": 1}]
    with pytest.raises(ValueError, match="no scenario"):
        tune(small, given=Given({**DESK, "scenario": steps}))


def test_the_command_tunes_a_log(tmp_path, small):
    path = tmp_path / "log.csv"
    lines = ["case_id,activity,start_time,end_time,resource"]
    for each in small.activities:
        times = [
            datetime.fromtimestamp(moment, timezone.utc).isoformat()
            for moment in (each.start, each.end)
        ]
        lines.append(",".join([each.case, each.name, *times, each.resource]))
    path.write_text("\n".join(lines))
    out = ["--out", str(tmp_path / "a.yaml"), "--report", str(tmp_path / "a.md")]
    options = ["discover", str(path), *out, "--tune", "--runs", "3"]
    result = CliRunner().invoke(app, options)
    assert result.exit_code == 0, result.output
    assert "more choose the settings" in result.output
    assert "## Tuning" in (tmp_path / "a.md").read_text()
    refused = CliRunner().invoke(app, [*options, "--no-run", "--force"])
    assert refused.exit_code == 2 and "--no-run" in refused.output


@pytest.mark.parametrize("option", ["--runs", "--workers"])
def test_an_option_of_the_tuning_needs_it(tmp_path, option):
    (tmp_path / "log.csv").write_text("case_id,activity,end_time\n")
    result = CliRunner().invoke(
        app, ["discover", str(tmp_path / "log.csv"), option, "3"]
    )
    assert result.exit_code == 2 and "need --tune" in result.output


def test_a_worker_that_is_ended_gives_a_message(tmp_path, monkeypatch):
    (tmp_path / "log.csv").write_text("case_id,activity,end_time\na,A,2026-01-01\n")

    def broken(*args, **options):
        raise BrokenProcessPool("a long text")

    monkeypatch.setattr(tuning, "tune", broken)
    out = str(tmp_path / "out.yaml")
    result = CliRunner().invoke(
        app, ["discover", str(tmp_path / "log.csv"), "--tune", "--out", out]
    )
    assert result.exit_code == 2 and "fewer --workers" in result.output


# The rules of a choice


def test_a_value_must_be_better_by_enough_and_beyond_chance():
    better = tuning._is_better
    assert better([1.0, 1.1, 0.9], [0.8, 0.9, 0.7])
    assert not better([1.0, 1.1, 0.9], [0.98, 1.08, 0.88])  # by 2% only
    assert not better([1.0, 1.0, 1.0], [0.1, 1.2, 1.1])  # by chance


def test_a_value_that_makes_the_order_worse_is_refused():
    start = [{"order": 0.10, "cycle_time": 9.0}, {"order": 0.12, "cycle_time": 9.0}]
    aim = tuning._Aim("cycle_time", start, {"order": 0.05})
    assert not aim.spoils([{"order": 0.15, "cycle_time": 1.0}])
    assert aim.spoils([{"order": 0.17, "cycle_time": 1.0}])


def test_each_pool_counts_by_its_own_distance():
    small, large = "resource_use a", "resource_use b"
    start = [{"order": 0.0, small: 0.1, large: 10.0}]
    aim = tuning._Aim("resource_use", start, {small: 0.05, large: 5.0})
    assert aim.noise == pytest.approx(0.5)
    # The small pool is twice as far, and the large one a little closer
    assert aim.values([{"order": 0.0, small: 0.2, large: 9.0}]) == [
        pytest.approx((2 + 0.9) / 2)
    ]


def test_a_trial_begins_before_the_cases_that_are_compared(small, tmp_path):
    parts = tuning._Parts.of(small)
    before = [each for each in parts.warm if each < parts.cut]
    assert before and parts.cut - before[0] <= parts.cycle
    replay = parts.replay(tmp_path / "arrivals.csv")
    maker = tuning._Maker(None, "", False)
    with tuning._Runner(1, 9, lambda text: None) as runner:
        search = tuning._Search(parts, maker, runner, replay, (), True)
        trial = search._trial(Settings())
    assert (replay.first, trial.since) == (before[0], parts.cut)
    # A case that arrives earlier is not compared, so the distance changes
    assert tuning._distances(trial, 1) != tuning._distances(
        replace(trial, since=before[0]), 1
    )


def test_the_last_column_has_exponential_times(tuned):
    cycle = next(each for each in tuned.scores if each.measure == "cycle_time")
    assert cycle.simple != cycle.tuned
    sections = tuning._with_simple_times(tuned.model.blueprint, tuned.model)
    assert {each["dist"] for each in sections["services"].values()} == {"exponential"}
    assert sections["services"]["repair"]["mean"] == pytest.approx(2700, rel=0.1)


# Runs that give nothing


def test_a_run_is_made_long_enough_for_long_cases():
    """The cases wait for one worker for days, and all arrive in ten hours."""
    found, free = [], 0.0
    for number in range(300):
        arrived = number * 120.0
        free = max(free, arrived) + 600
        found += [
            Activity(str(number), "in", MONDAY + arrived + 1, start=MONDAY + arrived),
            Activity(
                str(number),
                "do",
                MONDAY + free,
                start=MONDAY + free - 600,
                resource="x",
            ),
        ]
    result = tune(EventLog(tuple(found)), payloads=False, score_runs=2, runs=3)
    assert {each.measure for each in result.scores} >= {"order", "cycle_time"}
    assert result.no_score == ()


def test_the_run_of_a_given_blueprint_is_made_longer(small):
    model = {**DESK, "run": {"until": "1 hour"}}
    names = {"Hand Back": "hand_back"}
    found = tune(small, given=Given(model, names), score_runs=2, runs=3)
    assert found.scores and found.no_score == ()
    assert found.model.blueprint["run"] == {"until": "1 hour"}


def test_a_limit_of_the_cases_does_not_end_a_trial(small):
    arrival = {**DESK["arrivals"]["devices"], "max_events": 50}
    names = {"Hand Back": "hand_back"}
    first, limited = (
        tune(
            small,
            given=Given(
                {**DESK, "run": {"until": "9 days"}, "arrivals": {"devices": a}}, names
            ),
            score_runs=2,
        )
        for a in (DESK["arrivals"]["devices"], arrival)
    )
    assert limited.scores == first.scores and limited.stages == first.stages
    assert limited.model.blueprint["arrivals"]["devices"]["max_events"] == 50


def test_a_model_that_cannot_be_run_says_why():
    log = arriving([30] * 60)
    wrong = {"gen": "expr", "expr": "1 / 0"}
    model = {
        "simulation": {"sim_id": "S"},
        "resources": {"desk": {"current_cap": 1}},
        "services": {"a": {"dist": "exponential", "mean": 60}},
        "arrivals": {"c": {"dist": "exponential", "mean": 60, "spawn": "a"}},
        "tasks": {
            "a": {
                "service": "a",
                "resource": "desk",
                "payload": {"activity": "A", "x": wrong},
            }
        },
        "run": {"until": "2 weeks"},
    }
    found = tune(log, given=Given(model), score_runs=2)
    assert found.scores == ()
    assert [column for column, _ in found.no_score] == [
        "At first",
        "Tuned",
        "Exponential",
    ]
    assert all("division" in why for _, why in found.no_score)
    assert "division" in stage(found, "hours").note
    text = tuned_report(found)
    assert "The model of the column Tuned has no score: " in text
    assert "| Measure | Unit |" not in text


def test_the_progress_does_not_promise_runs_that_cannot_be(small):
    said = []
    tune(small, runs=1, score_runs=2, payloads=False, say=said.append)
    assert len(said) == 1 and "choose" not in said[0] and "score" in said[0]


# The worker processes


def test_a_worker_leaves_an_interrupt_to_the_command():
    with tuning._Runner(2, 9, lambda text: None) as runner:
        found = runner._pool.submit(signal.getsignal, signal.SIGINT).result()
    assert found == signal.SIG_IGN


@pytest.mark.skipif(sys.platform == "win32", reason="it reads the processes with ps")
def test_the_workers_end_with_the_command(tmp_path):
    script = tmp_path / "command.py"
    script.write_text(
        "import os, time\n"
        "from desflow.mining.tune import _Runner\n"
        "if __name__ == '__main__':\n"
        "    runner = _Runner(2, 9, print)\n"
        "    print(runner._pool.submit(os.getpid).result(), flush=True)\n"
        "    time.sleep(60)\n"
    )
    command = subprocess.Popen(
        [sys.executable, str(script)], stdout=subprocess.PIPE, text=True
    )
    worker = int(command.stdout.readline())
    command.terminate()
    command.wait(timeout=10)
    end = time.monotonic() + 20
    while time.monotonic() < end:
        try:
            os.kill(worker, 0)
        except ProcessLookupError:
            return
        time.sleep(0.1)
    os.kill(worker, signal.SIGKILL)
    pytest.fail("the worker was still there")


def test_cases_that_arrive_together_are_in_one_part():
    """A log with dates only has many cases at one time."""
    log = EventLog(
        tuple(
            Activity(
                str(n), "Pick", 86400.0 * (n // 15) + 60, start=86400.0 * (n // 15)
            )
            for n in range(200)
        )
    )
    parts = tuning._Parts.of(log)

    def arrived(part):
        return {each.arrived for each in part.activities}

    assert not arrived(parts.training) & arrived(parts.validation)
    assert not arrived(parts.validation) & arrived(parts.test)
    assert sum(parts.sizes) == 200


def test_an_error_ends_the_runs_that_have_begun():
    """After an error, or Ctrl+C, the workers are ended and not waited for."""
    runner = tuning._Runner(2, 10, print)
    started = time.monotonic()
    with pytest.raises(KeyboardInterrupt):
        with runner:
            assert runner._pool is not None
            runner._pool.submit(time.sleep, 60)
            while not (begun := list(runner._pool._processes.values())):
                time.sleep(0.01)
            raise KeyboardInterrupt
    assert time.monotonic() - started < 30
    assert not any(process.is_alive() for process in begun)
    assert not Path(runner._folder.name).exists()
