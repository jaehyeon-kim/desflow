"""Workers of a log: how fast each one is, when each one works, and how they are written."""

import random
import re
from dataclasses import replace
from datetime import datetime, timezone

import pytest
import yaml
from typer.testing import CliRunner

from desflow.cli import app
from desflow.mining import Activity, EventLog
from desflow.mining.discover import discover
from desflow.mining.numbers import time_step
from desflow.mining.pools import Pool, Pools, find_pools
from desflow.mining.report import report
from desflow.mining.settings import Settings
from desflow.mining.tune import tune
from desflow.mining.week import ALWAYS, HOUR
from desflow.mining.workers import find_workers

MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
DAY = 24 * HOUR
DIFFER = Settings(workers_differ=True)
MEANS = {"Pick": 300.0, "Pack": 1200.0}


def work(speeds, cases, *, shares=None, seed=1, step=0.0, sigma=0.5, gap=600.0):
    """Cases with a Pick and a Pack, each done by the worker who has been free for
    longest, or drawn with these shares for each activity."""
    rng = random.Random(seed)
    free = dict.fromkeys(speeds, MONDAY)
    found, at = [], MONDAY
    for case in range(cases):
        at += rng.expovariate(1 / gap)
        ready = at
        for name, mean in MEANS.items():
            if shares is None:
                who = min(free, key=lambda each: free[each])
            else:
                who = rng.choices(list(speeds), [shares[w][name] for w in speeds])[0]
            start = max(ready, free[who])
            seconds = mean * rng.lognormvariate(-(sigma**2) / 2, sigma) / speeds[who]
            free[who] = end = start + seconds
            times = [ready, start, end]
            if step:
                times = [round(each / step) * step for each in times]
            found.append(
                Activity(
                    str(case),
                    name,
                    times[2],
                    start=times[1],
                    enabled=times[0],
                    resource=who,
                )
            )
            ready = end
    return EventLog(tuple(found))


def speeds_of(log):
    pools = find_pools(log)
    (group,) = find_workers(log, pools).pools.values()
    return {each.member: each for each in group}


@pytest.mark.parametrize("step", [0.0, 60.0], ids=["exact", "minutes"])
def test_the_speeds_are_found_again(step):
    """The mean of the logarithms is 0, so the speeds are compared by their ratios."""
    truth = {"ana": 1.5, "ben": 1.0, "cy": 0.7}
    found = speeds_of(work(truth, 3000, step=step))
    for name in ("ana", "cy"):
        ratio = found[name].speed / found["ben"].speed
        assert ratio == pytest.approx(truth[name], rel=0.05)


def test_a_worker_who_does_the_long_activity_is_not_slow():
    """Everyone has the same speed; one does mostly the packing, four times as long."""
    truth = {"ana": 1.0, "ben": 1.0, "cy": 1.0}
    shares = {
        "ana": {"Pick": 5, "Pack": 2},
        "ben": {"Pick": 5, "Pack": 2},
        "cy": {"Pick": 1, "Pack": 6},
    }
    log = work(truth, 3000, shares=shares)
    members = tuple(truth)
    pool = Pool(
        "all", members, dict.fromkeys(members, 1), dict.fromkeys(members, ALWAYS)
    )
    found = find_workers(log, Pools({"all": pool}, dict.fromkeys(MEANS, "all")))
    speeds = found.speeds or dict.fromkeys(truth, 1.0)
    assert all(each == pytest.approx(1.0, abs=0.05) for each in speeds.values())


def test_equal_workers_keep_a_number_of_units():
    log = work({"ana": 1.0, "ben": 1.0}, 1500, seed=3)
    found = find_workers(log, find_pools(log))
    assert not found.pools and found.speeds == {}
    (why,) = found.kept.values()
    assert "the same speed, the same hours and the same activities" in why
    plain = discover(log, run=False)
    differ = discover(log, run=False, settings=DIFFER)
    assert differ.blueprint == plain.blueprint


def test_few_services_give_no_speed():
    log = work({"ana": 1.0, "ben": 3.0}, 8)
    found = find_workers(log, find_pools(log))
    assert found.speeds == {}


SPLIT = {
    "ana": {"Pick": 1, "Pack": 1},
    "ben": {"Pick": 1, "Pack": 0},
    "cy": {"Pick": 0, "Pack": 1},
}


def test_the_activities_of_a_worker_become_skills():
    """Ben packs once by mistake, which gives him no skill."""
    log = work(dict.fromkeys(SPLIT, 1.0), 400, shares=SPLIT, gap=1500.0)
    stray = next(
        each for each in log.activities if each.name == "Pack" and each.resource == "cy"
    )
    log = replace(
        log,
        activities=tuple(
            replace(each, resource="ben") if each is stray else each
            for each in log.activities
        ),
    )
    found = discover(log, settings=DIFFER, payloads=False)
    ((name, resource),) = found.blueprint["resources"].items()
    tasks = found.blueprint["tasks"]
    skills = {unit: set(each["skills"]) for unit, each in resource["units"].items()}
    pick, pack = (
        next(task for task in tasks if task.lower() == each)
        for each in ("pick", "pack")
    )
    assert skills == {"ana": {pick, pack}, "ben": {pick}, "cy": {pack}}
    assert tasks[pick]["skill"] == repr(pick) and tasks[pack]["skill"] == repr(pack)
    # The blueprint has run, and its cases take as long as those of the log
    assert found.comparison is not None, found.notes
    assert "| Pack, Pick |" in report(found) or "| Pick, Pack |" in report(found)


def test_an_activity_that_few_have_done_is_no_sign_of_a_skill():
    """Each did Pick often and Pack hardly ever, so the log cannot say who can pack."""
    shares = {who: {"Pick": 1, "Pack": 1} for who in ("ana", "ben")}
    log = work(dict.fromkeys(shares, 1.0), 300, shares=shares)
    few = [each for each in log.activities if each.name == "Pack"][:6]
    ends = [replace(each, resource="ana") for each in few]
    log = replace(
        log,
        activities=tuple(
            [each for each in log.activities if each.name == "Pick"] + ends
        ),
    )
    pool = Pool(
        "all", tuple(shares), dict.fromkeys(shares, 1), dict.fromkeys(shares, ALWAYS)
    )
    found = find_workers(log, Pools({"all": pool}, dict.fromkeys(MEANS, "all")))
    assert all(each.skills == () for group in found.pools.values() for each in group)


def test_a_worker_who_does_several_at_once_keeps_a_number_of_units():
    log = EventLog(
        tuple(
            Activity(str(n), "Bake", at + 900, start=at, resource=who)
            for n in range(80)
            for who in ("east", "west")
            for at in (MONDAY + n * 1000, MONDAY + n * 1000 + 100)
        )
    )
    found = find_workers(log, find_pools(log))
    assert list(found.kept.values()) == [
        "a worker of it does several activities at once"
    ]


def shifts(weeks=3):
    """Ana works in the morning and Ben in the afternoon, so one is always there from
    08:00 to 20:00, and Ben needs twice as long."""
    found = []
    for day in range(7 * weeks):
        for hour in range(8, 20):
            for quarter in range(2):
                at = MONDAY + day * DAY + hour * HOUR + quarter * 1800
                who, seconds = ("ana", 600) if hour < 14 else ("ben", 1200)
                found.append(
                    Activity(str(len(found)), "Serve", at + seconds, at, at, who)
                )
    return EventLog(tuple(found))


def test_the_hours_of_each_worker_become_steps_of_their_duty():
    found = discover(shifts(), settings=DIFFER, run=False)
    (name,) = found.blueprint["resources"]
    units = found.blueprint["resources"][name]["units"]
    assert list(units) == ["worker_1", "worker_2"]
    assert all(each["on_duty"] is False for each in units.values())
    assert units["worker_1"]["speed"] / units["worker_2"]["speed"] == pytest.approx(
        2, rel=0.01
    )
    duty = [
        (step["daily"], step["path"].split(".")[-2], step["value"])
        for step in found.blueprint["scenario"]
        if "on_duty" in step.get("path", "")
    ]
    assert duty == [
        ("08:00", "worker_1", True),
        ("14:00", "worker_1", False),
        ("14:00", "worker_2", True),
        ("20:00", "worker_2", False),
    ]
    assert not any("days" in step for step in found.blueprint["scenario"])
    assert not any("current_cap" in str(step) for step in found.blueprint["scenario"])


def test_the_blueprint_runs_and_its_report_names_no_worker():
    found = discover(work({"ana": 2.0, "ben": 0.5}, 600, gap=1500.0), settings=DIFFER)
    assert found.comparison is not None, found.notes
    text = report(found)
    assert "## Workers" in text and "| worker_1 |" in text
    assert "looks slow" in text
    assert "the speed, the hours and the activities of each worker of `" in text
    for written in (found.text, text):
        assert not re.search(r"\b(ana|ben)\b", written)
    assert yaml.safe_load(found.text)["resources"]


def test_the_names_of_the_log_without_the_other_columns():
    log = work({"Ana B.": 2.0, "ben": 0.5}, 600)
    found = discover(log, settings=DIFFER, run=False, payloads=False)
    (resource,) = found.blueprint["resources"].values()
    assert set(resource["units"]) == {"ana_b", "ben"}
    assert "the name, speed, hours and activities of each worker" in report(found)


@pytest.mark.parametrize(
    "seconds, step",
    [(0.5, 0.0), (7, 1.0), (180, 60.0), (2700, 900.0), (7200, HOUR), (DAY, DAY)],
)
def test_the_time_step_of_a_log(seconds, step):
    log = EventLog((Activity("1", "A", MONDAY + seconds, start=MONDAY),))
    assert time_step(log) == step


def two_shifts(speeds, days=90, seed=5):
    """One worker from 08:00 to 14:00 and one to 20:00. A case arrives every 18 minutes
    and takes 10 at the speed 1, so a slow second shift has a queue."""
    rng = random.Random(seed)
    found, free = [], MONDAY
    for day in range(days):
        at = MONDAY + day * DAY + 8 * HOUR
        while (at := at + rng.gammavariate(4, 270)) < MONDAY + day * DAY + 18 * HOUR:
            start = max(at, free)
            first = start < MONDAY + day * DAY + 14 * HOUR
            who, speed = ("ana", speeds[0]) if first else ("ben", speeds[1])
            free = start + rng.gammavariate(9, 600 / 9) / speed
            found.append(Activity(str(len(found)), "Serve", free, start, at, who))
    return EventLog(tuple(found))


@pytest.mark.parametrize("speeds, chosen", [((1.0, 1.0), False), ((2.0, 0.5), True)])
def test_the_tuning_decides_whether_the_workers_differ(speeds, chosen):
    found = tune(two_shifts(speeds), score_runs=2, payloads=False)
    (stage,) = [each for each in found.stages if each.name == "workers"]
    assert found.settings.workers_differ is chosen, stage
    if chosen:
        assert stage.after < stage.before and stage.note == "workers_differ yes"


CSV = "case_id,activity,start_time,end_time{}\n" + "".join(
    f"{n},A,2026-03-02T09:{n:02d}:00,2026-03-02T09:{n:02d}:30{{}}\n" for n in range(30)
)


def test_the_command_needs_the_names_of_the_workers(tmp_path):
    log = tmp_path / "log.csv"
    log.write_text(CSV.replace("{}", ""))
    args = ["discover", str(log), "--workers-differ", "--out", str(tmp_path / "m.yaml")]
    found = CliRunner().invoke(app, args)
    assert found.exit_code != 0 and "--resource" in found.output
    log.write_text(CSV.replace("{}", ",resource", 1).replace("{}", ",ana"))
    found = CliRunner().invoke(app, args)
    assert found.exit_code == 0, found.output
    assert "because it has one worker" in found.output
    given = CliRunner().invoke(
        app, [*args, "--force", "--blueprint", str(tmp_path / "m.yaml")]
    )
    assert given.exit_code != 0 and "keeps the resources" in given.output


def test_a_worker_of_an_activity_that_the_model_leaves_out():
    """Only Ben repairs, in one case of a hundred and in an order that the model does
    not have."""
    rng, activities = random.Random(1), []
    for case in range(2010):
        time = MONDAY + case * 600
        names = ("Pick", "Pack") if case % 100 else ("Pack", "Repair", "Pick")
        for name in names:
            who = "ben" if name == "Repair" else rng.choice(("ana", "ben"))
            start, time = time + 1, time + 1 + rng.uniform(30, 90)
            activities.append(Activity(str(case), name, time, start, resource=who))
    found = discover(EventLog(tuple(activities)), settings=DIFFER, payloads=False)
    assert found.order.lost == ("Repair",)
    ((_, resource),) = found.blueprint["resources"].items()
    skills = {unit: set(each["skills"]) for unit, each in resource["units"].items()}
    tasks = {found.names[name] for name in ("Pick", "Pack")}
    assert skills == {"ana": tasks, "ben": {*tasks, "Repair"}}
    # The blueprint has run
    assert found.comparison is not None, found.notes
