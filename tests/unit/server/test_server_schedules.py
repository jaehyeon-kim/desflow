"""Schedules through the API. The tests set the scheduler's clock, so none waits for a
real time of day."""

from datetime import datetime, timedelta, timezone

import pytest

from desflow.server import app as app_module
from desflow.server import repositories
from desflow.server.loops.scheduler import start_due

from server_caller import CAPACITY, PACKERS, Caller

RATE = "Shop.arrival.orders.rate"
ENDED = ("finished", "failed", "stopped", "cancelled")


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


class Planner(Caller):
    """A caller that also sets the scheduler's clock."""

    def __init__(self, client):
        super().__init__(client)
        self.server = client.app.state.server
        self.clock("2027-03-01T00:00:00")

    def clock(self, text):
        now = utc(text)
        self.server.clock = lambda: now

    def at(self, text):
        """Moves the clock and lets the scheduler look once."""
        self.clock(text)
        self.client.portal.call(start_due, self.server)

    def add(self, name, cron, status=201, **given):
        body = {"name": name, "simulation": "packers", "cron": cron, **given}
        return self("POST", "/schedules", status, json=body).json()

    def schedule(self, schedule_id):
        return self("GET", f"/schedules/{schedule_id}", 200).json()

    def runs(self, schedule_id):
        """The schedule's runs, by the time they are for."""
        found = self("GET", f"/runs?schedule_id={schedule_id}", 200).json()
        return sorted(found, key=lambda run: run["scheduled_for"])

    def times(self, schedule_id):
        return [run["scheduled_for"] for run in self.runs(schedule_id)]

    def write(self, function, *given):
        """Calls a repository function in a unit of work."""

        async def call():
            async with self.server.database.write() as work:
                await function(work.connection, *given)

        self.client.portal.call(call)


@pytest.fixture
def plan(serving, packers):
    with serving(DESFLOW_MAX_RUNS="4") as client:
        planner = Planner(client)
        planner.upload("packers", packers)
        yield planner


# What schedules are for


def test_a_daily_demo_runs_in_real_time_and_ends(plan):
    demo = plan.add("demo", "0 10 * * *", until=1800, factor=1)["schedule_id"]
    short = plan.add("short", "0 10 * * *", until=1, factor=1)["schedule_id"]
    plan.at("2027-03-01T10:00:01")
    (run,) = plan.runs(demo)
    detail = plan.run(run["run_id"])
    assert (detail["until"], detail["factor"]) == (1800, 1)
    assert (detail["started_by"], detail["actor"]) == (f"schedule:{demo}", "user")
    (run,) = plan.runs(short)
    ended = plan.until(run["run_id"], *ENDED)
    assert (ended["status"], ended["sim_ts"]) == ("finished", 1)
    last = plan.schedule(short)["last_run"]
    assert (last["run_id"], last["status"]) == (run["run_id"], "finished")


def test_business_hours_keep_their_local_time_and_start_nothing_at_the_weekend(plan):
    # Daylight saving ends in Melbourne on Sunday 4 April 2027
    plan.clock("2027-04-01T00:00:00")
    zone = "Australia/Melbourne"
    office = plan.add("office", "0 9 * * 1-5", timezone=zone, until=10)
    key = office["schedule_id"]
    assert office["next_run_at"] == "2027-04-01T22:00:00Z"
    plan.at("2027-04-01T22:00:01")
    plan.at("2027-04-02T23:30:00")
    plan.at("2027-04-03T23:30:00")
    assert len(plan.runs(key)) == 1
    assert plan.schedule(key)["next_run_at"] == "2027-04-04T23:00:00Z"
    plan.until(plan.runs(key)[0]["run_id"], *ENDED)
    plan.at("2027-04-04T23:00:01")
    assert plan.times(key) == ["2027-04-01T22:00:00Z", "2027-04-04T23:00:00Z"]


def test_a_run_with_no_end_is_replaced_each_night(plan):
    given = {"factor": 1, "overlap": "replace"}
    key = plan.add("night", "0 2 * * *", **given)["schedule_id"]
    plan.at("2027-03-01T02:00:01")
    old = plan.runs(key)[0]["run_id"]
    plan.until(old, "running")
    plan.at("2027-03-02T02:00:01")
    new = plan.runs(key)[1]["run_id"]
    plan.until(new, "running")
    old = plan.run(old)
    assert old["status"] == "stopped" and old["error"] is None
    assert old["ended_at"] <= plan.run(new)["started_at"]


def test_a_nightly_dataset_covers_the_day_before_also_when_it_is_late(plan):
    given = {"factor": 0, "until": 600, "logical_start_time": "-1d"}
    key = plan.add("nightly", "0 2 * * *", **given)["schedule_id"]
    plan.at("2027-03-05T11:00:00")
    # With the usual catch-up only the newest missed run starts
    assert plan.times(key) == ["2027-03-05T02:00:00Z"]
    run_id = plan.runs(key)[0]["run_id"]
    assert plan.until(run_id, *ENDED)["status"] == "finished"
    records = plan("GET", f"/runs/{run_id}/records?types=event", 200).json()
    assert records
    for record in records:
        assert record["data"]["timestamp"].startswith("2027-03-04T02:")


def test_a_load_test_changes_only_its_own_runs(plan):
    usual = plan.add("usual", "0 1 * * *", until=10)["schedule_id"]
    load = plan.add("load", "0 1 * * 1", until=10, params={RATE: 0.5})["schedule_id"]
    plan.at("2027-03-01T01:00:01")
    rates = {}
    for key in (usual, load):
        run_id = plan.runs(key)[0]["run_id"]
        plan.until(run_id, "finished")
        changes = plan("GET", f"/runs/{run_id}/changes", 200).json()
        rates[key] = [(c["new_value"], c["source"]) for c in changes]
        assert plan.run(run_id)["params"].get(RATE) == (0.5 if key == load else None)
    assert rates == {usual: [], load: [(0.5, "schedule")]}


def test_a_planned_fault_is_a_simulation_of_its_own(plan):
    fault = f"\nscenario:\n  - {{at: 60, path: {CAPACITY}, value: 1}}\n"
    plan.upload("fault", {"main.yaml": PACKERS + fault})
    key = plan.add("fault", "0 3 * * *", simulation="fault", until=120)["schedule_id"]
    plan.at("2027-03-01T03:00:01")
    run_id = plan.runs(key)[0]["run_id"]
    assert plan.until(run_id, *ENDED)["status"] == "finished"
    (change,) = plan("GET", f"/runs/{run_id}/changes", 200).json()
    assert (change["sim_ts"], change["new_value"], change["source"]) == (
        60,
        1,
        "scenario",
    )


def test_a_repeatable_test_gives_the_same_records_each_time(plan):
    given = {"seed": 7, "until": 900, "logical_start_time": "2027-01-01T00:00:00"}
    key = plan.add("repeat", "0 * * * *", **given)["schedule_id"]
    found = []
    for hour in (1, 2):
        plan.at(f"2027-03-01T0{hour}:00:01")
        run_id = plan.runs(key)[-1]["run_id"]
        plan.until(run_id, "finished")
        records = plan("GET", f"/runs/{run_id}/records?types=event", 200).json()
        found.append([record["data"] for record in records])
    assert found[0] == found[1] and len(found[0]) > 3


# Missed runs and runs that overlap


@pytest.mark.parametrize(
    "catchup, late, hours",
    [
        ("all", 0, [2, 3, 4]),
        ("latest", 0, [4]),
        ("none", 30, [4]),
        ("none", 61, []),
    ],
)
def test_runs_missed_while_the_server_was_down(plan, catchup, late, hours):
    given = {"catchup": catchup, "max_catchup": 3, "until": 10}
    key = plan.add("hourly", "0 * * * *", **given)["schedule_id"]
    now = utc("2027-03-01T04:00:00") + timedelta(seconds=late)
    plan.at(now.replace(tzinfo=None).isoformat())
    assert plan.times(key) == [f"2027-03-01T0{hour}:00:00Z" for hour in hours]
    # The same moment starts nothing twice
    plan.write(
        repositories.update_schedule, key, {"next_run_at": utc("2027-03-01T04:00:00")}
    )
    plan.at(now.replace(tzinfo=None).isoformat())
    assert len(plan.runs(key)) == len(hours)
    assert plan.schedule(key)["next_run_at"] == "2027-03-01T05:00:00Z"


def test_missed_runs_that_may_not_overlap_run_one_after_another(plan):
    given = {"catchup": "all", "overlap": "skip", "until": 1, "factor": 1}
    key = plan.add("hourly", "0 * * * *", **given)["schedule_id"]
    plan.at("2027-03-01T03:00:01")
    # A due time that comes while the missed ones still run is skipped
    plan.at("2027-03-01T04:00:01")
    runs = plan.runs(key)
    assert plan.times(key) == [f"2027-03-01T0{hour}:00:00Z" for hour in (1, 2, 3)]
    ended = [plan.until(run["run_id"], "finished", "failed") for run in runs]
    for before, after in zip(ended, ended[1:]):
        assert before["ended_at"] <= after["started_at"]


def test_a_newer_run_replaces_what_is_left_of_the_missed_ones(plan):
    given = {"catchup": "all", "overlap": "replace", "factor": 1}
    key = plan.add("hourly", "0 * * * *", **given)["schedule_id"]
    plan.at("2027-03-01T03:00:01")
    plan.until(plan.runs(key)[0]["run_id"], "running")
    plan.at("2027-03-01T04:00:01")
    plan.until(plan.runs(key)[3]["run_id"], "running")
    statuses = [run["status"] for run in plan.runs(key)]
    assert statuses == ["stopped", "cancelled", "cancelled", "running"]


def test_a_run_goes_on_when_its_replacement_cannot_start(plan):
    given = {"overlap": "replace", "factor": 1, "params": {CAPACITY: 2}}
    key = plan.add("hourly", "0 * * * *", **given)["schedule_id"]
    plan.at("2027-03-01T01:00:01")
    plan.until(plan.runs(key)[0]["run_id"], "running")
    # The same due time again does not end its own run
    due = {"next_run_at": utc("2027-03-01T01:00:00")}
    plan.write(repositories.update_schedule, key, due)
    plan.at("2027-03-01T01:00:06")
    text = PACKERS.replace("packers", "people")
    plan.upload("packers", {"main.yaml": text})
    plan.at("2027-03-01T02:00:01")
    assert [run["status"] for run in plan.runs(key)] == ["running", "failed"]


def test_runs_that_may_overlap_are_active_together(plan):
    key = plan.add("hourly", "0 * * * *", overlap="allow", factor=1)["schedule_id"]
    for hour in (1, 2):
        plan.at(f"2027-03-01T0{hour}:00:01")
    for run in plan.runs(key):
        plan.until(run["run_id"], "running")
    assert [run["status"] for run in plan.runs(key)] == ["running", "running"]


# Errors


def test_a_schedule_with_an_error_does_not_hold_the_others(plan):
    bad = plan.add("bad", "0 * * * *", until=10)["schedule_id"]
    good = plan.add("good", "0 * * * *", until=10)["schedule_id"]
    plan.write(repositories.update_schedule, bad, {"timezone": "Gone/Away"})
    plan.at("2027-03-01T01:00:01")
    assert len(plan.runs(good)) == 1 and plan.runs(bad) == []
    assert "Gone/Away" in plan.schedule(bad)["last_error"]
    assert plan.schedule(good)["last_error"] is None
    plan("PATCH", f"/schedules/{bad}", 200, json={"timezone": "UTC"})
    plan.at("2027-03-01T02:00:01")
    assert len(plan.runs(bad)) == 1
    assert plan.schedule(bad)["last_error"] is None


def test_a_new_version_a_schedule_does_not_fit_gives_a_failed_run(plan):
    broken = plan.add("broken", "0 * * * *", until=10)["schedule_id"]
    params = {CAPACITY: 2}
    unfit = plan.add("unfit", "0 * * * *", params=params)["schedule_id"]
    text = PACKERS.replace("packers", "people")
    plan.upload("packers", {"main.yaml": text})
    plan.at("2027-03-01T01:00:01")
    (run,) = plan.runs(unfit)
    assert run["status"] == "failed"
    assert CAPACITY in plan.run(run["run_id"])["error"]
    plan.until(plan.runs(broken)[0]["run_id"], "finished")
    plan.upload("packers", {"main.yaml": "simulation: 5"}, parsed="error")
    plan.at("2027-03-01T02:00:01")
    assert plan.runs(broken)[1]["status"] == "failed"


def test_a_scheduler_that_has_stopped_is_reported(serving, monkeypatch):
    async def nothing(server):
        pass

    monkeypatch.setattr(app_module, "start_due", nothing)
    with serving() as client:
        plan = Planner(client)
        plan.at("2027-03-01T00:00:00")
        health = plan("GET", "/health", 200).json()
        assert health["scheduler"] == {
            "status": "ok",
            "last_pass_at": "2027-03-01T00:00:00Z",
        }
        plan.clock("2027-03-01T00:00:31")
        health = plan("GET", "/health", 503).json()
        assert health["scheduler"]["status"] == "not running"
        assert plan("GET", "/health", 503, auth=None).json() == {"status": "error"}


# The routes


@pytest.mark.parametrize(
    "given, said",
    [
        ({"cron": "* * *"}, "cron"),
        ({"cron": "0 0 31 2 *"}, ""),
        ({"timezone": "Mars/Base"}, "Mars/Base"),
        ({"params": {"Shop.nothing": 1}}, "Shop.nothing"),
        ({"logical_start_time": "someday"}, "logical_start_time"),
        ({"overlap": "maybe"}, "overlap"),
        ({"max_catchup": 0}, "max_catchup"),
        ({"every": 5}, "every"),
    ],
)
def test_a_wrong_schedule_is_refused(plan, given, said):
    answer = plan.add("wrong", **{"cron": "0 * * * *", "status": 422, **given})
    assert said in answer["detail"]
    assert plan("GET", "/schedules", 200).json() == []


def test_a_schedule_is_changed_disabled_and_deleted(plan):
    added = plan.add("one", "0 1 * * *", factor=1, params={CAPACITY: 2}, actor="me")
    key = added["schedule_id"]
    assert added["created_by"] == "user"
    plan.add("one", "0 1 * * *", status=409)
    plan.add("two", "0 1 * * *", status=404, simulation="none")
    changed = plan(
        "PATCH", f"/schedules/{key}", 200, json={"cron": "30 4 * * *", "params": {}}
    ).json()
    assert changed["next_run_at"] == "2027-03-01T04:30:00Z"
    assert (changed["params"], changed["factor"], changed["name"]) == ({}, 1, "one")
    plan("PATCH", f"/schedules/{key}", 422, json={"cron": "x"})
    plan("PATCH", f"/schedules/{key}", 422, json={"overlap": None})
    plan("PATCH", "/schedules/99", 404, json={"cron": "0 1 * * *"})

    off = plan("PATCH", f"/schedules/{key}", 200, json={"enabled": False}).json()
    assert off["next_run_at"] is None
    plan.at("2027-03-05T05:00:00")
    # Enabling it starts none of the runs it missed
    on = plan("PATCH", f"/schedules/{key}", 200, json={"enabled": True}).json()
    assert on["next_run_at"] == "2027-03-06T04:30:00Z"
    plan.at("2027-03-05T06:00:00")
    assert plan.runs(key) == []


def test_a_change_made_when_a_run_is_due_does_not_lose_the_run(plan):
    key = plan.add("nightly", "0 2 * * *", until=10)["schedule_id"]
    plan.clock("2027-03-01T02:00:02")
    plan("PATCH", f"/schedules/{key}", 200, json={"name": "renamed"})
    plan.at("2027-03-01T02:00:05")
    assert plan.times(key) == ["2027-03-01T02:00:00Z"]


def test_deleting_a_schedule_cancels_only_its_queued_runs(plan):
    given = {"catchup": "all", "factor": 1}
    key = plan.add("hourly", "0 * * * *", **given)["schedule_id"]
    plan.at("2027-03-01T02:00:01")
    active, queued = [run["run_id"] for run in plan.runs(key)]
    plan.until(active, "running")
    plan("DELETE", f"/schedules/{key}", 204)
    plan("DELETE", f"/schedules/{key}", 404)
    assert plan.run(queued)["status"] == "cancelled"
    left = plan.run(active)
    assert (left["status"], left["schedule_id"]) == ("running", None)


def test_the_schedules_of_a_deleted_simulation_are_switched_off(plan, packers):
    key = plan.add("one", "0 * * * *", until=10)["schedule_id"]
    plan("DELETE", "/sims/packers", 204)
    held = plan.schedule(key)
    assert (held["enabled"], held["next_run_at"]) == (False, None)
    plan("PATCH", f"/schedules/{key}", 409, json={"enabled": True})
    # Its other fields can still be changed
    plan("PATCH", f"/schedules/{key}", 200, json={"name": "kept"})
    plan.upload("packers", packers)
    assert plan.schedule(key)["enabled"] is False
    plan("PATCH", f"/schedules/{key}", 200, json={"enabled": True})


def test_a_storage_that_is_away_switches_no_schedule_off(plan, work_dir, tmp_path):
    """An unmounted volume looks like a storage without folders."""
    key = plan.add("hourly", "0 * * * *", until=10)["schedule_id"]
    sync = plan.server.files.sync
    sims = work_dir / "storage" / "sims"
    away = tmp_path / "away"

    def look():
        for _ in range(3):
            plan.client.portal.call(sync)

    sims.rename(away)
    look()
    assert plan("GET", "/sims", 200).json()["sims"] == []
    plan.at("2027-03-01T01:00:01")
    assert plan.schedule(key)["enabled"] is True
    assert plan.runs(key) == []
    if sims.exists():
        sims.rmdir()
    away.rename(sims)
    look()
    plan.at("2027-03-01T02:00:01")
    assert plan.times(key) == ["2027-03-01T02:00:00Z"]
