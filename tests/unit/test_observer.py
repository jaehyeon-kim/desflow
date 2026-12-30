"""The hooks a program that hosts a run uses, such as `desflow serve`."""

from datetime import datetime, timedelta, timezone

import pytest

from desflow import InMemoryEgress, SimulationContext, load_context
from desflow.builder.context import parts_of, scratch_registry
from desflow.core.observer import RunObserver
from desflow.core.registry import ValueKind, value_kind
from desflow.core.statistics import STAT_LEVELS


def shop(stats=None, sink=True, **kwargs):
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=7, **kwargs)
    app.add_resource("desk", current_cap=1, max_cap=3)
    app.add_service("serve", dist="normal", mean=5, std=1)
    app.add_arrival("orders", dist="exponential", mean=6, spawn="serve")

    @app.task("serve", "desk", name="serve")
    def serve(task_id):
        return {"id": task_id}

    # It starts before the first `serve` and finishes after it
    app.add_service("browse", dist="constant", value=45)
    app.add_arrival(
        "visits", dist="constant", value=60, first_at=1, max_events=3, spawn="browse"
    )

    @app.task("browse", name="browse")
    def browse(task_id):
        return {"id": task_id}

    if stats:
        app.with_stats(stats)
    memory = InMemoryEgress()
    if sink:
        app.add_egress(memory)
    return app, memory


def observed(app, until=200):
    records, steps, closed = [], [], []
    parts_of(app).defaults.observer = RunObserver(
        records.append,
        lambda: steps.append(1),
        lambda: False,
        lambda: closed.append(app.env.now),
    )
    app.run(until=until)
    return records, steps, closed


@pytest.mark.parametrize("warmup", [None, 30])
@pytest.mark.parametrize("stats", ["none", "minimal", "basic", "typical", "all"])
def test_the_models_sinks_receive_the_same_records_as_without_an_observer(
    stats, warmup
):
    settings = {"logical_start_time": datetime(2026, 1, 1), "warmup": warmup}
    plain, alone = shop(stats, **settings)
    plain.run(until=200)
    watched, memory = shop(stats, **settings)
    records, _, _ = observed(watched)
    expected = alone.tables()
    assert expected["events"].num_rows
    assert memory.tables() == expected
    names = {r["path_id"] for r in records if r["stream_type"] == "telemetry"}
    assert "Shop.stats.tasks.serve.wait_mean" in names


def test_every_published_statistic_has_a_level():
    app, _ = shop("all")
    app.run(until=200)
    stats = {name.rpartition(".")[2] for name in app.env.stats.readings()}
    assert stats <= set(STAT_LEVELS)


def test_a_model_without_sinks_publishes_to_its_observer_after_the_warmup():
    app, _ = shop(sink=False, warmup=50)
    records, steps, closed = observed(app)
    assert records and min(r["sim_ts"] for r in records) >= 50
    assert len(steps) > len(records) / 10
    assert closed == [200]


def test_a_model_without_sinks_goes_live_with_an_observer(caplog):
    start = datetime.now(timezone.utc) - timedelta(seconds=60)
    times = {"logical_start_time": start, "go_live_at": start + timedelta(seconds=59)}
    app, _ = shop(sink=False, **times)
    with caplog.at_level("INFO"):
        records, _, closed = observed(app, until=60)
    assert "reached go-live" in caplog.text
    assert records and closed == [60]


def test_a_paced_run_takes_a_change_while_it_waits_for_its_next_event():
    app = SimulationContext(sim_id="Shop", factor=0.3)
    app.add_variable("limit", 1)
    app.add_process(ten_seconds)
    changes, waits = [], []
    app.on_change.append(lambda change: changes.append((change.at, change.new)))

    def while_waiting():
        waits.append(app.env.now)
        return len(waits) == 3

    def before_step():
        if len(waits) == 3 and not changes:
            app.env.registry.change("Shop.variables.limit", 2)

    parts_of(app).defaults.observer = RunObserver(
        lambda record: None, before_step, while_waiting, lambda: None
    )
    app.run(until=10)
    ((at, value),) = changes
    # Three waits of 0.1 s, where 0.3 real seconds are one simulation second
    assert value == 2 and 0.9 < at < 5
    assert app.env.now == 10


def ten_seconds(context):
    yield context.env.timeout(10)


def test_an_interrupt_while_the_run_starts_also_reports_the_close():
    app, _ = shop()
    closed = []
    parts_of(app).defaults.observer = RunObserver(
        lambda record: None, lambda: None, lambda: False, lambda: closed.append(True)
    )

    def interrupted():
        raise KeyboardInterrupt

    app._start_loops = lambda env: interrupted()
    with pytest.raises(KeyboardInterrupt):
        app.start(until=10)
    assert closed == [True]


def test_value_kind_says_what_a_path_takes():
    app, _ = shop()
    app.add_container("tank", current_cap=5.0, max_cap=10.0)
    app.add_variable("limit", 3)
    app.add_variable("open", True)
    app.add_variable("mode", "fast")
    app.add_variable("steps", [1, 2])
    registry = scratch_registry(app)
    kinds = {path: value_kind(registry, path) for path in registry.paths()}
    assert kinds["Shop.resources.desk.current_cap"] == ValueKind("int", True)
    assert kinds["Shop.containers.tank.max_cap"] == ValueKind("number", True)
    assert kinds["Shop.service.serve.mean"] == ValueKind("number")
    assert kinds["Shop.variables.limit"] == ValueKind("number")
    assert kinds["Shop.variables.open"] == ValueKind("bool")
    assert kinds["Shop.variables.mode"] == ValueKind("str")
    assert kinds["Shop.variables.steps"] == ValueKind("json")


def test_relative_times_count_from_the_now_given(tmp_path):
    (tmp_path / "main.yaml").write_text(
        "simulation:\n  sim_id: Shop\n  logical_start_time: -1d\n  go_live_at: now\n"
    )
    now = datetime(2026, 3, 5, 2, tzinfo=timezone.utc)
    app = load_context(tmp_path, "main.yaml", now=now)
    assert app.logical_start_time == datetime(2026, 3, 4, 2, tzinfo=timezone.utc)
    assert app.go_live_at == now
