"""The classes of `desflow.models.settings`, in place of mappings of the same names."""

import re

import pytest
from pydantic import ValidationError

from desflow import (
    After,
    Batch,
    Cancel,
    Decide,
    DistributionConfig,
    Drain,
    Fire,
    Group,
    Interrupt,
    Listen,
    Member,
    Next,
    On,
    PreemptRule,
    QueueOrder,
    Release,
    Request,
    Resume,
    Router,
    Rule,
    Running,
    SimulationContext,
    Spawn,
    StartEntity,
    StartPlace,
    Step,
    Stop,
    Transfer,
    Wait,
)
from desflow.models.settings import plain
from desflow.values import generator
from tests.conformance.harness import RecordingEgress


@pytest.mark.parametrize(
    "setting, mapping",
    [
        (Next(weights={"ship": 9}), {"weights": {"ship": 9}}),
        (
            Next(when=[Rule(condition="attr.gift", task="wrap")], default="pack"),
            {"when": [{"condition": "attr.gift", "task": "wrap"}], "default": "pack"},
        ),
        (
            Wait(any={"late": Wait(timeout=5), "van": Wait(signal="van")}),
            {"any": {"late": {"timeout": 5}, "van": {"signal": "van"}}},
        ),
        (
            Wait(timeout=After(after=5, value=None)),
            {"timeout": {"after": 5, "value": None}},
        ),
        (
            Wait(each=3, branch=Wait(request="desk"), group=Group(at_least=2)),
            {"each": 3, "branch": {"request": "desk"}, "group": {"at_least": 2}},
        ),
        (
            Wait(running=Running(task="pick", where="attr.rush")),
            {"running": {"task": "pick", "where": "attr.rush"}},
        ),
        (Wait(handle="pool", index=0), {"handle": "pool", "index": 0}),
        (Fire(signal="done", from_="pack"), {"signal": "done", "from": "pack"}),
        (
            Decide(from_="reviewer", into="answer"),
            {"from": "reviewer", "into": "answer"},
        ),
        (On(path="a.b", value=None), {"path": "a.b", "value": None}),
        (
            Step(at=1, interrupt=Interrupt(task="pick", cause="jam")),
            {"at": 1, "interrupt": {"task": "pick", "cause": "jam"}},
        ),
        (
            StartEntity(
                key=1,
                task="ship",
                branches={"pick": StartPlace(task="pick", waiting=2)},
            ),
            {
                "key": 1,
                "task": "ship",
                "branches": {"pick": {"task": "pick", "waiting": 2}},
            },
        ),
    ],
)
def test_a_setting_is_read_as_its_mapping(setting, mapping):
    assert plain(setting) == mapping


def test_a_value_with_no_setting_is_the_same_object():
    value = {"a": [1, {"b": object()}]}
    assert plain(value) is value


def test_a_wrong_name_and_a_wait_of_two_kinds_are_refused():
    with pytest.raises(ValidationError, match="taks"):
        Wait(taks="pick")
    with pytest.raises(ValidationError, match="exactly one of"):
        Wait(task="pick", signal="van")
    with pytest.raises(ValidationError, match="none"):
        Wait()


def _shop(classes: bool) -> SimulationContext:
    """One model with every setting, written with classes or with mappings."""

    def use(setting):
        return setting if classes else plain(setting)

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_resource(
        "packers",
        queue=use(QueueOrder(rank="attr.rank", ties="lifo")),
        preempt=use(PreemptRule(when="holder.rank - request.rank >= 1")),
    )
    app.add_resource("bench", 2, 2)
    app.add_resource("desk", 1, 1, family=True, members=2)
    app.add_store("shelf", get_queue=use(QueueOrder(rank="attr.rank")))
    app.add_variable("seen", 0)
    app.add_signal("van")
    app.add_signal("bell", once=False, on=[use(On(spawn=Spawn(task="sweep")))])
    app.add_breakdown(
        "bench",
        DistributionConfig("constant", value="1 min"),
        DistributionConfig("constant", value=5),
    )
    app.add_arrival(
        "orders",
        dist="constant",
        value=7,
        spawn="pick",
        attributes={"rank": generator({"gen": "integer", "bounds": [1, 4]})},
    )
    app.add_start_state(
        [use(StartEntity(key="early", task="pick", attributes={"rank": 1}))]
    )

    @app.task(
        resource_id="packers",
        service_time=4,
        on_interrupt="resume",
        put=Transfer(store="shelf", item="attr.rank"),
        next=use(
            Next(when=[Rule(condition="attr.rank == 1", task="rush")], default="wrap")
        ),
    )
    def pick(task_id):
        return {"picked": True}

    @app.task(
        open=use_all(use, {"slot": Wait(request="bench")}),
        wait=use(Wait(any={"slot": Wait(handle="slot"), "late": Wait(timeout=20)})),
        next=use(Next(weights={"hold": 1, "leave": 1})),
        release=use(Release(handle="slot")),
    )
    def rush(task_id):
        return {"rushed": True}

    @app.task(
        batch=use(Batch(size=2, timeout=10)),
        resource_id=use(Member(of="desk", lowest="member.users + member.queue")),
        service_time=2,
        on=[use(On(fire=Fire(signal="bell", value=1)))],
    )
    def wrap(task_id):
        return {"wrapped": True}

    @app.task(wait=use(Wait(suspend=True)))
    def hold(task_id):
        return {"held": True}

    @app.task(
        wait=use(Wait(get=Transfer(store="shelf"))),
        resume=use(Resume(task="hold", limit=1)),
        interrupt=use(Interrupt(task="pick", where="attr.rank == 3", cause="stop")),
    )
    def leave(task_id):
        return {"left": True}

    @app.task(on=[use(On(path="Shop.variables.seen", value=5))])
    def sweep(task_id):
        return {"swept": True}

    return app


def use_all(use, opened):
    """The mapping of names stays, and each wait in it is a class or a mapping."""
    return {name: use(wait) for name, wait in opened.items()}


def _said(sink):
    """What the events say, without the time of day they were made at."""
    return [
        (r["sim_ts"], r["key"], r["task"], r["value"])
        for r in sink.records
        if r["stream_type"] == "event"
    ]


def test_a_model_of_classes_runs_as_the_same_model_of_mappings():
    results = []
    for classes in (True, False):
        app = _shop(classes)
        changes = []
        app.on_change.append(lambda c, kept=changes: kept.append((c.path, c.new)))
        sink = RecordingEgress()
        app.add_egress(sink)
        app.run(
            until=200, drain=Drain(limit="1 min") if classes else {"limit": "1 min"}
        )
        counts = app.env.registry.get("Shop.variables.seen").value
        results.append((app.env.now, counts, changes, _said(sink)))
    assert results[0] == results[1]
    assert results[0][1] == 5
    tasks = {task for _, _, task, _ in results[0][3]}
    assert tasks >= {"pick", "rush", "wrap", "leave", "sweep"}, tasks


def _other_tasks(use):
    app = SimulationContext(sim_id="Shop", factor=0).add_resource("packers")
    app.add_signal("van")

    @app.task(seize=use(Request(resource="packers", priority=1, patience=5)))
    def take(task_id):
        return {}

    @app.task(listen=use(Listen(signal="van", on=[On(spawn=Spawn(task="take"))])))
    def hear(task_id):
        return {}

    @app.task(open={"slot": use(Wait(request=Request(resource="packers")))})
    def ask(task_id):
        return {}

    @app.task(
        cancel=use(Cancel(handle="slot")),
        decide=use(Decide(from_="desk", into="verdict")),
    )
    def drop(task_id):
        return {}

    return app._tasks.specs


def _read(value):
    """A setting as text: objects by their class and what they hold."""
    if isinstance(value, dict):
        return {str(name): _read(one) for name, one in value.items()}
    if isinstance(value, (list, tuple)):
        return [_read(one) for one in value]
    if type(value).__module__.startswith("desflow"):
        held = getattr(value, "__dict__", None) or {
            name: getattr(value, name, None)
            for name in getattr(type(value), "__slots__", ())
        }
        return [type(value).__name__, _read(held)]
    return re.sub(r" at 0x[0-9a-fA-F]+", "", repr(value))


def test_the_other_settings_of_a_task_are_read_as_their_mappings():
    classes, mappings = _other_tasks(lambda setting: setting), _other_tasks(plain)
    assert set(classes) == {"take", "hear", "ask", "drop"}
    for name, spec in classes.items():
        assert _read(spec) == _read(mappings[name]), name
    assert classes["take"].seize is not None
    assert classes["hear"].listen is not None
    assert classes["ask"].open is not None
    assert classes["drop"].decide is not None


def test_a_run_stops_and_a_router_chooses_with_the_classes():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_variable("n", 0).add_step(at=30, path="Shop.variables.n", value=1)
    app.run(until=100, stop=Stop(condition="registry['Shop.variables.n'] == 1"))
    assert app.env.now == 30
    router = Router(Next(weights={"ship": 9, "pack": 1}))
    assert router.probabilities == pytest.approx({"ship": 0.9, "pack": 0.1})


def test_a_distribution_takes_durations():
    found = DistributionConfig("uniform", low="1 min", high="2 min")
    assert (found.low, found.high) == (60, 120)
    with pytest.raises(ValueError, match="must be a number"):
        DistributionConfig("constant", value="soon")


def _packing_shop(service="constant", **given):
    from desflow import SimulationContext

    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_resource("packers", current_cap=1, max_cap=1)
    app.add_service("packing", service, **given)
    app.add_arrival(
        "orders", DistributionConfig("constant", value="10 s"), spawn="pack"
    )
    app.with_stats("typical", interval=1000)

    @app.task(service_id="packing", resource_id="packers")
    def pack(task_id):
        return {"event_type": "packed"}

    return app


def test_a_service_and_an_arrival_take_a_distribution_config():
    """The same run as with the parameters written out, and the config is copied."""
    config = DistributionConfig("constant", value=4)
    app = _packing_shop(config)
    app.run(until=100)
    other = _packing_shop("constant", value=4)
    other.run(until=100)
    assert app.env.stats.readings() == other.env.stats.readings()
    app.env.registry.update("Shop.service.packing.value", 9)
    assert config.value == 4


def test_a_distribution_config_takes_no_parameter_beside_it():
    with pytest.raises(ValueError, match="rate cannot be given beside it"):
        _packing_shop(DistributionConfig("constant", value=4), rate=2)


def test_replicate_and_an_experiment_take_a_stop_and_a_drain():
    """The classes end a replication as the mappings do."""
    from desflow import ExperimentSpec, replicate

    settings = {"n": 2, "seed": 1, "until": 45, "measures": ["tasks.pack.finished"]}

    def busy():
        return _packing_shop("constant", value=12)

    drained = replicate(busy, drain=Drain(limit="1 min"), **settings)
    assert (
        drained.values == replicate(busy, drain={"limit": "1 min"}, **settings).values
    )
    assert drained.values != replicate(busy, **settings).values
    stop = Stop(condition="t >= 20")
    stopped = replicate(busy, stop=stop, **settings)
    assert (
        stopped.values
        == replicate(busy, stop={"condition": "t >= 20"}, **settings).values
    )
    spec = ExperimentSpec(
        experiment="shop",
        model=busy,
        until=45,
        replications=2,
        seed=1,
        measures=["tasks.pack.finished"],
        stop=stop,
        drain=Drain(limit="1 min"),
    )
    assert spec.stop == {"condition": "t >= 20"}
    assert spec.drain == {"limit": "1 min"}
