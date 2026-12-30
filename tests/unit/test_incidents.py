"""Incidents: faults that come at random, last for a drawn time and end."""

import math
import textwrap

import numpy as np
import pytest

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    IncidentConfig,
    InMemoryEgress,
    Sampler,
    SimParameter,
    SimulationContext,
    run_incident,
)
from desflow.blueprint import BlueprintError
from desflow.builder.context import parts_of
from desflow.models.distributions import DISTRIBUTIONS
from desflow.values.models import Sample

HOUR = 3600.0


class Kept(InMemoryEgress):
    """Keeps the records as they were published."""

    def __init__(self):
        super().__init__()
        self.records = []

    def _keep(self, batch):
        self.records += [dict(each) for each in batch]


PAY = "Shop.service.pay"
TILLS = "Shop.resources.tills.current_cap"

BLUEPRINT = """
simulation: {{sim_id: Shop, factor: 0, random_seed: 7}}
resources:
  tills: {{current_cap: 3, max_cap: 5}}
  desks: {{current_cap: 2, max_cap: 2}}
containers:
  stock: {{current_cap: 100, level: 50}}
services:
  pay: {{dist: exponential, mean: 60}}
arrivals:
  customers: {{dist: exponential, mean: 40, spawn: checkout}}
variables: {{price: 4}}
tasks:
  checkout: {{resource: tills, service: pay, payload: {{event_type: paid}}}}
incidents:
  slow:
{incident}
run: {{until: {until}}}
"""
SLOW = """
targets: [Shop.service.pay]
every: {dist: exponential, mean: 2 h}
lasts: {dist: uniform, low: 10 min, high: 50 min}
factor: 5
record: {type: slow_payments}
"""


def load(tmp_path, incident=SLOW, until="10 days"):
    path = tmp_path / "shop.yaml"
    text = textwrap.indent(incident.strip("\n"), "    ")
    path.write_text(BLUEPRINT.format(incident=text, until=until))
    return SimulationContext.from_yaml(path)


def labels_of(app, **run):
    sink = Kept()
    app.add_egress(sink, when="labels")
    app.run(**run)
    return sink.records


def shop(**incident):
    """A model without random draws: a fault an hour long, two hours after the last."""
    app = SimulationContext("Shop", factor=0, random_seed=1)
    app.add_resource("tills", current_cap=3, max_cap=5)
    app.add_resource("desks", current_cap=2, max_cap=5)
    app.add_service("pay", dist="constant", value=60)
    settings = {
        "every": {"dist": "constant", "value": "2 h"},
        "lasts": {"dist": "constant", "value": "1 h"},
        **incident,
    }
    app.add_incident("fault", **settings)
    return app


def short(labels):
    return [
        (
            each["sim_ts"] / HOUR,
            each["label"]["phase"],
            each["path"],
            each["old"],
            each["new"],
        )
        for each in labels
    ]


def test_the_time_under_incidents_is_the_known_share():
    days = 2000
    app = shop(
        targets=[PAY],
        factor=5,
        every={"dist": "exponential", "mean": "2 h"},
        lasts={"dist": "uniform", "low": "10 min", "high": "50 min"},
    )
    labels = labels_of(app, until=days * 24 * HOUR)
    at = [each["sim_ts"] for each in labels]
    lasted = np.subtract(at[1::2], at[: len(at[1::2]) * 2 : 2])
    share = lasted.sum() / (days * 24 * HOUR)
    # 30 minutes of every 150; the error of a renewal process over this time is 0.0013
    assert share == pytest.approx(0.2, abs=0.005)
    assert lasted.min() >= 10 * 60 and lasted.max() <= 50 * 60


def test_the_records_name_the_incident_and_the_change(tmp_path):
    labels = labels_of(load(tmp_path))
    assert len(labels) > 50
    for index, each in enumerate(labels):
        phase = "start" if index % 2 == 0 else "end"
        assert each["label"] == {
            "incident": "slow",
            "phase": phase,
            "type": "slow_payments",
        }
        assert each["path"] == PAY
        assert (each["old"], each["new"]) == ((1, 5) if phase == "start" else (5, 1))


PARAMETERS = {
    "exponential": {"rate": 0.1},
    "normal": {"mean": 50, "std": 2},
    "lognormal": {"mean": 10, "std": 4},
    "truncated_normal": {"mean": 10, "std": 4},
    "poisson": {"mean": 12},
    "geometric": {"p": 0.2},
    "constant": {"value": 8},
    "uniform": {"low": 2, "high": 9},
    "triangular": {"low": 1, "mode": 3, "high": 6},
    "gamma": {"shape": 2, "scale": 3},
    "weibull": {"shape": 2, "scale": 3},
    "empirical": {"values": [2, 5, 9]},
}


def test_every_family_has_a_case():
    assert set(PARAMETERS) == set(DISTRIBUTIONS)


@pytest.mark.parametrize("dist", PARAMETERS)
@pytest.mark.parametrize("seed", [3, None])
def test_a_factor_multiplies_the_draws_and_changes_none(dist, seed):
    plain = DistributionConfig(dist=dist, **PARAMETERS[dist])
    slowed = DistributionConfig(dist=dist, **PARAMETERS[dist])
    plain.stream = slowed.stream = "service.pay"
    slowed.factor = 5
    one, other = Sampler(seed=seed), Sampler(seed=seed)
    draws = [one.sample(plain) for _ in range(50)]
    assert [other.sample(slowed) for _ in range(50)] == [5 * each for each in draws]


def test_a_service_and_an_arrival_take_the_factor_while_the_incident_lasts():
    app = shop(targets=[PAY, "Shop.arrival.orders"], factor=2)
    app.add_arrival("orders", dist="constant", value=600, spawn="checkout")
    came = []

    @app.task(service_id="pay", resource_id="tills")
    def checkout(order_id):
        came.append((app.env.now, order_id))
        return {}

    app.run(until=4 * HOUR)
    # An order comes every 10 minutes, and every 20 in the third hour
    minutes = [at / 60 for at, _ in came]
    assert minutes == [*range(10, 121, 10), 140, 160, 180, *range(190, 240, 10)]


def test_a_task_takes_the_factor_of_the_time_its_service_starts():
    app = shop(targets=[PAY], factor=5)
    app.add_arrival("orders", dist="constant", value=2390, spawn="checkout")
    app.task(service_id="pay", resource_id="tills", name="checkout")(
        lambda n: {"status": "finished"}
    )
    sink = Kept()
    app.add_egress(sink)
    app.run(until=4 * HOUR)
    status = {}
    for each in sink.records:
        value = each["value"] if each["stream_type"] == "event" else {}
        if value.get("status") in ("started", "finished"):
            status.setdefault(each["key"], []).append(each["sim_ts"])
    # The sixth order is still served when the run ends
    lasted = [times[1] - times[0] for times in status.values() if len(times) == 2]
    # The third order starts 30 seconds before the incident and keeps the time it has
    # drawn, and the fourth starts in it
    assert lasted == [60, 60, 60, 300, 60]


def test_a_value_is_set_and_given_back():
    labels = labels_of(shop(targets=[TILLS], value=1), until=7 * HOUR)
    assert short(labels) == [
        (2, "start", TILLS, 3, 1),
        (3, "end", TILLS, 1, 3),
        (5, "start", TILLS, 3, 1),
        (6, "end", TILLS, 1, 3),
    ]


def test_no_limit_is_a_value():
    limit = "Shop.resources.tills.queue_limit"
    app = shop(targets=[limit], value=None)
    app.add_resource("tills", current_cap=3, max_cap=5, queue_limit=4)
    labels = labels_of(app, until=4 * HOUR)
    assert [(each["old"], each["new"]) for each in labels] == [(4, None), (None, 4)]


@pytest.mark.parametrize("value", [2, 1])
def test_a_change_during_the_incident_stays(value):
    # The value 1 is the one the incident set, and it stays too
    app = shop(targets=[TILLS, "Shop.resources.desks.current_cap"], value=1)
    app.add_step(at="2.5 h", path=TILLS, value=value)
    labels = labels_of(app, until=4 * HOUR)
    ends = [each[2:] for each in short(labels) if each[1] == "end"]
    assert ends == [(TILLS, value, value), ("Shop.resources.desks.current_cap", 1, 2)]
    assert app.env.registry.get(TILLS).value == value


def test_a_change_before_the_next_incident_is_the_value_it_gives_back():
    app = shop(targets=[TILLS], value=1)
    app.add_step(at="4 h", path=TILLS, value=5)
    labels = labels_of(app, until=7 * HOUR)
    assert short(labels)[-2:] == [(5, "start", TILLS, 5, 1), (6, "end", TILLS, 1, 5)]


def test_an_incident_that_is_turned_off_ends_and_on_draws_a_new_time():
    active = "Shop.incidents.fault.active"
    app = shop(targets=[TILLS], value=1)
    app.add_step(at="2.5 h", path=active, value=False)
    app.add_step(at="10 h", path=active, value=True)
    assert short(labels_of(app, until=14 * HOUR)) == [
        (2, "start", TILLS, 3, 1),
        (2.5, "end", TILLS, 1, 3),
        (12, "start", TILLS, 3, 1),
        (13, "end", TILLS, 1, 3),
    ]


def test_an_incident_that_is_off_never_starts(tmp_path):
    assert labels_of(load(tmp_path, SLOW + "active: false\n")) == []
    app = load(tmp_path)
    sink = Kept()
    app.add_egress(sink, when="labels")
    app.start(until=24 * HOUR, overrides={"Shop.incidents.slow.active": False})
    app.finish()
    app.close()
    assert sink.records == []


def test_an_incident_changes_no_draw_of_the_model(tmp_path):
    def arrivals(incident):
        app = load(tmp_path, incident, until="2 days")
        sink = Kept()
        app.add_egress(sink)
        app.run()
        return [
            each["sim_ts"]
            for each in sink.records
            if each["stream_type"] == "event"
            and each["value"].get("status") == "queued"
        ]

    with_faults = arrivals(SLOW)
    assert len(with_faults) > 1000
    assert with_faults == arrivals(SLOW + "active: false\n")


def test_the_times_can_change_during_the_run():
    app = shop(targets=[TILLS], value=1)
    app.add_step(at="2.5 h", path="Shop.incidents.fault.lasts.value", value=1800)
    app.add_step(at="2.5 h", path="Shop.incidents.fault.every.value", value=3600)
    # The end at 3 h was drawn before the change
    assert [each[0] for each in short(labels_of(app, until=6.2 * HOUR))] == [
        *(2, 3, 4, 4.5, 5.5, 6),
    ]


def test_hits_takes_some_of_the_targets_at_random():
    targets = [f"Shop.variables.v{index}" for index in range(5)]
    app = shop(targets=targets, value=1, hits=2)
    for index in range(5):
        app.add_variable(f"v{index}", 0)
    labels = labels_of(app, until=3000 * HOUR)
    starts = [each for each in labels if each["label"]["phase"] == "start"]
    pairs = [
        (one["path"], other["path"]) for one, other in zip(starts[::2], starts[1::2])
    ]
    assert all(one < other for one, other in pairs)
    counts = [sum(path in pair for pair in pairs) for path in targets]
    # 40% of 999 incidents each, with a standard error of 15
    assert all(abs(count - 400) < 60 for count in counts)
    assert len(set(pairs)) == 10


def test_generated_values_are_evaluated_at_each_start(tmp_path):
    incident = """
    targets: [Shop.variables.price]
    every: {dist: constant, value: 1 h}
    lasts: {dist: constant, value: 1 h}
    value: {gen: uniform, low: 10, high: 20}
    record: {was: {gen: param, path: Shop.variables.price}}
    """
    labels = labels_of(load(tmp_path, textwrap.dedent(incident), until="1 day"))
    starts = [each for each in labels if each["label"]["phase"] == "start"]
    assert len({each["new"] for each in starts}) == len(starts) == 12
    assert all(10 <= each["new"] <= 20 for each in starts)
    assert all(each["label"]["was"] == each["new"] for each in labels)


def test_the_three_apis_give_the_same_incidents(tmp_path):
    until = 5 * 24 * HOUR
    from_yaml = short(labels_of(load(tmp_path), until=until))
    every = {"dist": "exponential", "mean": "2 h"}
    lasts = {"dist": "uniform", "low": "10 min", "high": "50 min"}

    app = SimulationContext("Shop", factor=0, random_seed=7)
    app.add_service("pay", dist="exponential", mean=60)
    app.add_incident("slow", targets=[PAY], every=every, lasts=lasts, factor=5)
    assert short(labels_of(app, until=until)) == from_yaml

    env = DynamicRealtimeEnvironment(factor=0)
    incident = IncidentConfig(
        targets=[PAY],
        every=DistributionConfig(dist="exponential", mean=7200),
        lasts=DistributionConfig(dist="uniform", low=600, high=3000),
        factor=5,
    )
    service = {"pay": DistributionConfig(dist="exponential", mean=60)}
    env.registry.register_sim_parameter(
        SimParameter("Shop", service=service, incidents={"slow": incident})
    )
    sink = Kept()
    env.setup_egress([sink], labels=[True])
    env.start_internal(run_incident(env, "Shop", "slow", incident, Sampler(seed=7)))
    env.run(until=until)
    env.teardown()
    assert short(sink.records) == from_yaml


def test_a_second_run_starts_without_the_fault_of_the_first():
    app = shop(targets=[PAY], factor=5)
    first = short(labels_of(app, until=2.5 * HOUR))
    assert first == [(2, "start", PAY, 1, 5)]
    app.start(until=HOUR)
    assert app.env.registry.get_config(PAY).factor == 1
    app.close()


def test_a_registered_config_starts_without_a_factor():
    config = DistributionConfig(dist="constant", value=1)
    config.factor = 5
    env = DynamicRealtimeEnvironment(factor=0)
    env.registry.register_sim_parameter(SimParameter("S", service={"a": config}))
    assert config.factor == 1


def test_an_incident_to_come_does_not_keep_a_run_going():
    app = shop(targets=[TILLS], value=1)
    app.add_arrival("orders", dist="constant", value=60, max_events=3, spawn="checkout")
    app.task(service_id="pay", resource_id="tills", name="checkout")(lambda n: {})
    app.run()
    assert app.env.now < HOUR


def test_work_that_waits_for_the_end_of_an_incident_is_done():
    app = shop(targets=[TILLS], value=0, every={"dist": "constant", "value": 90})
    app.add_arrival(
        "orders", dist="constant", value=100, max_events=1, spawn="checkout"
    )
    app.task(service_id="pay", resource_id="tills", name="checkout")(lambda n: {})
    app.run(until=200, drain=True)
    assert app.env.now == pytest.approx(90 + HOUR + 60)
    assert parts_of(app).run.in_system == 0


def test_explain_says_that_the_formulas_leave_incidents_out(tmp_path):
    assert "incidents" in str(load(tmp_path).analyze())


def test_an_incident_may_not_stand_still_during_the_run():
    app = shop(targets=[TILLS], value=1)
    for part in ("every", "lasts"):
        app.add_step(at=0, path=f"Shop.incidents.fault.{part}.value", value=0)
    with pytest.raises(ValueError, match="both always give 0"):
        app.run(until=10 * HOUR)


REFUSED = [
    ("factor: 5", "", "needs a factor"),
    ("factor: 5", "factor: 5\nvalue: 3", "not both"),
    ("factor: 5", "factor: 0", "above 0"),
    ("factor: 5", "factor: true", "must be a number"),
    ("factor: 5", "factor: .inf", "finite"),
    ("factor: 5", "factor: 5\nhits: 2", "from 1 to the number of its targets, 1"),
    ("factor: 5", "factor: 5\nhits: true", "must be a number"),
    ("[Shop.service.pay]", "[]", "at least 1"),
    ("[Shop.service.pay]", "[Shop.service.pay, Shop.service.pay]", "twice"),
    ("[Shop.service.pay]", "[Shop.service.pya]", "did you mean 'Shop.service.pay'"),
    ("[Shop.service.pay]", "[Shop.service.pay.rate]", "write 'Shop.service.pay'"),
    ("{type: slow_payments}", "{phase: x}", "has a phase already"),
]


@pytest.mark.parametrize("old,new,message", REFUSED)
def test_a_wrong_incident_is_refused_at_load(tmp_path, old, new, message):
    assert old in SLOW
    with pytest.raises(BlueprintError, match=message):
        load(tmp_path, SLOW.replace(old, new))


@pytest.mark.parametrize(
    "path,value,message",
    [
        (PAY, 3, "a whole distribution"),
        ("Shop.resources.till.current_cap", 3, "did you mean"),
        (TILLS, 9, "within"),
        (TILLS, "many", "many"),
        ("Shop.containers.stock.level", 0, "what the container holds"),
        ("Shop.incidents.slow.active", "false", "a path of an incident"),
    ],
)
def test_a_wrong_target_of_a_value_is_refused_at_load(tmp_path, path, value, message):
    text = SLOW.replace("factor: 5", f"value: {value}").replace(PAY, path)
    with pytest.raises(BlueprintError, match=message):
        load(tmp_path, text)


def test_times_that_are_both_zero_are_refused():
    zero = {"dist": "constant", "value": 0}
    with pytest.raises(ValueError, match="both always give 0"):
        shop(targets=[TILLS], value=1, every=zero, lasts=zero)


@pytest.mark.parametrize(
    "path,factor,message",
    [
        (PAY, 3, "is a target of incident 'fault' too"),
        ("Shop.service.pay.value", None, "are one distribution"),
    ],
)
def test_two_incidents_do_not_share_a_target(path, factor, message):
    app = shop(targets=[PAY], factor=2)
    once = {"dist": "constant", "value": 10}
    settings = {"value": 5} if factor is None else {"factor": factor}
    app.add_incident("other", targets=[path], every=once, lasts=once, **settings)
    with pytest.raises(ValueError, match=message):
        app.run(until=10)


def test_a_target_with_an_override_is_checked_with_it():
    app = shop(targets=[TILLS], value=4)
    with pytest.raises(ValueError, match="within"):
        app.start(until=10, overrides={"Shop.resources.tills.max_cap": 3})


def test_the_paths_of_an_incident_are_registry_paths():
    paths = shop(targets=[TILLS], value=1).registry_paths()
    assert paths["Shop.incidents.fault.active"] is True
    assert paths["Shop.incidents.fault.every.value"] == 2 * HOUR
    assert paths["Shop.incidents.fault.lasts.value"] == HOUR
    assert not any(math.isnan(each) for each in paths.values() if type(each) is float)


def test_an_incident_turned_off_at_its_very_start_does_not_happen():
    app = shop(targets=[TILLS], value=0)
    app.add_step(at=2 * HOUR, path="Shop.incidents.fault.active", value=False)
    assert labels_of(app, until=12 * HOUR) == []


def test_max_cap_is_no_target():
    app = shop(targets=["Shop.resources.tills.max_cap"], value=1)
    with pytest.raises(ValueError, match="set 'Shop.resources.tills.current_cap'"):
        app.run(until=HOUR)


def test_a_change_of_one_key_leaves_the_others_to_go_back():
    app = shop(targets=["Shop.variables.prices"], value={"a": 9, "b": 9})
    app.add_variable("prices", {"a": 1, "b": 2})
    path = "Shop.variables.prices"
    app.add_step(at=2.5 * HOUR, path=path, key="a", value=5)
    app.run(until=4 * HOUR)
    assert app.env.registry.get(path).value == {"a": 5, "b": 2}


def test_a_service_drawn_as_a_value_keeps_its_type_without_an_incident():
    app = SimulationContext("Shop", factor=0, random_seed=1)
    app.add_service("pay", dist="constant", value=2)
    app.start()
    node = Sample(gen="sample", service="pay")
    drawn = app.values.evaluate(node, app.values.scope_of())
    app.close()
    assert drawn == 2 and isinstance(drawn, int)


def _constant(seconds):
    return {"dist": "constant", "value": seconds}


def test_a_key_removed_while_an_incident_lasts_stays_removed():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_variable("prices", {"tea": 1, "milk": 5})
    path = "Shop.variables.prices"
    app.add_incident(
        "sale",
        every=_constant(2),
        lasts=_constant(5),
        targets=[path],
        value={"tea": 9, "milk": 9},
    )
    app.add_step(at=3, path=path, key="tea", value=None)
    app.run(until=8)
    assert app.env.registry.get(path).value == {"milk": 5}


def test_an_incident_turned_off_early_does_not_keep_the_run_going():
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_resource("tills", current_cap=2, max_cap=4)
    app.add_service("pay", dist="constant", value=2)
    app.add_arrival(
        "customers", dist="constant", value=1, max_events=1, spawn="checkout"
    )
    app.add_incident(
        "short", every=_constant(1), lasts=_constant(1000), targets=[TILLS], value=1
    )
    app.add_step(at=2, path="Shop.incidents.short.active", value=False)

    @app.task(service_id="pay", resource_id="tills")
    def checkout(task_id):
        return {"event_type": "paid"}

    app.run()
    assert app.env.now == 3


def test_the_incident_itself_follows_its_active_path():
    env = DynamicRealtimeEnvironment(factor=0)
    incident = IncidentConfig(
        every=DistributionConfig("constant", value=5),
        lasts=DistributionConfig("constant", value=1),
        targets=[TILLS],
        value=1,
        active=False,
    )
    env.registry.register_incident("Shop", "fault", incident)
    env.registry.update("Shop.incidents.fault.active", True)
    assert incident.active is True
