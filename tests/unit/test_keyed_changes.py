"""A change of one key of a mapping variable: from the registry, a scenario step, an `on:`
entry and an ingress message."""

import logging
import math
import queue

import pytest

from desflow import On, SimulationContext
from desflow.connectors.ingress.base import BaseIngress, KeyedChange, parse_change
from desflow.core.registry import ParamRejected
from desflow.values.models import Expr, Sequence, ValueGenerationError

MODELS = "Shop.variables.models"
LIMIT = "Shop.variables.limit"
START = {"p1": {"price": 1}, "p2": {"price": 2}}


class Messages(BaseIngress):
    """An ingress that sends these messages at once."""

    def __init__(self, *messages):
        self.messages = messages

    async def run(self, ingress_queue: queue.Queue) -> None:
        for message in self.messages:
            ingress_queue.put(self.queue_item(message))


def shop(*messages, models=START):
    context = SimulationContext(sim_id="Shop", factor=0)
    context.add_variable("models", models)
    context.add_variable("limit", 5)
    if messages:
        context.add_ingress(Messages(*messages))
    return context


def started(context):
    """The registry of a started run, and the changes it accepts from now on."""
    context.start(until=10)
    found = []
    registry = context.env.registry
    registry.on_change.append(found.append)
    return registry, found


def test_a_key_changes_one_entry_and_reports_the_whole_mapping():
    context = shop()
    registry, found = started(context)
    held = registry.get(MODELS).value
    change = registry.change(MODELS, {"price": 9}, key="p2", reason="retrained")
    assert change.old == START and change.old is held
    assert change.new == {**START, "p2": {"price": 9}}
    assert (change.key, change.requested) == ("p2", {"price": 9})
    registry.update(MODELS, {"price": 3}, key="p3")
    registry.update(MODELS, None, key="p1")
    registry.update(MODELS, None, key="missing")
    assert registry.get(MODELS).value == {"p2": {"price": 9}, "p3": {"price": 3}}
    assert [one.key for one in found] == ["p2", "p3", "p1", "missing"]
    assert registry.change(LIMIT, 6).key is None
    context.finish()


def test_a_key_is_refused_where_it_means_nothing():
    context = shop()
    registry, found = started(context)
    with pytest.raises(ParamRejected, match="'Shop.variables.limit' holds no mapping"):
        registry.change(LIMIT, 6, key="p1")
    with pytest.raises(ParamRejected, match="a key of 'Shop.variables.models' is text"):
        registry.change(MODELS, 6, key=17)
    with pytest.raises(ParamRejected, match="is not a registry path"):
        registry.change("Shop.variables.other", 6, key="p1")
    assert not found
    context.finish()


@pytest.mark.parametrize(
    "message,key",
    [
        ({"path": "a", "value": 1}, None),
        ({"path": "a", "value": 1, "key": None}, None),
        ({"path": "a", "value": 1, "key": "k"}, "k"),
        ({"path": "a", "value": None, "key": "k"}, "k"),
    ],
)
def test_a_message_with_a_key_is_a_keyed_change(message, key):
    item = BaseIngress().queue_item(message)
    assert isinstance(item, KeyedChange) == (key is not None)
    assert getattr(item, "key", None) == key
    assert tuple(item) == ("a", message["value"])


def test_parse_change_reads_no_key():
    """A connector of 1.6.0 calls it, whose messages may carry a `key` of their own."""
    message = {"path": "a", "value": 1, "key": "k"}
    assert type(parse_change(message)) is tuple
    with pytest.raises(ValueError, match="a non-null value"):
        parse_change({**message, "value": None})


@pytest.mark.parametrize(
    "message", [{"path": "a", "key": "k"}, {"path": "a", "value": None}]
)
def test_a_message_without_a_value_is_refused(message):
    with pytest.raises(ValueError, match="a non-null value"):
        BaseIngress().queue_item(message)


def messages_applied(context, count):
    """Runs the model until the ingress has applied `count` changes. The messages come
    from another thread, so the clock is paced, and the model gives up at 2,000 s."""
    found = []
    context.on_change.append(found.append)
    context.factor, context.strict = 0.01, False

    @context.add_process
    def wait(context):
        while len(found) < count and context.env.now < 2_000:
            yield context.env.timeout(1)

    context.start()
    while context.peek() < math.inf:
        context.step()
    values = dict(context.env.registry.get(MODELS).value)
    limit = context.env.registry.get(LIMIT).value
    context.close()
    return found, values, limit


def test_ingress_messages_change_a_key_and_keep_their_order():
    context = shop(
        {"path": MODELS, "key": "p1", "value": {"price": 7}},
        {"path": MODELS, "value": {"p9": 1}},
        {"path": MODELS, "key": "p8", "value": 8},
        {"path": MODELS, "key": "p9", "value": None},
    )
    found, values, _ = messages_applied(context, 4)
    assert [one.key for one in found] == ["p1", None, "p8", "p9"]
    assert {(one.source, one.actor) for one in found} == {("ingress", "Messages")}
    assert values == {"p8": 8}


def test_a_key_for_a_plain_value_is_ignored_with_one_warning(caplog):
    context = shop(
        {"path": LIMIT, "key": "sender-1", "value": 6},
        {"path": LIMIT, "key": "sender-1", "value": None},
        {"path": LIMIT, "key": 17, "value": 7},
    )
    with caplog.at_level(logging.WARNING):
        found, _, limit = messages_applied(context, 2)
    assert [(one.new, one.key) for one in found] == [(6, None), (7, None)]
    assert limit == 7
    assert caplog.text.count("so the key is ignored") == 1
    assert caplog.text.count("its value is null") == 1


BLUEPRINT = """
simulation:
  sim_id: Shop
  factor: 0
variables:
  models: {p1: 1, p2: 2}
  limit: 5
scenario:
  - {at: 1, path: Shop.variables.models, key: p1, value: 10}
  - {at: 2, path: Shop.variables.models, key: p2, value: null}
  - at: 3
    path: Shop.variables.models
    key: p3
    value: {gen: expr, expr: "registry['Shop.variables.limit'] + 1"}
    record: {what: models}
run:
  until: 10
"""


def blueprint(tmp_path, text):
    path = tmp_path / "shop.yaml"
    path.write_text(text)
    return SimulationContext.from_yaml(path)


@pytest.mark.parametrize("api", ["yaml", "builder"])
def test_a_scenario_step_changes_a_key(tmp_path, api):
    if api == "yaml":
        context = blueprint(tmp_path, BLUEPRINT)
    else:
        context = shop(models={"p1": 1, "p2": 2})
        context.add_step(1, MODELS, 10, key="p1").add_step(2, MODELS, key="p2")
        value = Expr(gen="expr", expr="registry['Shop.variables.limit'] + 1")
        context.add_step(3, MODELS, value, record={"what": "models"}, key="p3")
    found = []
    context.on_change.append(found.append)
    context.run(until=10)
    assert [(one.at, one.key, one.source) for one in found] == [
        (1, "p1", "scenario"),
        (2, "p2", "scenario"),
        (3, "p3", "scenario"),
    ]
    assert found[-1].new == {"p1": 10, "p3": 6}


@pytest.mark.parametrize(
    "old,new,reason",
    [
        ("models, key: p1", "limit, key: p1", "holds no mapping, so a step takes no key"),
        ("path: Shop.variables.models, key: p1, value: 10", "key: p1, record: {a: 1}", "a key needs a path and value"),
        ("key: p1", "key: 17", "valid string"),
    ],
)  # fmt: skip
def test_a_wrong_key_of_a_step_is_refused_at_load(tmp_path, old, new, reason):
    assert old in BLUEPRINT
    with pytest.raises(ValueError, match=reason):
        blueprint(tmp_path, BLUEPRINT.replace(old, new, 1))


@pytest.mark.parametrize(
    "step,reason",
    [
        ({"path": LIMIT, "value": 1, "key": "a"}, "holds no mapping"),
        ({"path": MODELS, "value": 1, "key": 17}, "key is text, got 17"),
        ({"record": {"a": 1}, "key": "a"}, "key needs a path and value"),
    ],
)
def test_a_wrong_key_of_a_builder_step_is_refused(step, reason):
    context = shop()
    with pytest.raises(ValueError, match=reason):
        context.add_scenario([{"at": 1, **step}])
        context.run(until=5)


def test_a_variable_with_number_keys_is_warned_of(caplog):
    context = shop(models={17: 1, "p2": 2})
    context.add_step(1, MODELS, 5, key="17")
    with caplog.at_level(logging.WARNING):
        context.run(until=5)
        context.run(until=5)
    assert caplog.text.count("has the key 17, which is not text") == 1


ON_KEY = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
variables:
  status: {c1: new, c2: new}
  limit: 5
arrivals:
  visits: {dist: constant, value: 2, spawn: visit}
tasks:
  visit:
    vars:
      customer: {gen: sequence, start: 1, format: "c{}"}
    payload:
      customer_id: {gen: expr, expr: customer}
    on:
      - {path: Shop.variables.status, key: {gen: expr, expr: customer}, value: gold}
      - {path: Shop.variables.status, key: c2, value: null, when: "t > 5"}
"""


@pytest.mark.parametrize("api", ["yaml", "builder"])
def test_an_on_entry_sets_and_removes_one_key(tmp_path, api):
    if api == "yaml":
        context = blueprint(tmp_path, ON_KEY)
    else:
        context = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
        context.add_variable("status", {"c1": "new", "c2": "new"})
        context.add_arrival("visits", "constant", value=2, spawn="visit")
        customer = Expr(gen="expr", expr="customer")
        path = "Shop.variables.status"
        context.task(
            name="visit",
            vars={"customer": Sequence(gen="sequence", start=1, format="c{}")},
            on=[
                On(path=path, key=customer, value="gold"),
                {"path": path, "key": "c2", "value": None, "when": "t > 5"},
            ],
        )(lambda task_id: {"customer_id": task_id})
    context.run(until=7)
    status = context.env.registry.get("Shop.variables.status").value
    assert status == {"c1": "gold", "c3": "gold"}


@pytest.mark.parametrize(
    "old,new,reason",
    [
        ("variables.status, key: c2", "variables.limit, key: c2", "holds no mapping, so an on: entry takes no key"),
        ("key: c2", "key: 17", "key is text or a generator that gives text, got 17"),
        ("key: c2", "key: [{gen: literal, value: c2}]", "key is text or a generator"),
        ("path: Shop.variables.status, key: c2, value: null", "deactivate: visits, key: c2", "key belongs to a path"),
        ("expr: customer}, value: gold", "expr: nobody}, value: gold", "nobody"),
    ],
)  # fmt: skip
def test_a_wrong_key_of_an_on_entry_is_refused_at_load(tmp_path, old, new, reason):
    assert old in ON_KEY
    with pytest.raises(ValueError, match=reason):
        blueprint(tmp_path, ON_KEY.replace(old, new, 1))


@pytest.mark.parametrize(
    "entry,reason",
    [
        ({"path": LIMIT, "value": 1, "key": "a"}, "holds no mapping, so an on: action"),
        ({"path": MODELS, "value": 1, "key": 17}, "key is text or a generator"),
        (
            {"path": MODELS, "value": 1, "key": [{"gen": "literal", "value": "a"}]},
            "key is text or a generator",
        ),
        ({"fire": {"signal": "go"}, "key": "a"}, "key belongs to a path"),
    ],
)
def test_a_wrong_key_of_a_builder_on_action_is_refused(entry, reason):
    context = shop()
    context.add_signal("go")
    with pytest.raises(ValueError, match=reason):
        context.task(name="visit", on=[entry])(lambda task_id: {})
        context.run(until=5)


def test_an_on_entry_that_reads_its_own_payload_says_what_to_do(tmp_path):
    text = ON_KEY.replace(
        "status, key: {gen: expr, expr: customer}",
        "status, key: {gen: expr, expr: payload.customer_id}",
    )
    with pytest.raises(
        ValueGenerationError, match="no field 'customer_id'.*a name in vars"
    ):
        blueprint(tmp_path, text).run(until=5)
