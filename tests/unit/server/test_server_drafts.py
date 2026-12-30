"""The tools with which an agent adds a simulation: `save_variant` and `create_pattern`."""

import threading
from typing import Any, Callable, get_args, get_origin

import pytest
import yaml

pytest.importorskip("nicegui")
pytest.importorskip("mcp.client", exc_type=ImportError)

from desflow.blueprint import models  # noqa: E402
from desflow.server import drafts  # noqa: E402
from desflow.server.app import create_app  # noqa: E402
from desflow.server.config import read_settings  # noqa: E402
from desflow.server.errors import Invalid  # noqa: E402
from desflow.values.models import GENERATORS  # noqa: E402

from server_agent import Agent  # noqa: E402
from server_caller import Caller, at_a_port  # noqa: E402

RATE = "Shop.arrival.orders.rate"
UNITS = "Shop.resources.packers.current_cap"
MODEL = """\
# Orders wait for a packer
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
resources:
  packers: {current_cap: 2, max_cap: 5}  # two on a normal day
services:
  packing: {dist: lognormal, mean: 80, std: 20}
arrivals:
  orders: {dist: exponential, rate: 0.02, spawn: pack}
tasks:
  pack:
    resource: packers
    service: packing
    payload: {event_type: packed}
run: {until: 2 h}
pattern:
  description: Orders wait for a packer.
  adjustable:
    Shop.arrival.orders.rate: {min: 0.001, max: 0.1}
    Shop.resources.packers.current_cap: {min: 1, max: 5, max_step: 1}
    Shop.service.packing.mean: {min: 10, max: 100}
"""


@pytest.fixture
def address(server_env):
    settings = read_settings({**server_env, "DESFLOW_MCP_CREATE": "true"})
    with at_a_port(create_app(settings)) as found:
        yield found


@pytest.fixture
def api(address):
    import httpx2

    with httpx2.Client(base_url=address) as web:
        yield Caller(web)


@pytest.fixture
def agent(address):
    return Agent(f"{address}/mcp")


def test_an_agent_adds_a_simulation_and_a_variant_of_it(api, agent):
    assert {"save_variant", "create_pattern"} < {tool.name for tool in agent.tools()}
    made = agent("create_pattern", name="shop", blueprint=MODEL)
    assert made["description"] == "Orders wait for a packer."
    assert "packers" in made["estimate"]
    # It can run at once, and the server has the text as the agent wrote it
    run = agent("run_pattern", name="shop")["run_id"]
    api.until(run, "finished")
    assert api("GET", "/sims/shop/files/main.yaml", 200).text == MODEL

    # `max_step` holds for a live change only
    changes = {UNITS: 4, RATE: 0.05}
    variant = agent(
        "save_variant", name="shop", new_name="shop-busy", overrides=changes
    )
    held = {one["path"]: one["value"] for one in variant["adjustable"]}
    assert (held[UNITS], held[RATE]) == (4, 0.05)
    text = api("GET", "/sims/shop-busy/files/main.yaml", 200).text
    assert text == MODEL.replace("current_cap: 2,", "current_cap: 4,").replace(
        "rate: 0.02", "rate: 0.05"
    )
    assert api("GET", "/sims/shop/files/main.yaml", 200).text == MODEL

    for name in ("shop", "shop-busy"):
        refusal = agent.refused("create_pattern", name=name, blueprint=MODEL)
        assert "already a simulation" in refusal
    api("DELETE", "/sims/shop-busy", 204)
    given = {"name": "shop", "new_name": "shop-busy", "overrides": changes}
    assert "already a simulation" in agent.refused("save_variant", **given)
    given["new_name"] = "Shop Busy"
    assert "not a simulation name" in agent.refused("save_variant", **given)
    given.update(new_name="other", overrides={UNITS: 6})
    assert "from 1 to 5, not 6" in agent.refused("save_variant", **given)
    given.update(overrides={"Shop.service.packing.std": 5})
    assert "cannot be changed" in agent.refused("save_variant", **given)
    given.update(overrides={RATE: 10**400})
    assert "takes a number" in agent.refused("save_variant", **given)
    given.update(overrides={UNITS: 1.5})
    assert "whole number" in agent.refused("save_variant", **given)
    assert [one["name"] for one in agent("search_patterns")] == ["shop"]


def test_a_blueprint_with_mistakes_is_not_added(api, agent):
    text = MODEL.replace("dist: lognormal", "dist: lognorm").replace(
        "resource: packers", "resorce: packers"
    )
    refusal = agent.refused("create_pattern", name="shop", blueprint=text)
    assert "main.yaml:6" in refusal and "main.yaml:11" in refusal
    text = MODEL.replace("tasks:", "? [a]\n: 1\ntasks:")
    assert "line 9: a key is a name" in agent.refused(
        "create_pattern", name="s", blueprint=text
    )
    text = MODEL.replace("resource: packers", "resource: packer")
    assert "packer" in agent.refused("create_pattern", name="shop", blueprint=text)
    # Neither gives an object of the program, whose attributes lead to the variables of
    # the server
    fake = "{gen: fake, method: get_formatter, args: [parse]}"
    inside = "{gen: format, template: '%s', names: {g: {gen: now}}}"
    for value, message in (
        (fake, "Faker has no method 'get_formatter'"),
        (inside % "{g.__class__}", "reads no name that starts with _"),
        (inside % "{g:{g.real.__class__}}", "reads no name that starts with _"),
        (inside % "{g[__doc__]}", "reads no name that starts with _"),
    ):
        text = MODEL.replace(
            "packed}", "packed, got: {gen: add, args: [%s, 1]}}" % value
        )
        refusal = agent.refused("create_pattern", name="shop", blueprint=text)
        assert message in refusal
    assert api("GET", "/sims", 200).json()["sims"] == []
    # The name is still free
    agent("create_pattern", name="shop", blueprint=MODEL)


def test_two_agents_cannot_add_one_name(api, agent):
    answers = []

    def add():
        answers.append(agent.answer("create_pattern", name="shop", blueprint=MODEL))

    threads = [threading.Thread(target=add) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(one.is_error for one in answers) == [False, True]


def test_a_variant_keeps_the_other_files_and_needs_a_yaml_model(api, agent):
    text = MODEL.replace(
        "  packing: {dist: lognormal, mean: 80, std: 20}",
        "  packing: !include packing.yaml",
    )
    fitted = b"dist: lognormal\nmean: 80\nstd: 20\n"
    api.upload("shop", {"main.yaml": text.encode(), "packing.yaml": fitted})
    given = {"name": "shop", "new_name": "slow"}
    mean = {"Shop.service.packing.mean": 90}
    refusal = agent.refused("save_variant", overrides=mean, **given)
    assert "does not write a plain number" in refusal and "packing.mean" in refusal
    agent("save_variant", overrides={UNITS: 3}, **given)
    found = api("GET", "/sims/slow/files/packing.yaml", 200)
    assert found.text == fitted.decode()

    code = "from pathlib import Path\nfrom desflow import SimulationContext\n"
    code += 'app = SimulationContext.from_yaml(Path(__file__).parent / "shop.yaml")\n'
    files = {"main.py": code.encode(), "shop.yaml": MODEL.encode()}
    api.upload("python", files)
    given.update(name="python", new_name="other")
    refusal = agent.refused("save_variant", overrides={UNITS: 3}, **given)
    assert "written in Python" in refusal


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("run:", "egress: [{type: console}]\nrun:", "line 14: egress is not allowed"),
        ("run:", "processes: []\nrun:", "processes is not allowed"),
        ("until: 2 h", "until: 2 h, before: [a.b]", "run: before is not allowed"),
        ("factor: 0", "factor: 0, environment: a.B", "environment is not allowed"),
        ("max_cap: 5", "max_cap: 5, type: a.B", "resources.packers: type is not"),
        ("spawn: pack", "replay: {path: /etc/passwd}, spawn: pack", "replay is not"),
        ("mean: 80", "mean: !python os.getpid", "line 6: the tag !python is not"),
        ("{dist: lognormal, mean: 80, std: 20}", "!include /etc/passwd", "!include"),
        ("mean: 80", "mean: !!python/name:os.system 1", "!!python/name:os.system"),
        ("packed}", "'${HOME}'}", "line 13: ${ is not allowed"),
        ("packed}", "{gen: row, file: /etc/passwd}}", "gen: row is not allowed"),
        ("packed}", "{gen: call, function: os.getpid}}", "gen: call is not allowed"),
        ("packed}", "&a {b: 1}, c: *a}", "used again by an alias"),
        ("    resource: packers", "    <<: {decide: {}}", "a merge key is not allowed"),
        ("    resource: packers", "    decide: {from: a}", "pack: decide is not"),
        ("tasks:", "tasks: [", "expected ',' or ']'"),
        (MODEL, "", "a mapping of sections"),
        (MODEL, "[" * 5000, "too many levels"),
        (MODEL, "a" * (drafts.LARGEST + 1), "at most 200,000"),
    ],
)
def test_what_an_agent_may_not_write(old, new, message):
    drafts.check_draft(MODEL)
    assert MODEL.count(old) == 1
    with pytest.raises(Invalid) as refused:
        drafts.check_draft(MODEL.replace(old, new))
    assert message in str(refused.value)


def test_every_refusal_comes_at_once():
    text = MODEL.replace("mean: 80", "mean: !python a.b") + "egress: []\ningress: []\n"
    with pytest.raises(Invalid) as refused:
        drafts.check_draft(text)
    lines = str(refused.value).splitlines()
    assert [line.partition(":")[0] for line in lines] == [
        "line 6",
        "line 21",
        "line 22",
    ]
    with pytest.raises(Invalid) as refused:
        drafts.check_draft("a: [" + "!x 1," * 1000 + "]")
    lines = str(refused.value).splitlines()
    assert len(lines) == 21 and lines[-1] == "and 980 more"


# What each model has that an agent may not write. A new key has to be put in one of the
# two lists, so no key that names code, an address or a file is allowed by oversight
REFUSED = {
    "simulation": (models.Simulation, {"environment"}),
    "run": (models.Run, {"before"}),
    "resources": (models.Resource, {"type"}),
    "containers": (models.Container, {"type"}),
    "stores": (models.Store, {"type"}),
    "arrivals": (models.Arrival, {"replay", "stream"}),
    "tasks": (models.Task, {"decide"}),
}


def test_every_key_is_allowed_or_refused():
    allowed = {**drafts._SECTION_KEYS, **drafts._ENTRY_KEYS}
    assert set(models.Blueprint.model_fields) - set(allowed) == {
        *("telemetry", "processes", "start_state", "decisions", "ingress", "egress"),
        *("batching", "stats", "tests"),
    }
    assert {name for name, keys in allowed.items() if keys is not None} == set(REFUSED)
    for name, (model, refused) in REFUSED.items():
        assert drafts._MODELS[name] is model
        keys = drafts.keys_of(model)
        assert keys - set(allowed[name].split()) == refused, name
        assert set(allowed[name].split()) <= keys, name


def holds_code(hint):
    if hint is Callable or get_origin(hint) in (
        type,
        Callable,
        get_origin(Callable[..., Any]),
    ):
        return True
    return any(holds_code(part) for part in get_args(hint))


def test_every_generator_that_reads_a_file_or_calls_code_is_refused():
    found = {
        name
        for name, model in GENERATORS.items()
        for key, field in model.model_fields.items()
        if key in ("file", "dsn", "url", "query") or holds_code(field.annotation)
    }
    assert found == set(drafts._REFUSED_GENERATORS)


VALUES = """\
simulation: {sim_id: My.Shop, factor: 0}
resources:
  a.b: {current_cap: 2, max_cap: 5}
  a:
    current_cap: 3 # three
    units: {ana: {speed: 1.5, on_duty: yes}}
    breakdown:
      time_to_failure: {dist: constant, value: 60}
      repair: {dist: constant, value: 10 min}
arrivals:
  "x y": &x {dist: exponential, rate: 1_000}
  z: *x
services:
  é: {dist: constant, value: "7"}
  m: {dist: exponential, mean: 5}
  n: {dist: exponential, rate: &r 5}
variables: {n: 1, deep: {n: 2}, limit: !!int 3}
incidents:
  slow: {targets: [a], active: true}
"""


@pytest.mark.parametrize(
    ("path", "value", "old", "new"),
    [
        ("resources.a.b.current_cap", 4, "current_cap: 2", "current_cap: 4"),
        ("resources.a.current_cap", 4, "3 # three", "4 # three"),
        ("resources.a.units.ana.speed", 2.0, "speed: 1.5", "speed: 2.0"),
        ("resources.a.units.ana.on_duty", False, "yes", "false"),
        ("breakdown.a.time_to_failure.value", 1e16, "value: 60", "value: 1.0e+16"),
        ("variables.n", 2.5e-7, "{n: 1", "{n: 2.5e-07"),
        ("incidents.slow.active", False, "active: true", "active: false"),
        ("resources.a.b.max_cap", None, "max_cap: 5", "max_cap: null"),
        ("breakdown.a.repair.value", 5, None, None),
        ("arrival.x y.rate", 5, None, None),
        ("service.é.value", 5, None, None),
        ("service.m.rate", 5, None, None),
        ("service.n.rate", 5, None, None),
        ("variables.limit", 5, None, None),
        ("variables.deep", 5, None, None),
        ("resources.a.queue_limit", 5, None, None),
        ("faults.sink.drop.rate", 0.5, None, None),
    ],
)
def test_a_value_is_replaced_where_the_file_writes_it(path, value, old, new):
    path = f"My.Shop.{path}"
    if old is None:
        with pytest.raises(Invalid) as refused:
            drafts.with_values(VALUES, "My.Shop", {path: value})
        assert path in str(refused.value)
        return
    assert VALUES.count(old) == 1
    changed = drafts.with_values(VALUES, "My.Shop", {path: value})
    assert changed == VALUES.replace(old, new)
    assert yaml.safe_load(f"[{new.split(': ')[-1].split(' #')[0]}]") == [value]


def test_the_tools_are_off_until_a_setting_turns_them_on():
    assert read_settings({}).mcp_create is False
    assert read_settings({"DESFLOW_MCP_CREATE": "true"}).mcp_create is True
