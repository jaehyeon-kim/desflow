"""The names in words of parameters and readings, and the graph's node of each."""

import pytest
import sqlalchemy as sa

from desflow.analysis.models import run_once
from desflow.core.statistics import STAT_LEVELS
from desflow.models.distributions import get_distribution
from desflow.server import db, readings
from desflow.server.child.hosted import inspect_model
from server_caller import CAPACITY, Caller
from server_databases import execute

MIXED = """\
simulation: {sim_id: Shop.one, factor: 0, random_seed: 1}
variables: {limits.low: 5}
resources:
  belt: {family: true, current_cap: 1}
  desk:
    current_cap: 1
    max_cap: 3
    breakdown: {time_to_failure: {dist: exponential, rate: 0.01}, repair: {dist: gamma, shape: 2, scale: 3}}
stores: {shelf: {max_cap: 10}}
containers: {tank: {max_cap: 50, level: 5}}
services: {packing: {dist: lognormal, mean: 2, std: 1}, spare: {dist: constant, value: 1}}
arrivals:
  orders: {dist: exponential, rate: 0.2, spawn: pack, attributes: {n: {gen: one_of, choices: [0, 1]}}}
tasks:
  pack: {payload: {}, service: packing, resource: desk, put: {store: shelf}, next: check}
  check: {payload: {}, service: packing, resource: {of: belt, key: attr.n}, next: fill}
  fill: {payload: {}, put: {container: tank, amount: 1}}
"""


@pytest.fixture(scope="module")
def mixed(tmp_path_factory):
    folder = tmp_path_factory.mktemp("mixed")
    (folder / "main.yaml").write_text(MIXED)
    return folder, inspect_model(str(folder), "main.yaml")


def _named(found, path):
    return readings.parameter(path, found["sim_id"], found["explain"])


def test_every_built_in_statistic_has_words():
    named = {name for kind in readings.READINGS.values() for name in kind}
    assert named == set(STAT_LEVELS)


@pytest.mark.parametrize(
    "family",
    "exponential normal lognormal truncated_normal poisson geometric constant uniform "
    "triangular gamma weibull".split(),
)
def test_every_parameter_of_a_distribution_has_words(family):
    for kind in ("arrival.a", "service.s", "breakdown.r.repair"):
        for name in get_distribution(family).live:
            named = readings.parameter(f"S.{kind}.{name}", "S", None)
            assert named.description and named.label != name


def test_parameters_are_named_with_their_nodes(mixed):
    _, found = mixed
    named = {one["path"]: _named(found, one["path"]) for one in found["registry_paths"]}
    ids = {node["id"] for node in found["explain"]["graph"]["nodes"]}
    assert all(one.label and one.description for one in named.values())
    assert all(set(one.nodes) <= ids for one in named.values())

    def of(path):
        return named[f"Shop.one.{path}"]

    assert of("resources.desk.current_cap")[:2] == ("Units", "units")
    assert of("resources.desk.current_cap").nodes == ["resource:desk"]
    assert of("arrival.orders.rate")[:2] == ("Rate", "per second")
    assert of("arrival.orders.rate").nodes == ["arrival:orders"]
    assert of("service.packing.mean")[:2] == ("Mean service time", "s")
    assert of("service.packing.mean").nodes == ["task:pack", "task:check"]
    assert of("service.spare.value").nodes == []
    assert of("breakdown.desk.repair.shape").label == "Shape of the repair"
    assert of("breakdown.desk.repair.shape").nodes == ["resource:desk"]
    assert of("containers.tank.level").nodes == ["container:tank"]
    assert of("variables.limits.low")[:2] == ("limits.low", "")


def test_readings_of_a_run_are_named_with_their_nodes(mixed):
    folder, found = mixed
    run = run_once(folder / "main.yaml", seed=1, until=500, stats="all")
    named = {
        path: readings.reading(path, found["sim_id"], found["explain"])
        for path in run.readings
    }
    assert len(named) > 40
    assert [path for path, one in named.items() if one is None or not one.nodes] == []
    head = "Shop.one.stats"
    assert named[f"{head}.resources.belt[1].queue_length"].nodes == ["resource:belt"]
    assert named[f"{head}.flows.orders.finished"].nodes == ["arrival:orders"]
    assert named[f"{head}.tasks.pack.wait_mean"][:2] == ("Mean wait", "s")
    for own in ("Shop.one.temperature", "Shop.one.stats.other.x.y", "queue_length"):
        assert readings.reading(own, found["sim_id"], found["explain"]) is None


def test_the_api_names_parameters_and_readings(api, packers):
    found = api.upload("packers", packers)
    paths = {entry["path"]: entry for entry in found["registry_paths"]}
    assert paths[CAPACITY]["label"] == "Units"
    assert paths[CAPACITY]["nodes"] == ["resource:packers"]
    run = api.start("packers", until=600)
    api.until(run, "finished")
    series = api("GET", f"/runs/{run}/telemetry", 200).json()["series"]
    one = series["Shop.stats.resources.packers.utilization_avg"]
    assert (one["label"], one["unit"]) == ("Mean utilisation", "%")
    assert one["node"] == "resource:packers"


@pytest.mark.parametrize("works", [True, False], ids=["read again", "cannot be read"])
def test_a_graph_of_an_earlier_server_gets_its_services(
    serving, database_url, packers, works, caplog
):
    """A version stored by 1.5.0 is read again when the server starts, and keeps its
    old graph when that fails."""

    def service(api):
        graph = api("GET", "/sims/packers/graph", 200).json()["graph"]
        return {n["id"]: n.get("service") for n in graph["nodes"]}["task:order"]

    with serving() as client:
        caller = Caller(client)
        caller.upload("packers", packers)
        assert service(caller) == "pack"
    ((explain, entry),) = execute(
        database_url, sa.select(db.versions.c.explain, db.versions.c.entry_file)
    )
    for node in explain["graph"]["nodes"]:
        del node["service"]
    stored = {"explain": explain, "entry_file": entry if works else "main.py"}
    execute(database_url, sa.update(db.versions).values(stored))
    with serving() as client:
        caller = Caller(client)
        if works:
            caller.wait(lambda: service(caller), lambda found: found == "pack")
        else:
            caller.wait(lambda: caplog.text, lambda text: "for its graph" in text)
            assert service(caller) is None
            found = caller("GET", "/sims/packers", 200).json()
            assert found["parse_status"] == "ok"
