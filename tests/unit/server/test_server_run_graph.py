"""The graph of a run, and what the lists say about versions and runs."""

import pytest

from desflow.server import run_graph, schemas

from server_caller import CAPACITY, Caller


def node(graph, node_id):
    return next(one for one in graph["nodes"] if one["id"] == node_id)


def readings(part):
    return {one["label"]: one["value"] for one in part["readings"]}


def test_the_graph_of_a_run_has_its_values_readings_and_states(api, packers):
    api.upload("packers", packers)
    kept = api.start("packers", until=20000, seed=1)
    changed = api.start("packers", until=20000, seed=1, params={CAPACITY: 2})
    api.until(kept, "finished")
    api.until(changed, "finished")

    graph = api("GET", f"/runs/{kept}/graph", 200).json()
    assert (graph["active"], graph["sim_ts"]) == (False, 20000)
    packers = node(graph, "resource:packers")
    assert packers["state"] in ("overloaded", "queue growing")
    used, waiting = packers["results"]
    assert used["estimate"] == pytest.approx(120, rel=1e-3) and used["measured"] > 85
    assert waiting["estimate"] is None  # an overloaded queue has no mean
    assert packers["members"] == [] and readings(packers)["Units"] == 3
    done = readings(node(graph, "exit"))["Finished"]
    assert done == readings(node(graph, "arrival:orders"))["Finished"] > 0
    numbers = {one["label"]: one for one in graph["numbers"]}
    assert numbers["Finished"]["value"] == done
    assert numbers["In the system"]["note"] == "at the end"
    assert numbers["Busiest resource"]["node"] == "resource:packers"

    # The estimate was made for other values than this run had
    packers = node(api("GET", f"/runs/{changed}/graph", 200).json(), "resource:packers")
    assert [one["estimate"] for one in packers["results"]] == [None, None]
    values = {one["path"]: one["value"] for one in packers["parameters"]}
    assert values[CAPACITY] == 2


def test_the_graph_of_a_run_is_there_before_it_starts(serving, packers):
    with serving(DESFLOW_MAX_RUNS="1") as client:
        api = Caller(client)
        api.upload("packers", packers)
        first = api.start("packers", until=1_000_000, factor=0.1)
        second = api.start("packers")
        health = api("GET", "/health").json()
        assert (health["queued_runs"], health["max_runs"]) == (1, 1)
        graph = api("GET", f"/runs/{second}/graph", 200).json()
        assert graph["active"] and graph["sim_ts"] is None and graph["numbers"] == []
        packers = node(graph, "resource:packers")
        assert packers["readings"] == [] and packers["state"] is None
        api("PATCH", f"/runs/{first}/params", json={"params": {CAPACITY: 2}})
        found = api.wait(
            lambda: node(
                api("GET", f"/runs/{first}/graph", 200).json(), "resource:packers"
            ),
            lambda one: readings(one).get("Units") == 2,
        )
        assert found["parameters"][0]["value"] == 2
        listed = api("GET", "/runs?status=active", 200).json()
        busiest = [run["busiest"] and run["busiest"]["name"] for run in listed]
        assert busiest == [None, "packers"]


EXPLAINED = {
    "graph": {
        "nodes": [
            {
                "id": "resource:desk",
                "kind": "resource",
                "label": "desk",
                "opaque": False,
            }
        ],
        "edges": [],
    },
    "resources": [],
}


def graph_of(telemetry, active=True):
    """The one node of a model whose readings are given, each a list of values."""
    history = {
        f"S.stats.resources.{name}": {"points": [[i, v] for i, v in enumerate(values)]}
        for name, values in telemetry.items()
    }
    version = {"sim_id": "S", "explain": EXPLAINED}
    run = run_graph.Run(version, [], history, {}, 10.0, active, False)
    return run_graph.build(run).nodes[0]


def test_a_family_is_one_node_with_its_members():
    desk = graph_of(
        {
            "desk[0].capacity": [1],
            "desk[0].queue_length": [2],
            "desk[0].utilization_avg": [100],
            "desk[1].capacity": [3],
            "desk[1].queue_length": [1],
            "desk[1].utilization_avg": [20],
        }
    )
    assert [one.name for one in desk.members] == ["desk[0]", "desk[1]"]
    together = {one.label: one.value for one in desk.readings}
    assert together == {"Units": 4, "Waiting": 3, "Mean utilisation": 40}


@pytest.mark.parametrize(
    "telemetry, state",
    [
        ({"desk.utilization_avg": [50]}, "ok"),
        ({"desk.utilization_avg": [90]}, "busy"),
        ({"desk.utilization_avg": [99.9]}, "overloaded"),
        ({"desk.queue_length": [2 * i for i in range(12)]}, "queue growing"),
        ({"desk.queue_length": [9, 0, 7] * 4}, "ok"),
        ({"desk.utilization_avg": [99.9], "desk.down": [1]}, "down"),
        ({"desk[0].down": [1], "desk[1].down": [0]}, "ok"),
    ],
)
def test_the_state_of_a_resource(telemetry, state):
    assert graph_of(telemetry).state == state


def test_versions_have_numbers_and_a_known_one_is_recognised(api, packers):
    api.upload("packers", packers)
    api.upload("packers", {**packers, "notes.py": b"# new"})
    files = [("files", ("main.yaml", packers["main.yaml"]))]
    back = api("PUT", "/sims/packers", 202, files=files).json()
    assert (back["version_number"], back["known"]) == (1, True)
    found = api("GET", "/sims/packers", 200).json()
    assert [(v["number"], v["is_current"]) for v in found["versions"]] == [
        (2, False),
        (1, True),
    ]
    assert found["version_number"] == 1


def test_a_simulation_has_its_newest_runs(api, packers):
    api.upload("packers", packers)
    for _ in range(2):
        api.until(api.start("packers", until=10), "finished")
    (sim,) = api("GET", "/sims", 200).json()["sims"]
    assert [(run["number"], run["status"]) for run in sim["recent_runs"]] == [
        (2, "finished"),
        (1, "finished"),
    ]


def test_runs_are_found_by_several_statuses_and_by_their_end(api, packers):
    api.upload("packers", packers)
    strict = packers["main.yaml"].replace(b"strict: false", b"strict: true")
    api.upload("strict", {"main.yaml": strict})
    good = api.start("packers", until=10)
    api.until(good, "finished")
    bad = api.start("strict", until=1e9, factor=1e-7)
    ended = api.until(bad, "failed")
    assert ended["error_line"].startswith("RuntimeError: Simulation too slow")

    def ids(query):
        return [run["run_id"] for run in api("GET", f"/runs?{query}", 200).json()]

    assert ids("status=failed,lost") == [bad]
    assert ids("status=failed,finished") == [bad, good]
    assert ids("ended_after=2000-01-01T00:00:00Z") == [bad, good]
    assert ids("ended_after=2100-01-01T00:00:00Z") == []
    api("GET", "/runs?ended_after=2000-01-01T00:00:00", 422)


def test_the_example_is_added_once(api):
    added = api("POST", "/sims/examples/packers", 202).json()
    assert added["name"] == "packers"
    api.wait(
        lambda: api("GET", "/sims/packers", 200).json(),
        lambda sim: sim["parse_status"] == "ok",
    )
    api("POST", "/sims/examples/packers", 409)


def test_every_schema_of_the_graph_can_be_read_back():
    graph = run_graph.build(
        run_graph.Run(
            {"sim_id": "S", "explain": EXPLAINED}, [], {}, {}, None, True, True
        )
    )
    assert schemas.RunGraph.model_validate_json(graph.model_dump_json()) == graph
