"""The small set of models covers what every model of the repository uses."""

import json

from tests import small_set
from tests.known_cases import test_known_cases as known
from tests.unit import test_second_run as second_run

AGAIN = "run `uv run --all-extras python -m tests.small_set` and commit its file"


def test_the_small_set_uses_every_key_that_a_model_of_the_repository_uses():
    used = small_set.features(small_set.model_paths(second_run.CASES))
    listed = small_set.small_set()["models"]
    held = set().union(*(used.get(name, set()) for name in listed))
    lacking = {feature: name for name in used for feature in sorted(used[name] - held)}
    assert lacking == {}, AGAIN


def test_the_small_set_names_only_models_and_known_cases_that_exist():
    listed = small_set.small_set()
    assert set(listed["models"]) <= {case[0] for case in second_run.CASES}, AGAIN
    assert set(listed["known_cases"]) <= set(known.CASES), AGAIN


def test_the_cover_holds_every_feature_with_no_model_to_spare():
    used = {"a": {"x"}, "b": {"x", "y"}, "c": {"z"}, "d": {"y"}}
    assert small_set.cover(used, {}) == ["b", "c"]
    # A slow model is left out when quick ones hold the same
    assert small_set.cover(used, {"b": 60.0}) == ["a", "c", "d"]


def test_the_keys_and_the_values_that_choose_behaviour_are_features(tmp_path):
    path = tmp_path / "model.yaml"
    path.write_text("arrivals: {orders: {dist: normal, mean: 3}}\n")
    found = small_set.features({"m": path})["m"]
    assert {"arrivals", "dist", "dist: normal", "mean"} <= found
    assert "orders" not in found
    assert json.loads(small_set.SCHEMA.read_text("utf-8"))["properties"]
