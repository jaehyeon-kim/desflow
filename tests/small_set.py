"""The small set of models that the tests repeated over every model run by default.

A test marked `every_model` takes one case for each model of the regression capture
(`CASES` of tests/unit/test_second_run.py) or for each known case, about 11,000 cases in
all. Without `--every-model`, tests/conftest.py keeps only the cases of the models that
tests/small_set.yaml lists, so a new example or snippet adds no case to the normal suite.
CI also runs every case, once for each pull request (scripts/ci_plan.py).

The listed models together use every blueprint key, and every value of the keys in
`VALUED`, that any model of the repository uses. tests/unit/test_small_set.py fails when
a new model uses one that the set lacks. This writes the list again:

    uv run --all-extras python -m tests.small_set
"""

import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set

import yaml

ROOT = Path(__file__).resolve().parents[1]
FILE = ROOT / "tests" / "small_set.yaml"
SCHEMA = ROOT / "src" / "desflow" / "blueprint" / "blueprint.schema.json"
# Keys whose value chooses what the engine does
VALUED = {"dist", "gen", "type", "policy", "kind", "mode", "order", "discipline"}


class _Loader(yaml.SafeLoader):
    """A safe loader that reads a tag such as `!python` as text."""


_Loader.add_multi_constructor("!", lambda loader, suffix, node: f"!{suffix}")


def small_set() -> Dict[str, List[str]]:
    """The listed names: `models` by their name in the capture, and `known_cases`."""
    return yaml.safe_load(FILE.read_text("utf-8"))


def _schema_keys() -> Set[str]:
    schema = json.loads(SCHEMA.read_text("utf-8"))
    parts = [schema, *schema["$defs"].values()]
    return {key for part in parts for key in part.get("properties", {})}


def _collect(node: Any, keys: Set[str], found: Set[str]) -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            if key in keys:
                found.add(key)
                if key in VALUED and isinstance(value, str):
                    found.add(f"{key}: {value}")
            _collect(value, keys, found)
    elif isinstance(node, list):
        for value in node:
            _collect(value, keys, found)


def features(paths: Dict[str, Path]) -> Dict[str, Set[str]]:
    """The blueprint keys and the values of `VALUED` that each file uses."""
    keys = _schema_keys()
    used: Dict[str, Set[str]] = {}
    for name, path in paths.items():
        used[name] = set()
        for document in yaml.load_all(path.read_text("utf-8"), Loader=_Loader):
            _collect(document, keys, used[name])
    return used


def model_paths(cases: Iterable[Any]) -> Dict[str, Path]:
    """The YAML file of each case that has one; a Builder case has none."""
    paths = {}
    for name, make, *_ in cases:
        path = getattr(make, "args", (None,))[0]
        if path is not None and str(path).endswith(".yaml"):
            paths[name] = Path(path)
    return paths


def cover(used: Dict[str, Set[str]], times: Dict[str, float]) -> List[str]:
    """Models that together use everything in `used`, the quick ones first."""
    left = set().union(*used.values())
    chosen = []
    while left:
        best = max(
            sorted(used), key=lambda n: len(used[n] & left) / (0.5 + times.get(n, 0.5))
        )
        chosen.append(best)
        left -= used[best]
    # A model whose features the later ones also hold is not needed
    for name in list(chosen):
        others = set().union(*(used[n] for n in chosen if n != name))
        if used[name] <= others:
            chosen.remove(name)
    return sorted(chosen)


def model_of(callspec: Any) -> Optional[str]:
    """The model or the known case that a collected test runs, or None for a test
    without one."""
    params = {} if callspec is None else callspec.params
    if "name" in params:
        return params["name"]
    case = params.get("case")
    return case[0] if isinstance(case, tuple) else case


def _write() -> None:
    from tests.known_cases import test_known_cases as known
    from tests.unit import test_second_run as second_run

    recorded = json.loads((ROOT / "tests" / "durations.json").read_text())
    second = "test_a_second_run_gives_what_a_fresh_context_gives["
    forms = "test_case_runs_in_three_forms_and_gives_its_original_result["

    def times(test: str) -> Dict[str, float]:
        return {
            node.split(test, 1)[1][:-1]: seconds
            for node, seconds in recorded.items()
            if test in node
        }

    used = features(model_paths(second_run.CASES))
    models = cover(used, times(second))
    # Each Builder model is the twin of a YAML model, so its twin's features are its own
    builders = {
        name: used[twin]
        for name, *_ in second_run.CASES
        if name.endswith(":builder")
        and "simpy/" not in name
        and (twin := name.replace(":builder", ":yaml")) in used
    }
    folders = {case: folder for folder, case in known.OWN.items()}
    cases = {
        case: path
        for case in known.CASES
        if (path := known.FOLDER / folders[case] / "model.yaml").is_file()
    }
    listed = {
        "models": sorted([*models, *cover(builders, times(second))]),
        "known_cases": cover(features(cases), times(forms)),
    }
    text = "# Written by `python -m tests.small_set`; tests/small_set.py explains it\n"
    FILE.write_text(text + yaml.safe_dump(listed, sort_keys=False), "utf-8")
    print({key: len(names) for key, names in listed.items()})


if __name__ == "__main__":
    _write()
