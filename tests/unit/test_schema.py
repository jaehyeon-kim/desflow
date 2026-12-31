"""The blueprint JSON Schema agrees with the models and with every blueprint file.

`scripts/gen_schema.py` writes `src/desflow/blueprint/blueprint.schema.json` from the
Pydantic models. These tests check that the committed file is current, that every
blueprint in the repository passes it, that a misspelt key is refused at every level,
and that the forms the models accept before validating are all in the schema.
"""

import datetime
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, Optional, get_args

import pytest
import yaml
from jsonschema import Draft202012Validator

from desflow.blueprint import models
from desflow.blueprint.build import _file_location
from desflow.blueprint.loader import (
    BlueprintLoader,
    _keep_on_keys,
    _keep_generator_keys,
    substitute,
)
from desflow.blueprint.schema import schema_text

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = json.loads(schema_text())

# Files in the blueprint folders that are not blueprints: experiment files, fitted
# settings that a blueprint includes, and the settings `desflow fit` writes.
NOT_BLUEPRINTS = {
    "tests/known_cases/index.yaml",
    "tests/known_cases/dx_22/catalogs/rest.yaml",
    "tests/known_cases/dx_22/catalogs/sqlite.yaml",
    "examples/yaml/experiment.yaml",
    "examples/yaml/packing_fit.yaml",
    "docs/snippets/yaml/parameter_sweeps_experiment.yaml",
    "docs/snippets/yaml/comparing_designs_experiment.yaml",
    "docs/snippets/yaml/checking_a_model_experiment.yaml",
    "docs/snippets/yaml/complete_model_experiment.yaml",
    "docs/snippets/yaml/calibration_experiment.yaml",
    "docs/snippets/yaml/precision_experiment.yaml",
    "docs/snippets/yaml/search_experiment.yaml",
    "docs/snippets/yaml/staffing_experiment.yaml",
    "docs/snippets/yaml/review_policy_experiment.yaml",
    "docs/snippets/yaml/uncertain_inputs_experiment.yaml",
    "docs/snippets/yaml/monday_packers_experiment.yaml",
    "docs/snippets/yaml/packing_times_experiment.yaml",
    "docs/snippets/yaml/fitted/packing.yaml",
    "docs/snippets/yaml/fitted/packing_gamma.yaml",
    "docs/snippets/yaml/fitted/packing_times.yaml",
    "docs/snippets/yaml/fitted/complete_orders.yaml",
    "docs/snippets/yaml/fitted/complete_picking.yaml",
    "docs/snippets/yaml/fitted/complete_packing.yaml",
    "docs/snippets/yaml/cloud_storage_stores/azure.yaml",
    "docs/snippets/yaml/cloud_storage_stores/gcs.yaml",
    "docs/snippets/yaml/cloud_storage_stores/local.yaml",
    "docs/snippets/yaml/cloud_storage_stores/s3.yaml",
    "docs/snippets/yaml/iceberg_tables_catalogs/glue.yaml",
    "docs/snippets/yaml/iceberg_tables_catalogs/postgres.yaml",
    "docs/snippets/yaml/iceberg_tables_catalogs/rest.yaml",
    "docs/snippets/yaml/iceberg_tables_catalogs/sqlite.yaml",
    "docs/snippets/yaml/test_a_model_tests.yaml",
}
FOLDERS = (
    "examples/yaml",
    "examples/gallery",
    "tests/conformance/blueprints",
    "tests/conformance/yaml_only",
    "tests/known_cases",
    "docs/snippets/yaml",
    "docs/snippets/generate-data",
)


def _generator():
    spec = importlib.util.spec_from_file_location(
        "gen_schema", ROOT / "scripts" / "gen_schema.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["gen_schema"] = module
    spec.loader.exec_module(module)
    return module


class _TextLoader(BlueprintLoader):
    """Reads a file as it is written: `!python` stays its reference text and `${VAR}`
    stays in place, so the schema sees what the author typed."""


def _python_text(loader, node):
    return loader.construct_scalar(node)


def _plain_str(loader, node):
    return loader.construct_scalar(node)


def _include(loader, node):
    extra: Dict[str, Any] = {}
    if isinstance(node, yaml.MappingNode):
        extra = dict(loader.construct_mapping(node, deep=True))
        name = extra.pop("file")
    else:
        # The path is substituted, as the loader does, so the file can be read
        name = substitute(loader.construct_scalar(node))
    return {
        **_read(
            Path(loader.name).parent / name, getattr(loader, "includes", {}).get(node)
        ),
        **extra,
    }


_TextLoader.add_constructor("!python", _python_text)
_TextLoader.add_constructor("tag:yaml.org,2002:str", _plain_str)
_TextLoader.add_constructor("!include", _include)


def _read(path: Path, at: Optional[str] = None) -> Dict[str, Any]:
    loader = _TextLoader(path.read_text(encoding="utf-8"))
    loader.name = str(path)
    try:
        node = loader.get_single_node()
        assert node is not None
        includes: Dict[Any, str] = {}
        _keep_on_keys(node, includes, at)
        _keep_generator_keys(node)
        setattr(loader, "includes", includes)
        return loader.construct_document(node)
    finally:
        loader.dispose()


def _plain(value: Any) -> Any:
    """JSON-compatible: an unquoted YAML timestamp becomes the ISO text it was."""
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    return value


def _files() -> Iterator[Path]:
    for folder in FOLDERS:
        yield from sorted((ROOT / folder).rglob("*.yaml"))


def _relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def test_committed_schema_is_current():
    assert _generator().text() == schema_text(), (
        "The committed schema is out of date; run `uv run python scripts/gen_schema.py`"
    )


def test_every_blueprint_matches_the_schema():
    validator = Draft202012Validator(SCHEMA)
    blueprints = 0
    for path in _files():
        data = _plain(_read(path))
        listed = _relative(path) in NOT_BLUEPRINTS
        assert ("simulation" in data) != listed, (
            f"{_relative(path)}: a file with a simulation key is a blueprint, and "
            f"one without is listed in NOT_BLUEPRINTS"
        )
        if listed:
            continue
        # A fitted file is read as part of the blueprint that includes it
        errors = sorted(validator.iter_errors(data), key=lambda e: list(e.path))
        assert not errors, (
            f"{_relative(path)}: {'/'.join(map(str, errors[0].path))}: "
            f"{errors[0].message[:200]}"
        )
        blueprints += 1
    assert blueprints > 100


def _nodes(value: Any, path: tuple = ()) -> Iterator[tuple]:
    """Every mapping in a document, with its path."""
    if isinstance(value, dict):
        yield path, value
        for key, item in value.items():
            yield from _nodes(item, (*path, key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _nodes(item, (*path, index))


def _walk(error) -> Iterator[Any]:
    yield error
    for inner in error.context or ():
        yield from _walk(inner)


def _at(data: Any, path: tuple) -> Any:
    for step in path:
        data = data[step]
    return data


def _untagged(loc: Any) -> tuple:
    """A model error's location without the names pydantic adds for the members of a
    union, such as `list[RunSegment]` or `SegmentEvery` for `run.segments`, and the
    tags of a value (`<gen>`, `<map>` and the kind after `<gen>`)."""
    return tuple(
        step
        for step in _file_location(tuple(loc))
        if not (isinstance(step, str) and ("[" in step or step in UNION_MEMBERS))
    )


UNION_MEMBERS = {"SegmentEvery", "TimeoutAfter", "OpenPlace"} | {
    member.__name__ for member in get_args(models.WaitBranch)
}


def _model_errors(data: Any) -> set:
    """What the models report for `data`, as (type, location) pairs."""
    try:
        models.Blueprint.model_validate(data)
    except ValueError as exc:
        return {(item["type"], _untagged(item["loc"])) for item in exc.errors()}  # type: ignore[attr-defined]
    return set()


def _same_place(loc: tuple, here: tuple) -> bool:
    """A model error is at the place of a new key when it is at or inside the place, or
    at the `wait`, `open` or `subscribe` node above it, which the models parse as a
    whole."""
    if loc[: len(here)] == here:
        return True
    return here[: len(loc)] == loc and loc[-1:] in (
        ("wait",),
        ("open",),
        ("subscribe",),
    )


def test_a_generator_nested_in_a_value_is_checked_by_the_schema():
    """A mapping or list without `gen` is data, but a generator inside it is still a
    generator, so an editor flags a kind that does not exist at any depth."""
    validator = Draft202012Validator(SCHEMA)
    base = {
        "simulation": {"sim_id": "S", "factor": 0},
        "arrivals": {"a": {"dist": "constant", "value": 1, "spawn": "t"}},
        "tasks": {"t": {"payload": {}}},
    }

    def refused(payload: object) -> bool:
        data = {**base, "tasks": {"t": {"payload": payload}}}
        return bool(list(validator.iter_errors(data)))

    assert not refused({"a": {"b": {"gen": "uniform", "low": 0, "high": 1}}})
    assert not refused({"a": [1, {"gen": "uuid"}], "b": {"c": 2}})
    assert refused({"a": {"b": {"gen": "nosuch"}}})
    assert refused({"a": [1, {"gen": "nosuch"}]})


# Keywords that can tie one place of a document to another
_TYING_KEYWORDS = (
    "if",
    "then",
    "else",
    "allOf",
    "anyOf",
    "oneOf",
    "dependentSchemas",
    "dependentRequired",
    "unevaluatedProperties",
)


def _sections_are_independent() -> None:
    """The check of `_refusals` is right only while no keyword at the top of the schema
    ties one section to another, and a section it narrows to one entry holds nothing
    but its type and the schema of its entries."""
    tied = [key for key in _TYING_KEYWORDS if key in SCHEMA]
    assert not tied, f"the schema's top level has {tied}"
    for name, section in SCHEMA["properties"].items():
        if section.get("type") in ("object", "array"):
            assert set(section) in (
                {"type", "additionalProperties"},
                {"type", "items"},
            ), f"section {name} has {sorted(section)}"


def _refusals(validator: Draft202012Validator, data: Any, where: tuple) -> list:
    """The `additionalProperties` errors for `not_a_key` at `where`.

    The sections of a blueprint validate on their own, and so do the entries of a
    section that is a mapping of names or a list, so the schema is run over the one
    entry that holds the place and not over the whole file. Checking the whole file for
    each of its mappings would make the work grow with the square of the file's size."""
    shown, place = data, where
    if where:
        section = SCHEMA["properties"][where[0]]
        entries = section.get("type") == "object" and "additionalProperties" in section
        items = section.get("type") == "array" and "items" in section
        if entries and len(where) > 1:
            shown = {where[0]: {where[1]: data[where[0]][where[1]]}}
        elif items and len(where) > 1:
            shown = {where[0]: [data[where[0]][where[1]]]}
            place = (where[0], 0, *where[2:])
        else:
            shown = {where[0]: data[where[0]]}
    return [
        inner
        for error in validator.iter_errors(shown)
        for inner in _walk(error)
        if inner.validator == "additionalProperties"
        and tuple(inner.absolute_path) == place
        and "not_a_key" in inner.message
    ]


def _blueprints() -> list:
    """Every file of the folders that is a blueprint."""
    return [path for path in _files() if _relative(path) not in NOT_BLUEPRINTS]


# The files are divided into shares, which run at the same time: together they are the
# longest test of the suite
SHARES = 8


@pytest.mark.parametrize("share", range(SHARES))
def test_unknown_key_is_refused_at_every_level(share):
    validator = Draft202012Validator(SCHEMA)
    for path in _blueprints()[share::SHARES]:
        data = _plain(_read(path))
        before = _model_errors(data)
        for where, node in list(_nodes(data)):
            if "not_a_key" in node:
                continue
            node["not_a_key"] = 1
            try:
                refusals = _refusals(validator, data, where)
                # The model reports a new error at that place or inside it: at the key
                # for most nodes, and at the node itself for a `wait` or `subscribe`
                # (`next: {when: [...]}` is read as `next.rules.when` by the model)
                here = tuple(step for step in where if step != "rules")
                models_refuse = any(
                    _same_place(tuple(step for step in loc if step != "rules"), here)
                    for _, loc in _model_errors(data) - before
                )
            finally:
                del node["not_a_key"]
            # The models read the text as typed, so a `${VAR}` where they parse an
            # expression (a wait, a patience, an amount) is an error of its own;
            # that place is checked by the schema only
            unreadable = any(where[: len(loc)] == loc for _, loc in before if loc)
            if refusals and not unreadable:
                assert models_refuse, (
                    f"{_relative(path)} at {where}: the schema refuses an unknown "
                    f"key but the model does not"
                )


def test_the_blueprints_reach_every_level_of_the_schema():
    """The test above checks a level only where a blueprint has it, so each definition
    of the schema with keys of its own is in one of them."""
    _sections_are_independent()
    validator = Draft202012Validator(SCHEMA)
    levels = {n: d for n, d in SCHEMA["$defs"].items() if "properties" in d}
    levels["<top>"] = SCHEMA
    tried = set()
    for path in _blueprints():
        data = _plain(_read(path))
        for where, node in list(_nodes(data)):
            # One node of each form is enough: its place without the names, its keys
            form = (where[:1], len(where), where[-1:], tuple(map(str, node)))
            if not levels or "not_a_key" in node or form in tried:
                continue
            tried.add(form)
            node["not_a_key"] = 1
            try:
                refusals = _refusals(validator, data, where)
            finally:
                del node["not_a_key"]
            for refusal in refusals:
                for name in [n for n, d in levels.items() if refusal.schema == d]:
                    del levels[name]
    assert sorted(levels) == []


def _model_accepts(data: Dict[str, Any]) -> bool:
    try:
        models.Blueprint.model_validate(data)
    except ValueError:
        return False
    return True


def _with(section: str, value: Any) -> Dict[str, Any]:
    """A minimal blueprint whose `section` holds `value`."""
    base: Dict[str, Any] = {"simulation": {"sim_id": "test"}}
    if section == "simulation":
        base["simulation"].update(value)
    elif section.startswith("services."):
        base["services"] = {"work": value}
    elif section == "*":  # several sections at once
        base.update(value)
    elif section == "egress":
        base["egress"] = [value]
    elif section == "ingress":
        base["ingress"] = [value]
    else:
        base[section] = value
    return base


# Each form the models read before they validate: (section, value, accepted). The
# schema and the models must give the same answer for each.
FORMS = [
    ("run", {"until": "10 min"}, True),
    ("run", {"until": 5}, True),
    ("run", {"until": "soon"}, False),
    # The clock may start below 0, so the blueprint compares `until` with it
    ("run", {"until": 0}, True),
    ("run", {"until": -5}, True),
    # The lower bounds: a value the models refuse on load is refused by the schema
    ("simulation", {"warmup": 0}, True),
    ("simulation", {"warmup": -1}, False),
    ("stats", {"level": "all", "interval": 0}, False),
    ("tests", [{"name": "t", "expect": {"a": {"value": 1, "within": 0}}}], True),
    ("tests", [{"name": "t", "expect": {"a": {"value": 1, "within": -1}}}], False),
    # A number written as text is read as a number, except where the model is strict
    ("run", {"until": "1000"}, True),
    ("simulation", {"factor": "2"}, True),
    ("simulation", {"warmup": "1e0"}, True),
    ("simulation", {"factor": "fast"}, False),
    ("tests", [{"name": "t", "expect": {"a": {"value": "1", "within": 1}}}], False),
    # The text form of an integer field takes no fraction, and the text form of a field
    # with a lower bound takes the same values the number does
    ("simulation", {"random_seed": "7.0"}, True),
    ("simulation", {"random_seed": "1.5"}, False),
    (
        "*",
        {"resources": {"p": {"current_cap": 1, "max_cap": 1, "queue_limit": "4.0"}}},
        True,
    ),
    (
        "*",
        {"resources": {"p": {"current_cap": 1, "max_cap": 1, "queue_limit": "4."}}},
        False,
    ),
    ("run", {"until": "-5"}, True),
    ("simulation", {"warmup": "0"}, True),
    ("simulation", {"warmup": "-1"}, False),
    ("simulation", {"warmup": "2 h"}, True),
    ("simulation", {"warmup": 30}, True),
    ("simulation", {"warmup": "2 parsecs"}, False),
    ("simulation", {"logical_start_time": "now"}, True),
    ("simulation", {"logical_start_time": "-1d"}, True),
    ("simulation", {"logical_start_time": "2026-01-01T00:00:00"}, True),
    ("simulation", {"logical_start_time": "yesterday"}, False),
    ("stats", "basic", True),
    ("stats", "loud", False),
    ("stats", {"level": "all", "interval": "5 min"}, True),
    ("stats", {"level": "all", "interval": "often"}, False),
    ("signals", ["go", "stop"], True),
    ("signals", [1], False),
    ("services.work", {"dist": "uniform", "low": "1 s", "high": "2 s"}, True),
    ("services.work", {"dist": "uniform", "low": "3 days", "high": "5 days"}, True),
    ("services.work", {"dist": "uniform", "low": "soon", "high": 2}, False),
    ("services.work", {"dist": "empirical", "values": ["1 s", 2.5]}, True),
    ("services.work", {"dist": "empirical", "values": ["1 s", "later"]}, False),
    ("egress", {"type": "Console"}, True),
    ("ingress", {"type": "Local"}, True),
    # The model and the schema both read a placeholder where a connector option goes
    ("egress", {"type": "Postgres", "config": {"port": "${PG_PORT:-5432}"}}, True),
    ("simulation", {"factor": [1]}, False),
    (
        "*",
        {
            "resources": {"r": {}},
            "tasks": {
                "t": {
                    "payload": {},
                    "service": "w",
                    "patience": "attr.limit",
                    "resource": "r",
                }
            },
        },
        True,
    ),
    (
        "*",
        {
            "resources": {"r": {}},
            "tasks": {
                "t": {
                    "payload": {},
                    "service": "w",
                    "resource": "r",
                    "on_interrupt": "abandon",
                }
            },
        },
        True,
    ),
    (
        "*",
        {
            "resources": {"r": {}},
            "tasks": {
                "t": {
                    "payload": {},
                    "service": "w",
                    "resource": "r",
                    "on_interrupt": "nope",
                }
            },
        },
        False,
    ),
    (
        "*",
        {
            "tasks": {
                "u": {"payload": {}},
                "t": {
                    "payload": {},
                    "on": [{"spawn": {"task": "u", "after": "5 min"}}],
                },
            }
        },
        True,
    ),
    (
        "*",
        {
            "tasks": {
                "u": {"payload": {}},
                "t": {"payload": {}, "on": [{"spawn": {"task": "u", "after": "soon"}}]},
            }
        },
        False,
    ),
    (
        "*",
        {
            "signals": {"s": {}},
            "tasks": {
                "t": {
                    "payload": {},
                    "on": [{"fire": {"signal": "s", "after": "5 min"}}],
                }
            },
        },
        True,
    ),
    (
        "*",
        {
            "signals": {"s": {}},
            "tasks": {
                "t": {"payload": {}, "on": [{"fire": {"signal": "s", "after": "soon"}}]}
            },
        },
        False,
    ),
    (
        "*",
        {
            "tasks": {
                "u": {"payload": {}},
                "t": {"payload": {}, "on": [{"spawn": {"task": "u", "after": 0}}]},
            }
        },
        False,
    ),
    (
        "*",
        {
            "signals": {"s": {}},
            "tasks": {
                "t": {"payload": {}, "on": [{"fire": {"signal": "s", "after": 0}}]}
            },
        },
        False,
    ),
    ("stats", {"level": "loud"}, False),
    ("processes", ["a.b"], True),
]


def _noop_process(context):
    yield context.env.timeout(1)


def test_schema_and_model_agree_on_forms():
    validator = Draft202012Validator(SCHEMA)
    for section, value, accepted in FORMS:
        data = _with(section, value)
        assert validator.is_valid(data) is accepted, f"schema: {section} {value}"
        if section == "processes":
            # The loader turns a `!python` reference into the function before the
            # model reads it; a bare one is the function alone
            data = _with(section, [_noop_process])
        assert _model_accepts(data) is accepted, f"model: {section} {value}"


def test_connector_names_are_those_build_knows():
    # `build.py` refuses an unknown short name (test_unknown_connector_type_names_the_line),
    # where the model accepts any string, because a `!python` class is also allowed
    validator = Draft202012Validator(SCHEMA)
    assert not validator.is_valid(_with("egress", {"type": "Nowhere"}))
    assert not validator.is_valid(_with("ingress", {"type": "Nowhere"}))
    assert not validator.is_valid(_with("egress", {"type": "kafka"}))  # wrong case
    assert validator.is_valid(_with("egress", {"type": "Kafka"}))
    assert validator.is_valid(_with("egress", {"type": "my_module.MyEgress"}))


def test_a_placeholder_passes_where_a_number_is_expected():
    validator = Draft202012Validator(SCHEMA)
    for section, value in [
        ("run", {"until": "${HORIZON:-5}"}),
        ("simulation", {"warmup": "${WARMUP:-30}"}),
        ("services.work", {"dist": "uniform", "low": "${LOW:-1}", "high": 2}),
        ("resources", {"packers": {"current_cap": "${CAP:-2}", "max_cap": 3}}),
        ("egress", {"type": "${SINK:-Console}"}),
        (
            "*",
            {
                "arrivals": {
                    "a": {
                        "replay": {"path": "x.csv", "fields": "${FIELDS:-all}"},
                        "spawn": "t",
                    }
                },
                "tasks": {"t": {"payload": {}}},
            },
        ),
    ]:
        assert validator.is_valid(_with(section, value)), f"{section} {value}"


def test_every_before_validator_is_listed():
    generator = _generator()
    seen = set()
    for model in generator.model_classes().values():
        for owner, name, _ in generator.validators(model):
            seen.add((owner, name))
    assert seen == set(generator.INPUT_FORMS), (
        sorted(seen - set(generator.INPUT_FORMS)),
        sorted(set(generator.INPUT_FORMS) - seen),
    )
