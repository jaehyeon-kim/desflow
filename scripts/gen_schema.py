"""Write the blueprint JSON Schema that ships in the package.

The schema describes a blueprint file in the form it is written in YAML, so an editor
can complete and check keys as you type. It is made from the Pydantic `Blueprint` model
in `src/desflow/blueprint/models.py`, with the models it shares with the builder from
`src/desflow/core/rules.py`, and committed as
`src/desflow/blueprint/blueprint.schema.json`. The package only reads that file; it
never calls `model_json_schema`, so it does not depend on the Pydantic version that
wrote it.

Plain `Blueprint.model_json_schema()` cannot be used as it is, for five reasons:

- It raises on the callable fields (`Task.payload`, `Process.function`,
  `Telemetry.function`, `Run.before`). Here a callable, and a `Type[...]` field, is a
  `!python` reference: a string such as `module.attribute`.
- A `before` validator widens what YAML may write beyond the field's type (a duration
  such as `10 min` for a number of seconds), and the schema does not see it. The table
  `INPUT_FORMS` says, for each validator, what it adds. A test fails when a model gets
  a `before` or `wrap` validator that is not in the table.
- `${VAR}` and `${VAR:-default}` are replaced before YAML reads the value, so an editor
  that reads the file as written must accept the placeholder where a number, a boolean
  or a fixed name is expected.
- `after` of a spawn or fire action, `Stats.level` and `on_interrupt` are plain strings
  in the model and checked by a validator, so `_tighten` gives them the duration form
  and the enums the validators use.
- `Connector.type` accepts any string in the model, and `build.py` refuses an unknown
  name. The schema lists the names `build.py` knows.

It also writes `src/desflow/explain/explain.schema.json`, the schema of
`desflow explain --json`, from the `Explanation` model as it is.

Usage: uv run python scripts/gen_schema.py
"""

import argparse
import json
import tomllib
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple, Type

from pydantic import BaseModel
from pydantic.json_schema import GenerateJsonSchema

from desflow.blueprint import agent_blocks
from desflow.blueprint.build import EGRESS_TYPES, INGRESS_TYPES
from desflow.blueprint.models import Blueprint
from desflow.core import rules
from desflow.config import INTERRUPT_POLICIES, STATS_LEVELS
from desflow.explain.models import Explanation
from desflow.utils import MULTIPLIERS
from desflow.values import models as value_models

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_FILE = ROOT / "src" / "desflow" / "blueprint" / "blueprint.schema.json"
EXPLAIN_FILE = ROOT / "src" / "desflow" / "explain" / "explain.schema.json"
SCHEMA_ID = "https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json"
DIALECT = "https://json-schema.org/draft/2020-12/schema"


def version() -> str:
    """The package version, read from pyproject.toml so it is the source's version."""
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    return str(tomllib.loads(text)["project"]["version"])


def _letters(text: str) -> str:
    """`min` as `[mM][iI][nN]`: a unit is read in lower case, so any case is valid."""
    return "".join(f"[{c}{c.upper()}]" if c.isalpha() else c for c in text)


_UNITS = "|".join(_letters(unit) for unit in MULTIPLIERS)
_DURATION_BODY = rf"\d+(?:\.\d+)?\s*(?:{_UNITS})"

# The shared forms are written once, in `$defs`, and every field points at them
PYTHON_REF: Dict[str, Any] = {"$ref": "#/$defs/PythonReference"}
PLACEHOLDER: Dict[str, Any] = {"$ref": "#/$defs/Placeholder"}
DURATION: Dict[str, Any] = {"$ref": "#/$defs/Duration"}
INSTANT: Dict[str, Any] = {"$ref": "#/$defs/Time"}

# An ISO date, or a date and a time with an optional zone, as the models read it
_ISO_DATETIME = (
    r"^\s*\d{4}-\d{2}-\d{2}(?:[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
    r"(?:[Zz]|[+-]\d{2}(?::?\d{2})?)?)?\s*$"
)

# A number written in quotes, which the models read as a number except where a field is
# declared strict. The text of an integer field is a whole number with an optional
# `.0`; the text of a number field also takes a fraction and an exponent. A field with
# a lower bound of 0 takes no minus sign, and one that must be above 0 refuses a text of
# only zeros. The patterns refuse a text such as `inf` or `1_000`, which desflow loads,
# and check no bound other than 0.
_NUMBER_BODY = r"(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?"
_INTEGER_BODY = r"\d+(?:\.0+)?"
_SIGNS = {"": "[+-]?", "NonNegative": r"\+?", "Positive": r"\+?"}
_ZEROS = r"(?!\s*\+?[0.]*\s*(?:[eE][+-]?\d+)?\s*$)"


def _number_text(kind: str, bound: str) -> Dict[str, Any]:
    """The definition of the text form of an integer or number leaf with `bound`, which is
    `""`, `"NonNegative"` or `"Positive"`."""
    body = _INTEGER_BODY if kind == "Integer" else _NUMBER_BODY
    zeros = _ZEROS if bound == "Positive" else ""
    return {
        "type": "string",
        "pattern": rf"^{zeros}\s*{_SIGNS[bound]}{body}\s*$",
        "title": "Number as text",
        "description": "A number written in quotes, such as '1000'",
    }


_NUMBER_TEXTS: Dict[str, Any] = {
    f"{bound}{kind}Text": _number_text(kind, bound)
    for kind in ("Number", "Integer")
    for bound in ("", "NonNegative", "Positive")
}

SHARED_DEFS: Dict[str, Any] = {
    # What the loader turns into a function, a class or an object
    "PythonReference": {
        "type": "string",
        "pattern": r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+$",
        "title": "!python reference",
        "description": "A !python reference such as module.attribute",
    },
    # `${VAR}` or `${VAR:-default}` in a string: replaced before YAML reads the value
    "Placeholder": {
        "type": "string",
        "pattern": r"^.*\$\{[A-Za-z_][A-Za-z0-9_]*(:-[^}]*)?\}.*$",
        "title": "Placeholder",
        "description": (
            "A ${VAR} or ${VAR:-default} reference, replaced when the file is loaded"
        ),
    },
    **_NUMBER_TEXTS,
    "Duration": {
        "type": "string",
        "pattern": rf"^\s*{_DURATION_BODY}\s*$",
        "title": "Duration",
        "description": "A number and a unit, such as 10 min or 2.5 h",
    },
    "Time": {
        "title": "Time",
        "description": "now, a signed duration from now such as -1d, or an ISO datetime",
        "anyOf": [
            {"type": "string", "pattern": rf"^\s*{_letters('now')}\s*$"},
            {"type": "string", "pattern": rf"^\s*[+-]\s*{_DURATION_BODY}\s*$"},
            {"type": "string", "pattern": _ISO_DATETIME},
            PLACEHOLDER,
        ],
    },
}

PATIENCE: Dict[str, Any] = {
    "type": "string",
    "title": "Duration or expression",
    "description": "A duration such as 30 s, or an expression such as attr.limit",
}

SIGNAL_NAMES: Dict[str, Any] = {
    "type": "array",
    "items": {"type": "string"},
    "title": "list of names",
    "description": "The names of signals that need no options",
}

STATS_LEVEL: Dict[str, Any] = {
    "enum": list(STATS_LEVELS),
    "title": "level name",
    "description": "A statistics level alone, with the default interval",
}

DURATION_ITEMS = "duration items"
PROCESS_REFS = "process references"

# What each `before` or `wrap` validator adds to the schema, by the class that defines
# it and the function's name. A form is the schema added to the field with `anyOf`,
# `DURATION_ITEMS` and `PROCESS_REFS` which add to the items of a list, or None for a
# validator that narrows or only checks, so the field's type already says what it takes.
INPUT_FORMS: Dict[Tuple[str, str], Any] = {
    ("Simulation", "_parse_instant"): INSTANT,
    ("Simulation", "_parse_duration"): DURATION,
    ("Distribution", "_duration"): DURATION,
    ("Distribution", "_no_boolean"): None,
    ("Distribution", "_rate_without_unit"): None,
    ("Incident", "_no_boolean"): None,
    ("Distribution", "_durations"): DURATION_ITEMS,
    ("SpawnAction", "_after_duration"): DURATION,
    ("FireAction", "_after_duration"): DURATION,
    ("Task", "_patience_duration"): PATIENCE,
    ("Arrival", "_place_duration"): PATIENCE,
    ("Arrival", "_first_at_time"): DURATION,
    ("Stream", "_lateness_seconds"): DURATION,
    ("Stats", "_parse_interval"): DURATION,
    ("ScenarioStep", "_parse_at"): DURATION,
    ("ScenarioStep", "_parse_daily"): None,
    ("ScenarioStep", "_parse_days"): None,
    ("OpenPlace", "_parse_time"): DURATION,
    ("Drain", "_parse_limit"): DURATION,
    ("Run", "_parse_until"): DURATION,
    ("SplitSpec", "_parse_window"): DURATION,
    ("RunSegment", "_parse_until"): DURATION,
    ("BlueprintTest", "_parse_until"): DURATION,
    ("SegmentEvery", "_parse_every"): DURATION,
    ("Blueprint", "_signal_mapping"): SIGNAL_NAMES,
    ("Blueprint", "_bare_level"): STATS_LEVEL,
    ("Blueprint", "_bare_functions"): PROCESS_REFS,
    # Narrowing validators and the wait parser, which returns the value unchanged
    ("TransferStep", "_priority_is_a_literal"): None,
    ("Next", "_numeric_text"): None,
    ("Simulation", "_check_seed"): None,
    ("Task", "_wait_parses"): None,
    ("Task", "_open_parses"): None,
    ("SeizeSpec", "_patience_duration"): PATIENCE,
    ("BatchSpec", "_timeout_duration"): PATIENCE,
    ("BatchSpec", "_size_not_boolean"): None,
    ("SeizeSpec", "_preempt_words"): None,
    ("RequestSpec", "_preempt_words"): None,
    ("Task", "_preempt_words"): None,
    ("EgressConnector", "_known_name"): None,
    # Checks of seconds, sizes and intervals, which return the value unchanged
    ("Simulation", "_factor_number"): None,
    ("Resource", "_queue_limit_not_boolean"): None,
    ("UnitSpec", "_speed_not_boolean"): None,
    ("OpenEntity", "_key_not_boolean"): None,
    ("TransferStep", "_amount_not_boolean"): None,
    ("Telemetry", "_interval_seconds"): None,
    ("DeliveryFaults", "_report_seconds"): DURATION,
    ("Adjustable", "_parse_pace"): DURATION,
    ("FaultTime", "_parse"): DURATION,
    ("Fault", "_parse_at"): DURATION,
    ("Evaluation", "_parse_time"): DURATION,
    ("Batching", "_counts"): None,
    ("Batching", "_intervals"): None,
    ("EgressConnector", "_batch_size_count"): None,
    ("EgressConnector", "_flush_interval_seconds"): None,
    # An `on:` value that is a mapping with no `gen` is data, as the Value type says
    ("_generator_or_data", "_value_form"): None,
    ("_capacity_text", "_capacity_numbers"): None,
    # The generator models refuse a boolean, or a float where a whole number is read
    ("_number_fields", "_plain_rates"): None,
    ("_number_fields", "_plain_numbers"): None,
    ("_number_fields", "_plain_bounds"): None,
    ("_whole_number_fields", "_whole_decimals"): None,
    ("_whole_number_fields", "_whole_counts"): None,
}

_OUTSIDE = ("default", "description", "title")

# Pydantic writes the bound of a union as `gt`, `ge`, `lt` or `le`, which are not JSON
# Schema keywords, so a validator ignores them
_BOUNDS = {
    "gt": "exclusiveMinimum",
    "ge": "minimum",
    "lt": "exclusiveMaximum",
    "le": "maximum",
}

# Set on the number and integer leaves of a field that is not strict, and removed
# when `_placeholders` adds the text form to the leaf
_TEXT = "x-number-text"


class _Schema(GenerateJsonSchema):
    """Writes a callable, a class or an instance type as a !python reference, and
    leaves out the title Pydantic makes from every field name."""

    def callable_schema(self, schema: Any) -> Dict[str, Any]:
        return dict(SHARED_DEFS["PythonReference"])

    def is_subclass_schema(self, schema: Any) -> Dict[str, Any]:
        return dict(SHARED_DEFS["PythonReference"])

    def is_instance_schema(self, schema: Any) -> Dict[str, Any]:
        return dict(SHARED_DEFS["PythonReference"])

    def field_title_should_be_set(self, schema: Any) -> bool:
        return False

    def int_schema(self, schema: Any) -> Dict[str, Any]:
        return self._lax(super().int_schema(schema), schema)

    def float_schema(self, schema: Any) -> Dict[str, Any]:
        return self._lax(super().float_schema(schema), schema)

    @staticmethod
    def _lax(leaf: Dict[str, Any], schema: Any) -> Dict[str, Any]:
        """Marks a leaf whose model reads a number written as text, which a strict
        field does not."""
        return leaf if schema.get("strict") else {**leaf, _TEXT: True}


def model_classes() -> Dict[str, Type[BaseModel]]:
    """Every blueprint model, by class name: the subclasses of `StrictModel` and `StrictModel`'s
    own subclasses in turn, with `Blueprint`, from `blueprint.models`,
    `blueprint.agent_blocks` and `core.rules`, which holds the models the builder shares, and the generator models
    of `values.models`."""
    found: Dict[str, Type[BaseModel]] = {
        name: model
        for name, model in vars(value_models).items()
        if isinstance(model, type)
        and issubclass(model, BaseModel)
        and model.__module__ == value_models.__name__
    }
    pending: List[Type[BaseModel]] = [rules.StrictModel]
    while pending:
        for sub in pending.pop().__subclasses__():
            if (
                sub.__module__
                in (Blueprint.__module__, agent_blocks.__name__, rules.__name__)
                and sub.__name__ not in found
            ):
                found[sub.__name__] = sub
                pending.append(sub)
    return found


def validators(model: Type[BaseModel]) -> Iterator[Tuple[str, str, Any]]:
    """The `before` and `wrap` field validators a model has.

    Args:
        model: The Pydantic model.

    Yields:
        Tuple[str, str, Any]: The class that defines each validator, its function name and
        the validator's info.
    """
    for name, decorator in model.__pydantic_decorators__.field_validators.items():
        if decorator.info.mode in ("before", "wrap"):
            owner = decorator.func.__qualname__.split(".")[0]
            yield owner, name, decorator.info


def _widen(prop: Dict[str, Any], form: Dict[str, Any]) -> None:
    """Adds `form` as one more thing the property accepts."""
    if "anyOf" in prop:
        prop["anyOf"].append(dict(form))
        return
    inner = {k: v for k, v in prop.items() if k not in _OUTSIDE}
    for key in inner:
        del prop[key]
    prop["anyOf"] = [inner, dict(form)]


def _apply_input_forms(schema: Dict[str, Any]) -> None:
    classes = model_classes()
    defs = schema["$defs"]
    for name, model in classes.items():
        node = schema if name == "Blueprint" else defs.get(name)
        if node is None:
            continue
        for owner, function, info in validators(model):
            form = INPUT_FORMS[(owner, function)]
            if form is None:
                continue
            for field in info.fields:
                alias = model.model_fields[field].alias or field
                prop = node["properties"][alias]
                if form == DURATION_ITEMS:
                    lists = [alt for alt in prop.get("anyOf", [prop]) if "items" in alt]
                    assert lists, f"{name}.{field} has no list to widen"
                    for alt in lists:
                        _widen(alt["items"], DURATION)
                elif form == PROCESS_REFS:
                    _widen(prop["items"], PYTHON_REF)
                else:
                    _widen(prop, form)
                    if form == INSTANT:
                        # The Time form reads an ISO datetime more exactly than the
                        # field's own `format: date-time`, which editors do not check
                        prop["anyOf"] = [
                            alt for alt in prop["anyOf"] if "format" not in alt
                        ]


# The fields the frozen 1.0 schema writes as `oneOf`
ONE_OF_FIELDS = {("Task", "payload"), ("Task", "next")}


def _plain_unions(node: Any) -> None:
    """Writes a field that picks its form by shape as the `anyOf` it was before.

    A callable discriminator makes pydantic write `oneOf`. The frozen 1.0 schema holds
    these fields as one flat `anyOf`, and a form of both is the same file to a reader.
    The `oneOf` of the generators is left as it is.
    """
    if isinstance(node, dict):
        members = node.get("oneOf")
        if (
            isinstance(members, list)
            and "anyOf" not in node
            and "discriminator" not in node
            and not any(
                isinstance(m, dict)
                and (
                    "discriminator" in m or str(m.get("$ref", "")).endswith("/Uniform")
                )
                for m in members
            )
        ):
            node["anyOf"] = node.pop("oneOf")
        for value in list(node.values()):
            _plain_unions(value)
        if "anyOf" in node and isinstance(node["anyOf"], list):
            flat: list = []
            for alt in node["anyOf"]:
                if isinstance(alt, dict) and set(alt) == {"anyOf"}:
                    flat.extend(alt["anyOf"])
                else:
                    flat.append(alt)
            node["anyOf"] = flat
    elif isinstance(node, list):
        for item in node:
            _plain_unions(item)


def _connector_names(schema: Dict[str, Any]) -> None:
    """`Connector.type` and `EgressConnector.type` list the names `build.py` knows."""
    for name, types in (
        ("Connector", INGRESS_TYPES),
        ("EgressConnector", EGRESS_TYPES),
    ):
        prop = schema["$defs"][name]["properties"]["type"]
        prop["anyOf"] = [
            {"enum": list(types), "title": "short name"},
            dict(PYTHON_REF),
        ]


def _tighten(schema: Dict[str, Any]) -> None:
    """Narrows three fields whose model type is a plain string but whose validator
    refuses most strings: the `after` of a spawn or fire action must be a duration,
    `Stats.level` one of the levels, and `on_interrupt` one of the policies."""
    defs = schema["$defs"]
    for name in ("SpawnAction", "FireAction"):
        prop = defs[name]["properties"]["after"]
        prop["anyOf"] = [alt for alt in prop["anyOf"] if alt != {"type": "string"}]
        for alt in prop["anyOf"]:
            if {k: v for k, v in alt.items() if k != _TEXT} in (
                {"type": "integer"},
                {"type": "number"},
            ):
                alt["exclusiveMinimum"] = 0
    defs["Stats"]["properties"]["level"] = {"enum": list(STATS_LEVELS)}
    defs["Task"]["properties"]["on_interrupt"] = {
        "enum": list(INTERRUPT_POLICIES),
        "default": "resume",
    }


def _integer_first(node: Any) -> None:
    """Puts the `integer` form before the `number` form in every `anyOf`.

    `Union[int, float]` and `Union[float, int]` are equal to `typing`, which keeps one
    object for both, so the order Pydantic sees depends on which a module in the process
    wrote first, and a plugin such as Faker's writes `Union[float, int]` before
    desflow is imported. Without this the same models give two texts.
    """
    if isinstance(node, list):
        for item in node:
            _integer_first(item)
    elif isinstance(node, dict):
        options = node.get("anyOf")
        if isinstance(options, list):
            slots = [
                at
                for at, option in enumerate(options)
                if isinstance(option, dict)
                and option.get("type") in ("integer", "number")
            ]
            ordered = sorted(
                (options[at] for at in slots), key=lambda o: o["type"] != "integer"
            )
            for at, option in zip(slots, ordered):
                options[at] = option
        for key, value in node.items():
            if key not in ("default", "enum", "const"):
                _integer_first(value)


def _generators(schema: Dict[str, Any]) -> None:
    """Writes `Value` and `Payload` as the file reads them: a mapping with a `gen`
    key must be one of the generators, and anything else is data.

    Pydantic writes both as a union of the generators, a mapping, a list and anything,
    and a plain mapping then matches two members of the `oneOf`, so a valid file fails.
    The generators are shared as `Generator`, a `oneOf` over the kinds.
    """
    defs = schema["$defs"]
    union = dict(defs["Value"]["oneOf"][0])
    union.pop("discriminator", None)
    defs["Generator"] = {
        "description": (
            "A generator: a mapping whose `gen` key names its kind, and whose other "
            "keys are its arguments."
        ),
        **union,
    }
    # A time or count place writes the kinds out again; point it at the shared list
    for name, node in list(defs.items()):
        if name != "Generator":
            defs[name] = _use_generator(node, union)
    schema["properties"] = _use_generator(schema["properties"], union)
    has_gen = {"type": "object", "required": ["gen"]}
    defs["Value"] = {
        "description": (
            "A value: a constant, a mapping or list of values, or a generator (a "
            "mapping with a `gen` key). `{gen: literal, value: ...}` writes a mapping "
            "that has a `gen` key as data."
        ),
        "if": has_gen,
        "then": {"$ref": "#/$defs/Generator"},
        # A mapping or list without `gen` is data, but a generator inside it is still
        # checked
        "else": {
            "if": {"type": "object"},
            "then": {
                "type": "object",
                "additionalProperties": {"$ref": "#/$defs/Value"},
            },
            "else": {
                "if": {"type": "array"},
                "then": {"type": "array", "items": {"$ref": "#/$defs/Value"}},
            },
        },
    }
    defs["Payload"] = {
        "description": (
            "A mapping of values, or one generator that gives a mapping or null; "
            "a null publishes a record whose value is null."
        ),
        "if": has_gen,
        "then": {"$ref": "#/$defs/Generator"},
        "else": {"type": "object", "additionalProperties": {"$ref": "#/$defs/Value"}},
    }


def _use_generator(node: Any, union: Dict[str, Any]) -> Any:
    """Replaces every written-out copy of the generator kinds with a `$ref`."""
    if isinstance(node, list):
        return [_use_generator(item, union) for item in node]
    if not isinstance(node, dict):
        return node
    if {k: v for k, v in node.items() if k != "discriminator"} == union:
        return {"$ref": "#/$defs/Generator"}
    return {
        key: value
        if key in ("default", "enum", "const")
        else _use_generator(value, union)
        for key, value in node.items()
    }


def _share(node: Any) -> Any:
    """Points every written-out !python reference at the shared definition."""
    if isinstance(node, list):
        return [_share(item) for item in node]
    if not isinstance(node, dict):
        return node
    if node == SHARED_DEFS["PythonReference"]:
        return dict(PYTHON_REF)
    return {
        key: value if key in ("default", "enum", "const") else _share(value)
        for key, value in node.items()
    }


def _json_schema_bounds(node: Any) -> None:
    """Writes `gt`, `ge`, `lt` and `le` as the keywords JSON Schema reads."""
    if isinstance(node, list):
        for item in node:
            _json_schema_bounds(item)
    elif isinstance(node, dict):
        for old, new in _BOUNDS.items():
            if old in node:
                node[new] = node.pop(old)
        for key, value in node.items():
            if key in ("properties", "$defs"):
                for member in value.values():
                    _json_schema_bounds(member)
            elif key not in ("default", "enum", "const", "examples", "required"):
                _json_schema_bounds(value)


def _is_leaf(node: Any) -> bool:
    if not isinstance(node, dict) or "anyOf" in node:
        return False
    kind = node.get("type")
    return (isinstance(kind, str) and kind in ("number", "integer", "boolean")) or (
        "enum" in node or "const" in node
    )


def _lower_bound(leaf: Dict[str, Any], outer: Dict[str, Any]) -> str:
    """`"Positive"` when the leaf or `outer` refuses 0 and below, `"NonNegative"` when it
    refuses below 0, otherwise `""`."""
    bounds = {**outer, **leaf}
    if bounds.get("exclusiveMinimum") == 0:
        return "Positive"
    if leaf["type"] == "integer" and bounds.get("minimum") == 1:
        return "Positive"
    return "NonNegative" if bounds.get("minimum") == 0 else ""


def _text_forms(leaves: List[Dict[str, Any]], outer: Dict[str, Any]) -> List[Any]:
    """The references to the text forms of the marked `leaves`, which take the lower
    bound of the leaf or of `outer`. A number form also takes every text an integer form
    does, so the integer form is left out beside it."""
    forms = {(leaf["type"].capitalize(), _lower_bound(leaf, outer)) for leaf in leaves}
    names = [
        f"{bound}{kind}Text"
        for kind, bound in sorted(forms)
        if kind == "Number" or ("Number", bound) not in forms
    ]
    return [{"$ref": f"#/$defs/{name}"} for name in names]


def _placeholders(node: Any) -> Any:
    """Lets every number, integer, boolean and fixed-name leaf take a placeholder."""
    if isinstance(node, list):
        return [_placeholders(item) for item in node]
    if not isinstance(node, dict):
        return node
    if _is_leaf(node):
        inner = {k: v for k, v in node.items() if k not in _OUTSIDE and k != _TEXT}
        wrapped = {k: v for k, v in node.items() if k in _OUTSIDE}
        text = _text_forms([node], {}) if _TEXT in node else []
        wrapped["anyOf"] = [inner, *text, dict(PLACEHOLDER)]
        return wrapped
    out: Dict[str, Any] = {}
    for key, value in node.items():
        if key == "properties":
            # The keys here are field names, such as `default`, not schema keywords
            out[key] = {name: _placeholders(sub) for name, sub in value.items()}
        elif key == "anyOf":
            # A leaf among the alternatives is one more alternative, plus one placeholder
            alternatives = [
                {k: v for k, v in alt.items() if k != _TEXT}
                if _is_leaf(alt)
                else _placeholders(alt)
                for alt in value
            ]
            marked = [alt for alt in value if isinstance(alt, dict) and _TEXT in alt]
            alternatives.extend(_text_forms(marked, node))
            if any(_is_leaf(alt) for alt in value):
                alternatives.append(dict(PLACEHOLDER))
            out[key] = alternatives
        elif key in ("default", "enum", "const", "examples", "required"):
            out[key] = value
        else:
            out[key] = _placeholders(value)
    return out


def schema() -> Dict[str, Any]:
    """The blueprint JSON Schema, as a dict."""
    raw = Blueprint.model_json_schema(schema_generator=_Schema, mode="validation")
    _json_schema_bounds(raw)
    _apply_input_forms(raw)
    for owner, definition in raw.get("$defs", {}).items():
        for name, prop in definition.get("properties", {}).items():
            if (owner, name) not in ONE_OF_FIELDS:
                _plain_unions(prop)
    _connector_names(raw)
    _tighten(raw)
    _generators(raw)
    _integer_first(raw)
    body = _placeholders(_share(raw))
    body.pop("title", None)
    body.pop("description", None)
    body["$defs"] = {**body["$defs"], **SHARED_DEFS}
    # Reads from the top: what the file is, then its keys, then the shared parts
    body = {
        key: body[key]
        for key in ("type", "additionalProperties", "required", "properties", "$defs")
        if key in body
    }
    header: Dict[str, Any] = {
        "$schema": DIALECT,
        "$id": SCHEMA_ID,
        "title": "desflow blueprint",
        "description": (
            f"The keys a desflow blueprint file takes, for desflow {version()}."
        ),
    }
    return {**header, **body}


def text() -> str:
    """The schema as the committed file holds it."""
    return json.dumps(schema(), indent=2, sort_keys=False, allow_nan=False) + "\n"


def explain_text() -> str:
    """The schema of `desflow explain --json`, as the committed file holds it: the
    `Explanation` model's own schema, which `tests/unit/test_explain.py` compares."""
    schema = Explanation.model_json_schema()
    return json.dumps(schema, indent=2, sort_keys=False, allow_nan=False) + "\n"


def main() -> None:
    """Writes the blueprint schema and the explain schema into the package."""
    # --help prints the module docstring and exits before anything is written
    argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    ).parse_args()
    SCHEMA_FILE.write_text(text(), encoding="utf-8")
    print(f"Wrote {SCHEMA_FILE.relative_to(ROOT)}")
    EXPLAIN_FILE.write_text(explain_text(), encoding="utf-8")
    print(f"Wrote {EXPLAIN_FILE.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
