"""Blueprints that an agent writes: what one may hold, and a copy of one with other
numbers. Nothing here loads a model, so no code, file or variable that a text names is
read."""

import re
from typing import Any, Dict, Iterator, List, Mapping, Optional, Set, Tuple

import yaml

from desflow.blueprint import models
from desflow.server.errors import Invalid

LARGEST = 200_000
# A text can hold a mistake in each of its characters
_MOST_SHOWN = 20
_STANDARD = "tag:yaml.org,2002:"
_PLAIN_TAGS = {
    f"{_STANDARD}{name}"
    for name in ("str", "int", "float", "bool", "null", "timestamp", "map", "seq")
}
_VALUE_TAGS = {f"{_STANDARD}{name}" for name in ("int", "float", "bool")}
_CAPACITY = "current_cap max_cap family members"
# The keys of each section that an agent may write. A key that is not here can name code,
# an address or a file, or belongs to a section whose keys can. None allows every key
_SECTION_KEYS: Dict[str, Optional[str]] = {
    "simulation": "sim_id factor random_seed timezone logical_start_time go_live_at "
    "warmup initial_time lag_interval strict log_level",
    "variables": None,
    "pattern": None,
    "evaluation": None,
    "run": "until stop drain on_unhandled_failure segments steps sync split",
}
# The same for the entries of the sections that hold one entry for each name, or a list
_ENTRY_KEYS: Dict[str, Optional[str]] = {
    "resources": f"{_CAPACITY} units choose queue preempt queue_limit breakdown",
    "containers": f"{_CAPACITY} level get_queue put_queue",
    "stores": f"{_CAPACITY} priority items get_queue put_queue",
    "services": None,
    "arrivals": "dist rate mean std low value high mode shape scale values weights edges "
    "counts p gap first_at count keys key vars stagger max_events spawn attributes group "
    "active off_mode initial",
    "signals": None,
    "tasks": "service service_time resource payload id_field key key_field item_field "
    "attributes priority skill patience balk get put next set set_args activate "
    "deactivate vars vars_once on_start finish_vars history wait open listen cancel seize "
    "release signal fail fail_reason on_fail on_renege on_balk keep preempt on_interrupt "
    "on_interrupt_next on_interrupt_run interrupt resume batch spawn subscribe on",
    "scenario": None,
    "incidents": None,
}
_MODELS: Dict[str, Any] = {
    "simulation": models.Simulation,
    "run": models.Run,
    "resources": models.Resource,
    "containers": models.Container,
    "stores": models.Store,
    "arrivals": models.Arrival,
    "tasks": models.Task,
}
# The generators that read a file or call a function
_REFUSED_GENERATORS = ("row", "call")
# The word of a registry path and the section of the file that it stands for
_SECTIONS = {
    "arrival": "arrivals",
    "service": "services",
    **{
        name: name
        for name in ("resources", "containers", "stores", "variables", "incidents")
    },
}


def check_draft(text: str) -> None:
    """Refuses a blueprint that holds more than an agent may write.

    Args:
        text: The blueprint.

    Raises:
        Invalid: If it is no YAML, or holds a tag, an alias, `${NAME}`, or a section, a
            key or a generator that is not allowed. The message names each with its line.
    """
    if len(text) > LARGEST:
        raise Invalid(f"a blueprint has at most {LARGEST:,} characters")
    root = _root(text)
    if not isinstance(root, yaml.MappingNode):
        raise Invalid("a blueprint is a mapping of sections, such as simulation")
    problems = [*_refused_values(root), *_refused_keys(root)]
    if problems:
        problems.sort(key=lambda found: found[0])
        lines = [f"line {line}: {what}" for line, what in problems[:_MOST_SHOWN]]
        if len(problems) > _MOST_SHOWN:
            lines.append(f"and {len(problems) - _MOST_SHOWN:,} more")
        raise Invalid("\n".join(lines))


def _root(text: str) -> Optional[yaml.Node]:
    try:
        return yaml.compose(text, yaml.SafeLoader)
    except yaml.MarkedYAMLError as exc:
        mark = exc.problem_mark or exc.context_mark
        place = f"line {mark.line + 1}: " if mark else ""
        raise Invalid(f"{place}{exc.problem or exc}") from None
    except yaml.YAMLError as exc:
        raise Invalid(f"the blueprint is not YAML: {exc}") from None
    except RecursionError:
        raise Invalid("the blueprint has too many levels") from None


def _line(node: yaml.Node) -> int:
    return node.start_mark.line + 1


def _refused_values(root: yaml.Node) -> Iterator[Tuple[int, str]]:
    seen = set()
    waiting = [root]
    while waiting:
        node = waiting.pop()
        if id(node) in seen:
            # A few aliases of aliases can stand for more values than fit in memory
            yield _line(node), "this value is used again by an alias; write it out"
            continue
        seen.add(id(node))
        if node.tag not in _PLAIN_TAGS:
            tag = node.tag.replace(_STANDARD, "!!")
            shown = "a merge key" if tag == "!!merge" else f"the tag {tag}"
            yield _line(node), f"{shown} is not allowed"
        if isinstance(node, yaml.ScalarNode):
            if "${" in node.value:
                yield _line(node), "${ is not allowed, because it reads a variable"
            continue
        if isinstance(node, yaml.SequenceNode):
            waiting.extend(node.value)
            continue
        for key, value in node.value:
            waiting += [key, value]
            if not isinstance(key, yaml.ScalarNode):
                yield _line(key), "a key is a name, not a list or a mapping"
            if key.value == "gen" and value.value in _REFUSED_GENERATORS:
                yield _line(value), f"gen: {value.value} is not allowed"


def _refused_keys(root: yaml.MappingNode) -> Iterator[Tuple[int, str]]:
    """The keys that the format has and an agent may not write. The load refuses one that
    the format does not have, and says which one may be meant."""
    for section, held in root.value:
        name = section.value if isinstance(section, yaml.ScalarNode) else None
        allowed = {**_SECTION_KEYS, **_ENTRY_KEYS}
        if name not in allowed:
            if name in models.Blueprint.model_fields:
                shown = ", ".join(allowed)
                yield _line(section), f"{name} is not allowed; the sections are {shown}"
        elif name in _SECTION_KEYS:
            yield from _unlisted(held, name, name)
        else:
            entries = held.value if isinstance(held, yaml.MappingNode) else []
            for key, entry in entries:
                yield from _unlisted(entry, name, f"{name}.{key.value}")


def _unlisted(node: yaml.Node, section: str, where: str) -> Iterator[Tuple[int, str]]:
    allowed = {**_SECTION_KEYS, **_ENTRY_KEYS}[section]
    if allowed is None or not isinstance(node, yaml.MappingNode):
        return
    refused = keys_of(_MODELS[section]) - set(allowed.split())
    for key, _ in node.value:
        if isinstance(key, yaml.ScalarNode) and key.value in refused:
            yield _line(key), f"{where}: {key.value} is not allowed"


def keys_of(model: Any) -> Set[str]:
    """The keys that a file may give to a model.

    Args:
        model: The Pydantic model of a section or of one of its entries.
    """
    return {field.alias or name for name, field in model.model_fields.items()}


def with_values(text: str, sim_id: str, values: Mapping[str, Any]) -> str:
    """A blueprint with other numbers, and otherwise the same text.

    Args:
        text: The blueprint.
        sim_id: The simulation's id, with which its registry paths begin.
        values: The new values by registry path.

    Raises:
        Invalid: If the file does not write the value of a path as a plain number, or as
            true or false. The message names every such path.
    """
    root = _root(text)
    uses = _uses(root)
    places: List[Tuple[int, int, str]] = []
    problems = []
    for path, value in values.items():
        node = _node_of(root, path.removeprefix(f"{sim_id}."), uses)
        start = node.start_mark.index if node is not None else 0
        end = node.end_mark.index if node is not None else 0
        # The marks of a value with an anchor or a tag also hold those
        if (
            node is None
            or node.tag not in _VALUE_TAGS
            or not isinstance(node, yaml.ScalarNode)
            or node.style is not None
            or text[start:end] != node.value
        ):
            problems.append(path)
        else:
            places.append((start, end, _written(value)))
    if problems:
        raise Invalid(
            "main.yaml does not write a plain number of its own for "
            f"{', '.join(problems)}. It can be a default, computed from another key such "
            "as mean, written with a unit, or shared by an alias, an !include or a "
            "variable. Leave it out, or start a run with it"
        )
    for start, end, written in sorted(places, reverse=True):
        text = text[:start] + written + text[end:]
    return text


def _uses(root: Optional[yaml.Node]) -> Dict[int, int]:
    """How many places of the document hold each node, which is more than one with an
    alias."""
    uses: Dict[int, int] = {}
    waiting = [root]
    while waiting:
        node = waiting.pop()
        uses[id(node)] = uses.get(id(node), 0) + 1
        if uses[id(node)] > 1:
            continue
        if isinstance(node, yaml.MappingNode):
            waiting += [value for _, value in node.value]
        elif isinstance(node, yaml.SequenceNode):
            waiting += node.value
    return uses


def _node_of(
    root: Optional[yaml.Node], path: str, uses: Mapping[int, int]
) -> Optional[yaml.Node]:
    """The node of a registry path without its simulation, or None when the file does not
    write it, or uses it in a second place too."""
    word, _, rest = path.partition(".")
    if word == "breakdown":
        sections = _member(root, "resources", uses)
        for name, entry in _members(sections, rest, uses):
            breakdown = _member(entry, "breakdown", uses)
            found = _below(breakdown, rest[len(name) + 1 :], uses)
            if found is not None:
                return found
        return None
    if word not in _SECTIONS:
        return None
    return _below(_member(root, _SECTIONS[word], uses), rest, uses)


def _below(
    node: Optional[yaml.Node], path: str, uses: Mapping[int, int]
) -> Optional[yaml.Node]:
    if not path:
        return node
    for name, held in _members(node, path, uses):
        found = _below(held, path[len(name) + 1 :], uses)
        if found is not None:
            return found
    return None


def _member(
    node: Optional[yaml.Node], name: str, uses: Mapping[int, int]
) -> Optional[yaml.Node]:
    return next((held for key, held in _members(node, name, uses) if key == name), None)


def _members(
    node: Optional[yaml.Node], path: str, uses: Mapping[int, int]
) -> Iterator[Tuple[str, yaml.Node]]:
    """The keys of a mapping with which a path begins. A name can hold dots."""
    if not isinstance(node, yaml.MappingNode) or node.tag != f"{_STANDARD}map":
        return
    for key, held in node.value:
        name = key.value
        if isinstance(name, str) and uses[id(held)] == 1:
            if path == name or path.startswith(f"{name}."):
                yield name, held


def _written(value: Any) -> str:
    """A value as YAML 1.1 reads it back, which takes 1e+16 for text."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    return re.sub(r"^(-?\d+)e", r"\1.0e", repr(value))
