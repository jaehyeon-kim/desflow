"""Checks of the generators in a blueprint or a builder task, made before the run.

Each function returns the problems it finds as `(location, message)` pairs, where the
location is a path of keys inside the thing checked. A blueprint loader turns them
into errors with a file and line, and `SimulationContext.run` into `ValueError`s.
"""

import re
import weakref
from dataclasses import dataclass, replace
from pathlib import Path
from typing import (
    Any,
    Dict,
    Callable,
    Collection,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from pydantic import BaseModel

from desflow.core.expressions import Scope
from desflow.utils import mean_note, suggestion
from desflow.values.models import (
    template_fields,
    Attr,
    Entity,
    Expr,
    Fake,
    Format,
    Lookup,
    Object,
    Param,
    Previous,
    Repeat,
    Row,
    Sample,
    Upstream,
    Var,
    When,
    Gen,
    fake_methods,
)

Problem = Tuple[Tuple[Any, ...], str]
_FIELDS = ("null_rate", "unique", "omit_rate", "omit_when", "gen")


@dataclass(frozen=True)
class Place:
    """Where a value stands, which decides what its generators may read.

    Attributes:
        in_task (bool): Whether the place belongs to a task; `var` is refused
            elsewhere.
        services (Optional[Collection[str]]): The names of the model's services, or
            None to skip that check.
        base_dir (Optional[Path]): What a `row` file is relative to; None leaves the
            file unread.
        registry (Any): A registry to check `param` paths against, or None to skip.
        in_arrival (bool): Whether the place is a `vars`, `key` or `attributes` of an
            arrival: `var` reads the arrival's vars there, and `entity` is refused.
        run_scope (bool): Whether the place reads the run only, as an arrival's gap,
            count, stagger, `max_events` and `vars` do: the entity has no attributes
            yet, so `attr` is refused.
        in_repeat (bool): Whether the value is inside the `value` of a `repeat`,
            which a `lookup` with `distinct` needs.
        vars_known (bool): Whether the var names the place may read are known before
            the run. A `Template`'s are not: the task that renders it gives them, so
            a name it reads is not refused as unknown.
    """

    in_task: bool
    services: Optional[Collection[str]] = None
    base_dir: Optional[Path] = None
    registry: Any = None
    in_arrival: bool = False
    run_scope: bool = False
    in_repeat: bool = False
    vars_known: bool = True


# Every key of a task that holds a value (a generator, or a mapping of them), with
# whether the value is evaluated after the task's own waiting get, so that it may
# read `item.<field>`. The blueprint check and the Builder's `run()` check both read
# this one list, so a place added here is checked in both.
TASK_VALUE_PLACES: Tuple[Tuple[str, bool], ...] = (
    ("payload", True),
    ("set", True),
    ("set_args", True),
    ("vars_once", False),
    ("vars", True),
    ("finish_vars", True),
    ("on_start", True),
    ("spawn", True),
    ("interrupt", True),
    ("resume", True),
    ("on", True),
    ("listen", False),
    ("fail_reason", True),
    ("wait", False),
    ("open", False),
    ("service_time", True),
    ("patience", False),
    ("key", False),
    ("batch.size", False),
    ("batch.timeout", False),
    ("batch.close_when", False),
    ("put.item", True),
    ("decide.send", True),
)


def task_value_places(
    read: Callable[[str], Any],
) -> Iterator[Tuple[str, Tuple[str, ...], bool, Any]]:
    """Every value place of a task: its key, its location below the task, whether it
    is evaluated after the task's own get, and its value.

    Args:
        read: Gives the value of a place by its key (`put.item` for the item of a
            `put`), or None when the task has none.
    """
    for key, after in TASK_VALUE_PLACES:
        yield key, tuple(key.split(".")), after, read(key)


def children(
    node: Any, path: Tuple[Any, ...]
) -> Iterator[Tuple[Any, Tuple[Any, ...], bool]]:
    """Every value directly under `node`, with its path and whether it is the value of
    a mapping field (where `omit_rate` and `omit_when` apply).

    Args:
        node: The generator, or the value, to act on.
        path: Where the value is written, as a path of keys.
    """
    if isinstance(node, BaseModel):
        for name, field in type(node).model_fields.items():
            if name in _FIELDS:
                continue
            value = getattr(node, name)
            here = path + (field.alias or name,)
            if isinstance(value, Mapping) and not isinstance(node, Object):
                # The entries of `names`, `cases`, `options` and `kwargs` are not
                # fields of a mapping that is published, so nothing is left out of one
                for key, item in value.items():
                    yield item, here + (key,), False
            else:
                yield value, here, False
    elif isinstance(node, Mapping):
        for key, item in node.items():
            yield item, path + (key,), True
    elif isinstance(node, (list, tuple)):
        for index, item in enumerate(node):
            yield item, path + (index,), False


def generators_in(
    node: Any, kinds: Tuple[type, ...], path: Tuple[Any, ...] = ()
) -> Iterator[Tuple[Tuple[Any, ...], Any]]:
    """Every generator of the given kinds under a value, with where it is written.

    Args:
        node: The value: a generator, a mapping, a list or a constant.
        kinds: The generator classes to find.
        path: Where `node` is written.

    Yields:
        Tuple[Tuple[Any, ...], Any]: The place of the generator and the generator.
    """
    if isinstance(node, kinds):
        yield path, node
    for item, item_path, _ in children(node, path):
        yield from generators_in(item, kinds, item_path)


def lookup_cycle(gates: Mapping[str, Collection[str]]) -> Optional[List[str]]:
    """A cycle of tasks that look each other up, so none could start, or None.

    Args:
        gates: For each task, the tasks its `lookup` generators name.

    Returns:
        Optional[List[str]]: The tasks of the cycle, the first one repeated at the end.
    """
    done: Set[str] = set()

    def walk(name: str, trail: List[str]) -> Optional[List[str]]:
        if name in trail:
            return trail[trail.index(name) :] + [name]
        if name in done:
            return None
        for target in sorted(gates.get(name, ())):
            found = walk(target, trail + [name])
            if found:
                return found
        done.add(name)
        return None

    for task in sorted(gates):
        found = walk(task, [])
        if found:
            return found
    return None


def check_value(
    node: Any,
    path: Tuple[Any, ...],
    visible: Collection[str],
    place: Place,
    *,
    local: Collection[str] = (),
    mapping_field: bool = False,
) -> List[Problem]:
    """The problems of the generators under a value.

    Args:
        node: The value: a generator, a mapping, a list or a constant.
        path: Where it is written.
        visible: The var names a bare name or `var` may read here.
        place: Where the value stands.
        local: Names an enclosing `expr` or `format` defines for its own arguments.
        mapping_field: Whether `node` is the value of a mapping field.
    """
    found: List[Problem] = []
    names = set(visible) | set(local)
    if isinstance(node, Gen):
        if not mapping_field and (
            node.omit_rate is not None or node.omit_when is not None
        ):
            found.append(
                (
                    path,
                    "omit_rate and omit_when drop a field of a mapping, such as a "
                    "payload, so they belong on a generator that is the value of a "
                    "key there; a var, a list item or an argument cannot be left out",
                )
            )
        if node.omit_when is not None:
            # The run-only rule is checked on the generator, not on its `omit_when`
            found += _expression_names(
                node.omit_when,
                path + ("omit_when",),
                names,
                replace(place, run_scope=False),
            )
        inner = set(local)
        if isinstance(node, (Expr, Format)):
            inner |= set(node.names)
        found += _kind_problems(node, path, names, inner, place)
    repeated = replace(place, in_repeat=True) if isinstance(node, Repeat) else place
    for item, item_path, is_field in children(node, path):
        found += check_value(
            item,
            item_path,
            visible,
            repeated if item_path[-1] == "value" else place,
            local=local,
            mapping_field=is_field,
        )
    return found


def names_read(place: Any) -> Set[str]:
    """The bare names a value reads: those of an `Expression`, and every `var`, `expr`,
    `format` and `when` argument of a generator that is not defined by the generator
    itself.

    Args:
        place: An `Expression`, a generator, a mapping or list that holds one, or a
            constant.
    """
    from desflow.core.expressions import ANY_NAME, Expression

    if isinstance(place, Expression):
        return set(place.references["name"])
    found: Set[str] = set()
    if isinstance(place, Gen):
        own: Set[str] = set()
        texts: List[str] = []
        if place.omit_when is not None:
            texts.append(place.omit_when)
        if isinstance(place, Var):
            found.add(place.name)
        elif isinstance(place, Expr):
            texts.append(place.expr)
            own = set(place.names)
        elif isinstance(place, When):
            texts.append(place.condition)
        elif isinstance(place, Format):
            own = set(place.names)
            try:
                for field in template_fields(place.template):
                    found.add(field.split(".")[0].split("[")[0])
                # `{attr.<name>}` reads the entity, not a var
                found.discard("attr")
            except ValueError:
                pass
        for text in texts:
            try:
                found |= Expression(text, names=ANY_NAME).references["name"]
            except ValueError:
                pass
        found -= own
    for item, _, _ in children(place, ()):
        found |= names_read(item)
    return found


def _template_attribute_problems(
    node: Format, path: Tuple[Any, ...], fields: List[str], place: Place
) -> List[Problem]:
    """The problems of the `{attr...}` fields of a template: each reads one attribute,
    `{attr.<name>}`, and only where the entity has its attributes."""
    reads = [field for field in fields if field.split(".")[0].split("[")[0] == "attr"]
    if any(not field.startswith("attr.") for field in reads):
        return [
            (path + ("template",), "write {attr.<name>}, not {attr}, in a template")
        ]
    for field in reads:
        hidden = [part for part in re.split(r"[.\[\]]", field) if part.startswith("_")]
        if hidden:
            return [
                (
                    path + ("template",),
                    f"template field {{{field}}} reads '{hidden[0]}'; a template "
                    "reads no name that starts with _ through attr",
                )
            ]
    if place.run_scope:
        return [
            (
                path + ("template",),
                f"template {node.template!r} reads attr, but this place reads the run "
                "(level, users, queue, signal, registry, vars and t), not the entity "
                "or a task",
            )
        ]
    return []


def _expression_names(
    text: str,
    path: Tuple[Any, ...],
    known: Collection[str],
    place: Place,
) -> List[Problem]:
    from desflow.core.expressions import ANY_NAME, CONSTANTS, Expression

    try:
        parsed = Expression(text, names=ANY_NAME)
    except ValueError as exc:
        return [(path, str(exc))]
    unknown = (
        parsed.references["name"] - set(known) - set(CONSTANTS)
        if place.vars_known
        else set()
    )
    found = [(path, _unknown_name(name, known)) for name in sorted(unknown)]
    outside = parsed.outside_run(names=False) if place.run_scope else None
    if outside:
        found.append(
            (
                path,
                f"'{text}' reads {outside}, but this place reads the run (level, "
                "users, queue, signal, registry, vars and t), not the entity or a "
                "task",
            )
        )
    return found


def _unknown_name(name: str, known: Collection[str]) -> str:
    where = (
        "no var of this task has a value here yet"
        if not known
        else f"the names here are {', '.join(sorted(known))}"
    )
    return f"'{name}' is not a var that has a value here; {where}" + suggestion(
        name, known
    )


def _kind_problems(
    node: Gen,
    path: Tuple[Any, ...],
    names: Collection[str],
    local: Collection[str],
    place: Place,
) -> List[Problem]:
    found: List[Problem] = []
    known = set(names) | set(local)
    if isinstance(node, Attr) and place.run_scope:
        found.append(
            (
                path,
                f"attr '{node.name}': this place reads the run, and the entity has "
                "no attributes yet",
            )
        )
    elif isinstance(node, Previous):
        if not place.in_task:
            found.append(
                (
                    path,
                    "previous reads the last finished payload of the task it is "
                    "written in, so it stands in a task; there is none here",
                )
            )
    elif isinstance(node, Upstream):
        if not place.in_task:
            found.append(
                (
                    path,
                    "upstream reads the payload of the task that routed to this one, "
                    "so it stands in a task; there is none here",
                )
            )
    elif isinstance(node, Lookup):
        if node.distinct and not place.in_repeat:
            found.append(
                (
                    path + ("distinct",),
                    "distinct draws without replacement within one repeat, so the "
                    "lookup stands inside the value of a repeat",
                )
            )
    elif isinstance(node, Entity):
        if not place.in_task:
            found.append(
                (
                    path,
                    "entity is the key of the entity a task runs for; there is no "
                    "task here"
                    + (
                        ", and the key is made in this place"
                        if place.in_arrival
                        else ""
                    ),
                )
            )
    elif isinstance(node, Var):
        if not (place.in_task or place.in_arrival):
            found.append(
                (path, f"var '{node.name}': vars belong to a task; there is none here")
            )
        elif place.in_arrival and not place.in_task and not names:
            found.append(
                (
                    path,
                    f"var '{node.name}': vars belong to a task or to the vars of "
                    f"an arrival; this arrival has none",
                )
            )
        elif place.vars_known and node.name not in names:
            found.append((path + ("name",), _unknown_name(node.name, names)))
    elif isinstance(node, Expr):
        for name in sorted(set(node.names) & set(names)):
            found.append(
                (
                    path + ("names", name),
                    f"'{name}' is also a var of this task; a name here may not "
                    "take the name of a var",
                )
            )
        found += _expression_names(node.expr, path + ("expr",), known, place)
    elif isinstance(node, When):
        found += _expression_names(node.condition, path + ("condition",), known, place)
    elif isinstance(node, Format):
        try:
            fields = list(template_fields(node.template))
        except ValueError as exc:
            return [(path + ("template",), f"template {node.template!r}: {exc}")]
        for field in fields:
            head, *parts = re.split(r"[.\[\]]+", field)
            hidden = [part for part in parts if part.startswith("_")]
            if hidden and (head != "attr" or "attr" in node.names):
                found.append(
                    (
                        path + ("template",),
                        f"template field {{{field}}} reads '{hidden[0]}'; a template "
                        "reads no name that starts with _ inside a value",
                    )
                )
        heads = {field.split(".")[0].split("[")[0] for field in fields}
        for head in sorted(heads):
            if head == "attr" and "attr" in node.names:
                continue  # a `names` entry called attr wins, as it did before 1.3.0
            if head == "attr":
                found += _template_attribute_problems(node, path, fields, place)
            elif head == "" or head.isdigit():
                found.append(
                    (path + ("template",), "write {name}, not {} or {0}, in a template")
                )
            elif place.vars_known and head not in known:
                found.append((path + ("template",), _unknown_name(head, known)))
    elif isinstance(node, Fake):
        found += _fake_problems(node, path)
    elif isinstance(node, Sample):
        if node.service is not None and place.services is not None:
            if node.service not in place.services:
                found.append(
                    (
                        path + ("service",),
                        f"sample names service '{node.service}', "
                        + (
                            "which is not under services"
                            + suggestion(node.service, place.services)
                        ),
                    )
                )
    elif isinstance(node, Param):
        if place.registry is not None:
            try:
                place.registry.get(node.path)
            except KeyError:
                found.append(
                    (
                        path + ("path",),
                        f"'{node.path}' is not a registry path"
                        f"{mean_note(node.path, place.registry.paths())}. "
                        "Paths look like "
                        "Shop.resources.<name>.current_cap or Shop.arrival.<name>.rate",
                    )
                )
    elif isinstance(node, Row) and place.base_dir is not None:
        problem = load_rows(node, place.base_dir)
        if problem is not None:
            found.append((path + ("file",), problem))
    return found


def _fake_problems(node: Fake, path: Tuple[Any, ...]) -> List[Problem]:
    try:
        from faker import Faker
    except ImportError:
        return [
            (
                path,
                "gen fake needs the Faker package; install it with "
                "pip install 'desflow[fake]'",
            )
        ]
    try:
        faker = Faker(node.locale)
    except (AttributeError, ValueError, ImportError) as exc:
        return [
            (path + ("locale",), f"locale {node.locale!r} is not one Faker has: {exc}")
        ]
    methods = fake_methods(faker)
    if node.method not in methods:
        return [
            (
                path + ("method",),
                f"Faker has no method '{node.method}'"
                + suggestion(node.method, sorted(methods)),
            )
        ]
    return []


class _Table(List[Dict[str, Any]]):
    """The rows of one file, which the generators that read the file share."""


# The files read, while a generator still holds their rows. A file that has changed
# since is another entry
_TABLES: "weakref.WeakValueDictionary[Tuple[str, int, int], _Table]" = (
    weakref.WeakValueDictionary()
)


def _table(path: Path) -> _Table:
    """The rows of a file, read once for all the generators that use it."""
    from desflow.core.replay import plain_value, read_records

    stat = path.stat()
    key = (str(path.resolve()), stat.st_mtime_ns, stat.st_size)
    found = _TABLES.get(key)
    if found is None:
        found = _Table(
            {name: plain_value(value) for name, value in record.items()}
            for record in read_records(path)
        )
        _TABLES[key] = found
    return found


def load_rows(node: Row, base_dir: Path) -> Optional[str]:
    """Reads the file of a `row` generator into the node.

    Args:
        node: The generator, or the value, to act on.
        base_dir: The folder a relative file name is read from.

    Returns:
        Optional[str]: The problem, or None when the rows were read.
    """
    from desflow.core.expressions import ANY_NAME, Expression

    path = Path(node.file)
    if not path.is_absolute():
        path = base_dir / path
    if node._rows is not None:
        return None
    if path.suffix.lower() not in (".csv", ".parquet"):
        return f"{node.file} must be a .csv or .parquet file"
    if not path.is_file():
        return f"{node.file} does not exist (looked for {path})"
    try:
        rows: List[Dict[str, Any]] = _table(path)
    except ImportError:
        return (
            f"{node.file} is a Parquet file, which needs the parquet extra: "
            "pip install 'desflow[parquet]'"
        )
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        return f"{node.file} cannot be read: {exc}"
    if node.where is not None:
        try:
            expression = Expression(node.where, names=ANY_NAME)
            rows = [row for row in rows if expression.evaluate(Scope(names=row))]
        except ValueError as exc:
            return f"where cannot be read over the columns of {node.file}: {exc}"
    if not rows:
        return f"{node.file} has no rows" + (
            f" where {node.where}" if node.where is not None else ""
        )
    if node.weight is not None and node.weight not in rows[0]:
        return f"{node.file} has no column '{node.weight}' for the weights"
    node._rows = rows
    return None


def task_value_problems(
    *,
    vars_once: Mapping[str, Any],
    vars: Mapping[str, Any],
    on_start: Mapping[str, Any],
    finish_vars: Mapping[str, Any],
    others: Mapping[str, Any],
    wait_values: Mapping[Tuple[Any, ...], Any],
    services: Optional[Collection[str]] = None,
    base_dir: Optional[Path] = None,
    registry: Any = None,
    early_end: bool = False,
    service_time: Any = None,
) -> List[Problem]:
    """The problems of every value a task holds.

    Args:
        vars_once, vars, on_start, finish_vars: The task's keys of those names.
        others: The values read after the vars, by the key they are written under:
            `payload`, `set`, `interrupt`, `on`, `listen` and `fail_reason`.
        wait_values: The values read before the vars have a value, by their path
            inside the task: a wait timeout's delay and value, a patience and a key.
        service_time: The task's `service_time` when it is a generator. It may read
            every var, which get their value when it is read.
        services: As for `Place`.
        base_dir: As for `Place`.
        registry: As for `Place`.
        early_end: Whether the task can end before its `vars` have a value: it has a
            `patience`, a `balk`, a `wait`, `on_interrupt: abandon` or a resource with
            a `queue_limit`. Its `on:` actions then run with the `vars_once` names
            only, because they run on those paths too.
    """
    place = Place(in_task=True, services=services, base_dir=base_dir, registry=registry)
    found: List[Problem] = []
    once: List[str] = []
    for name, value in vars_once.items():
        found += check_value(value, ("vars_once", name), once, place)
        once.append(name)
    seen = list(once)
    for name, value in vars.items():
        found += check_value(value, ("vars", name), seen, place)
        seen.append(name)
    for name, value in on_start.items():
        found += check_value(value, ("on_start", name), seen, place, mapping_field=True)
    if service_time is not None:
        found += check_value(service_time, ("service_time",), seen, place)
    after = list(seen)
    for name, value in finish_vars.items():
        found += check_value(value, ("finish_vars", name), after, place)
        after.append(name)
    for key, value in others.items():
        # An `on:` action runs when the task ends early too, and no var has a value
        # then; the other keys are read only when the task finishes
        visible = once if (key == "on" and early_end) else after
        found += check_value(value, (key,), visible, place)
    for where, value in wait_values.items():
        found += check_value(value, where, once, place)
    return found
