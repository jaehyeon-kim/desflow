"""The parts of a case that have a flow of their own, such as the items of an order.

In the log of the cases, everything that the items of a case do is one activity, from the
first of their activities to the last. In the blueprint it is a task that waits for one
child flow for each item.
"""

import re
from collections import Counter
from dataclasses import dataclass, replace
from typing import (
    AbstractSet,
    Any,
    Collection,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
)

from desflow.mining.events import Activity, EventLog, Items
from desflow.mining.generators import write_fields
from desflow.mining.fields import Records, describe
from desflow.mining.layout import Layout, free_name, plain_name
from desflow.mining.miner import Order
from desflow.mining.numbers import enabled_times
from desflow.mining.payloads import Payloads
from desflow.mining.rules import Attributes

# The most different numbers of items that are written one by one
_NUMBERS = 20
# What a priority calls the attribute of an item, beside those of its case
ITEM = "arg."


@dataclass(frozen=True)
class Part:
    """The flow of one kind of item.

    Attributes:
        kind: The kind, as the log names it.
        group: The activity that stands for all items of a case in the order of the case.
        order: The order of the activities of an item.
        layout: Its tasks.
        attributes: The attributes of the items.
        payloads: The other columns of their activities, or None when they are left out.
        count: The attribute of the case with the number of its items.
        number: The argument with the number of an item.
        begin: The task that draws the values of an item, or None when it has none.
        counts: How many cases have each number of items.
    """

    kind: str
    group: str
    order: Order
    layout: Layout
    attributes: Attributes
    payloads: Optional[Payloads]
    count: str
    number: str
    begin: Optional[str]
    counts: Mapping[int, int]

    @property
    def first(self) -> str:
        """The task that every item starts with."""
        return self.begin or self.layout.first

    @property
    def key(self) -> str:
        """The expression for the key of an item: that of its case, and its number."""
        name = plain_name(self.kind)
        return f"process.key + '-{name}-' + str(arg.{self.number})"


# The log


def group_names(*logs: EventLog) -> Dict[str, str]:
    """
    The activity that stands for all items of a case, for each kind of item.

    Args:
        logs: The logs that get such activities.
    """
    kinds = dict.fromkeys(kind for log in logs for kind in log.items.kinds.values())
    names = {each.name for log in logs for each in log.activities}
    return {kind: free_name(kind, names) for kind in kinds}


def with_groups(log: EventLog, groups: Mapping[str, str]) -> EventLog:
    """
    The log with one more activity in each case for all its items of a kind, from the
    first of their activities to the last.

    Args:
        log: The log.
        groups: The name of the activity of each kind.
    """
    spans: Dict[Tuple[str, str], Tuple[float, float]] = {}
    for each in log.activities:
        kind = log.items.kinds.get(each.name)
        if kind is not None:
            at = log.owner(each.case), kind
            first, last = spans.get(at, (each.began, each.end))
            spans[at] = min(first, each.began), max(last, each.end)
    added = tuple(
        Activity(case, groups[kind], end=last, start=first)
        for (case, kind), (first, last) in spans.items()
    )
    return replace(log, activities=log.activities + added) if added else log


def of_cases(log: EventLog) -> EventLog:
    """
    The activities that the cases do themselves, with those that stand for their items.

    Args:
        log: The log.
    """
    kinds = log.items.kinds
    if not kinds:
        return log
    own = tuple(each for each in log.activities if each.name not in kinds)
    return replace(log, activities=own)


def of_items(log: EventLog, kind: str) -> EventLog:
    """
    The activities of one kind of item.

    Args:
        log: The log.
        kind: The kind.
    """
    kinds = log.items.kinds
    own = tuple(each for each in log.activities if kinds.get(each.name) == kind)
    return replace(log, activities=own)


def beside(
    log: EventLog, groups: Collection[str], share: float
) -> AbstractSet[FrozenSet[str]]:
    """
    The activities that a case does while its items are at work. One without a start
    counts when it ends between the first and the last end of the items.

    Args:
        log: The log of the cases.
        groups: The activities that stand for items.
        share: The share of the cases of the rarer one above which a pair is returned.
    """
    counts: Counter[str] = Counter()
    found: Counter[FrozenSet[str]] = Counter()
    for case in log.cases().values():
        counts.update({each.name for each in case})
        spans = [each for each in case if each.name in groups]
        found.update(
            {
                frozenset((span.name, each.name))
                for span in spans
                for each in case
                if each.name != span.name
                and each.began < span.end
                and each.end > span.began
            }
        )
    return frozenset(
        pair
        for pair, count in found.items()
        if count > share * min(counts[name] for name in pair)
    )


def with_enabled(
    log: EventLog,
    groups: Mapping[str, str],
    parallel: AbstractSet[FrozenSet[str]],
) -> EventLog:
    """
    Gives the first activity of each item the time at which the case was ready for it.

    Args:
        log: The log, with the activities that stand for items.
        groups: The names of those.
        parallel: The pairs of activities that do not wait for each other.
    """
    if not groups:
        return log
    ready = {
        (each.case, each.name): moment
        for each, moment in zip(
            log.activities, enabled_times(log, set(parallel)), strict=True
        )
        if each.name in groups.values()
    }
    seen: Set[str] = set()
    activities: List[Activity] = []
    for each in log.activities:
        kind = log.items.kinds.get(each.name)
        if kind is not None and each.case not in seen:
            seen.add(each.case)
            moment = ready[log.owner(each.case), groups[kind]]
            if each.enabled is None and moment is not None:
                each = replace(each, enabled=min(moment, each.began))
        activities.append(each)
    return replace(log, activities=tuple(activities))


def with_spans(
    log: EventLog, guessed: FrozenSet[int], groups: Mapping[str, str]
) -> Tuple[EventLog, FrozenSet[int]]:
    """
    Lets the activities that stand for items begin with the estimated start of the first
    item.

    Args:
        log: The log with estimated starts.
        guessed: The places in it of the activities whose start is not known.
        groups: The names of the activities that stand for items.

    Returns:
        Tuple[EventLog, FrozenSet[int]]: The log, and the places that are not known.
    """
    if not groups:
        return log, guessed
    first: Dict[Tuple[str, str], float] = {}
    for each in log.activities:
        kind = log.items.kinds.get(each.name)
        if kind is not None:
            at = log.owner(each.case), groups[kind]
            first[at] = min(first.get(at, each.began), each.began)
    moved = [
        replace(each, start=first.get((each.case, each.name), each.start))
        for each in log.activities
    ]
    order = sorted(range(len(moved)), key=lambda place: moved[place].began)
    return (
        replace(log, activities=tuple(moved)),
        frozenset(n for n, place in enumerate(order) if place in guessed),
    )


_END = re.compile(r"[\W_]+[^\W_]*$")


def with_items(log: EventLog, kinds: Mapping[str, str]) -> EventLog:
    """
    Finds the items in the records of a run, whose keys begin with that of their case.

    Args:
        log: The records.
        kinds: The kind of item that does each activity which no case does itself.
    """
    if not kinds or log.items.kinds:
        return log
    known = {each.case for each in log.activities if each.name not in kinds}
    cases = {
        each.case: _case_of(each.case, known)
        for each in log.activities
        if each.name in kinds
    }
    return replace(log, items=Items(kinds, cases))


def _case_of(key: str, known: Collection[str]) -> str:
    """The longest part from the start of a key that is a case, or else the key without
    its kind and number."""
    found = key
    while found and found not in known:
        shorter = _END.sub("", found)
        found = shorter if shorter != found else ""
    return found or re.sub(r"-\w+-\d+$", "", key)


# The attributes


def with_case_attributes(
    log: EventLog, cases: Attributes, parts: Mapping[str, Attributes]
) -> Attributes:
    """
    The attributes by which a pool can serve what cases and items ask for. An item has
    those of its case too, and its own begin with `arg.`.

    Args:
        log: The log.
        cases: The attributes of the cases.
        parts: The attributes of each kind of item.
    """
    if not parts:
        return cases
    shares = dict(cases.shares)
    values = dict(cases.cases)
    for each in parts.values():
        shares |= {f"{ITEM}{name}": counts for name, counts in each.shares.items()}
        for item, own in each.cases.items():
            values[item] = {
                **cases.cases.get(log.owner(item), {}),
                **{f"{ITEM}{name}": value for name, value in own.items()},
            }
    return replace(cases, shares=shares, cases=values)


def count_items(log: EventLog, kind: str) -> Dict[int, int]:
    """
    How many cases have each number of items, among those that have any.

    Args:
        log: The log.
        kind: The kind of item.
    """
    items = {
        each.case for each in log.activities if log.items.kinds.get(each.name) == kind
    }
    sizes = Counter(log.owner(item) for item in items)
    return dict(sorted(Counter(sizes.values()).items()))


def write_count(counts: Mapping[int, int]) -> Any:
    """
    The generator of the number of items of a case.

    Args:
        counts: How many cases have each number.
    """
    if len(counts) == 1:
        return next(iter(counts))
    if len(counts) <= _NUMBERS:
        return {"gen": "weighted", "options": dict(counts)}
    raw = [size for size, count in counts.items() for _ in range(count)]
    records = Records([str(place) for place in range(len(raw))])
    return write_fields([describe(("count",), raw, records)]).values["count"]


# The tasks


def wait_for(part: Part) -> Dict[str, Any]:
    """
    The wait for the items of a case.

    Args:
        part: The flow of the items.
    """
    args = {part.number: {"gen": "expr", "expr": "each.index + 1"}}
    branch = {"task": part.first, "args": args}
    return {
        "all": {plain_name(part.kind): {"each": f"attr.{part.count}", "branch": branch}}
    }


def begin_task(part: Part) -> Dict[str, Any]:
    """
    The task that draws the values which an item has from its start.

    Args:
        part: The flow of the items.
    """
    drawn: Mapping[str, Any]
    if part.payloads is not None:
        drawn = part.payloads.arrival
    else:
        shares = part.attributes.shares
        drawn = {
            "attributes": {
                name: {"gen": "weighted", "options": dict(counts)}
                for name, counts in shares.items()
            }
        }
    task: Dict[str, Any] = {"payload": None}
    if drawn.get("vars"):
        task["vars"] = {k: for_item(v, part) for k, v in drawn["vars"].items()}
    task["set_args"] = {k: for_item(v, part) for k, v in drawn["attributes"].items()}
    return {**task, "next": part.layout.first}


def item_task(task: Mapping[str, Any], part: Part) -> Dict[str, Any]:
    """
    A task as one of the flow of an item. The child flows of a case share the attributes
    of the case, so the values of an item are arguments of its flow.

    Args:
        task: The task, written for a case.
        part: The flow of the items.
    """
    found: Dict[str, Any] = {}
    for name, value in task.items():
        if name == "attributes":
            continue
        if name == "set":
            found["set_args"] = {k: for_item(v, part) for k, v in value.items()}
        elif name == "vars":
            found["vars"] = {k: for_item(v, part) for k, v in value.items()}
        elif name == "payload" and value is not None:
            read = {
                each: {"gen": "expr", "expr": f"arg.{each}"}
                for each in task.get("attributes", ())
            }
            found["payload"] = {**for_item(value, part), **read}
        elif name == "next" and isinstance(value, Mapping) and "when" in value:
            rules = [
                {**rule, "condition": of_item(rule["condition"])}
                for rule in value["when"]
            ]
            found["next"] = {**value, "when": rules}
        elif name == "wait":
            # A flow that a flow waits for has no arguments of its own
            branches = value["all"].items()
            shared = {key: {**each, "share_args": True} for key, each in branches}
            found["wait"] = {"all": shared}
        else:
            found[name] = value
    if found.get("payload") is not None:
        found = {"key": {"gen": "expr", "expr": part.key}, **found}
    return found


_READS = re.compile(r"""'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|\battr\.""")


def of_item(expression: str) -> str:
    """
    An expression that reads the arguments of a flow in place of attributes.

    Args:
        expression: The expression. A text inside it stays as it is.
    """
    return _READS.sub(
        lambda found: ITEM if found[0] == "attr." else found[0], expression
    )


# What holds values of the log, and no generator
_VALUES = ("options", "kwargs", "format")


def for_item(value: Any, part: Part) -> Any:
    """
    A value of a task with the arguments of an item in place of attributes.

    Args:
        value: A generator, or a value with generators inside it.
        part: The flow of the items.
    """
    if isinstance(value, list):
        return [for_item(each, part) for each in value]
    if not isinstance(value, Mapping):
        return value
    gen = value.get("gen")
    if not isinstance(gen, str):
        return {name: for_item(each, part) for name, each in value.items()}
    if gen == "literal":
        return dict(value)
    found: Dict[str, Any] = {}
    if gen == "attr":
        found = {"gen": "expr", "expr": f"{ITEM}{value['name']}"}
    elif gen == "entity":
        found = {"gen": "expr", "expr": part.key}
    done = {"attr": ("gen", "name"), "entity": ("gen",)}.get(gen, ())
    for name, each in value.items():
        if name in done:
            continue
        if name in ("expr", "omit_when") and isinstance(each, str):
            found[name] = of_item(each)
        elif name in ("fields", "cases") and isinstance(each, Mapping):
            found[name] = {key: for_item(one, part) for key, one in each.items()}
        elif name in ("cases", "choices"):
            found[name] = [
                {**one, "value": for_item(one["value"], part)} for one in each
            ]
        elif name in _VALUES:
            found[name] = each
        else:
            found[name] = for_item(each, part)
    return found
