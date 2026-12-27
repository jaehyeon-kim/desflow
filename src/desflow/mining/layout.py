"""Turns a process tree into the tasks of a blueprint, each with what follows it."""

import re
from dataclasses import dataclass
from typing import (
    Any,
    Collection,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from desflow.mining.rules import Rule
from desflow.mining.tree import Kind, Node


@dataclass(frozen=True)
class Decided:
    """Tasks that are chosen by conditions: each condition with its task, and the task
    when none holds."""

    when: Tuple[Tuple[str, str], ...]
    default: str


# What follows a block: nothing, one task, tasks with the weight of each, or conditions
Next = Optional[Union[str, Dict[str, int], Decided]]
# A rule names one branch when at least this share of its cases took it
_CLEAR = 0.95


@dataclass(frozen=True)
class Layout:
    """The tasks of a blueprint, without their services and resources.

    Attributes:
        first: The task that every entity starts with.
        tasks: Each task as a blueprint holds it: its `payload`, and its `next` or `wait`.
        names: The task of each activity of the log.
        delays: The task of the delay before an activity, by the activity.
    """

    first: str
    tasks: Dict[str, Dict[str, Any]]
    names: Dict[str, str]
    delays: Dict[str, str]


def plain_name(text: str) -> str:
    """The text in lower case, with `_` for whatever is not a letter or a digit.

    Args:
        text: The name of an activity.
    """
    name = re.sub(r"\W+", "_", text.strip().lower()).strip("_")
    return f"_{name}" if not name or name[0].isdigit() else name


def plain_names(texts: Iterable[str]) -> Dict[str, str]:
    """A name of its own for each text; one that is taken already gets a number.

    Args:
        texts: The names of the activities.
    """
    found: Dict[str, str] = {}
    taken: Set[str] = set()
    for text in texts:
        name = free_name(plain_name(text), taken)
        taken.add(name)
        found[text] = name
    return found


def free_name(name: str, taken: Collection[str]) -> str:
    """The name, with a number when it is taken already.

    Args:
        name: The name.
        taken: The names that are taken.
    """
    number, free = 1, name
    while free in taken:
        number += 1
        free = f"{name}_{number}"
    return free


def lay_out(
    tree: Node,
    places: Optional[Mapping[str, float]] = None,
    *,
    rules: Optional[Mapping[int, Sequence[Rule]]] = None,
    delayed: Collection[str] = (),
    names: Optional[Mapping[str, str]] = None,
    taken: Collection[str] = (),
) -> Layout:
    """
    Writes a process tree as tasks.

    A task that only routes has a null payload, so it publishes no finished event and is
    not an activity of the simulated log.

    Args:
        tree: The process tree, with how often the log passes through each block.
        places: The mean place of each activity in its case. Of two parallel branches
            that ask for one resource at the same moment, the first that is listed is
            served first, so the branches are listed in the order the log shows.
        rules: The rules of each choice that has them, and of each loop, by the `id` of
            its node.
        delayed: The activities that a delay comes before.
        names: The task of each activity, for a tree whose tasks stand beside others.
        taken: The names of the other tasks.

    Returns:
        Layout: The tasks.
    """
    if names is None:
        names = plain_names(sorted(tree.activities()))
    own = {name: names[name] for name in sorted(tree.activities())}
    others = {*names.values(), *taken}
    return _Writer(tree, places or {}, rules or {}, delayed, own, others).layout()


class _Writer:
    def __init__(
        self,
        tree: Node,
        places: Mapping[str, float],
        rules: Mapping[int, Sequence[Rule]],
        delayed: Collection[str],
        names: Dict[str, str],
        taken: Set[str],
    ):
        self._tree = tree
        self._places = places
        self._rules = rules
        self._names = names
        # The names of the activities are taken before any routing task has one
        self._taken = taken
        self._delays: Dict[str, str] = {}
        for activity in sorted(delayed):
            name = free_name(f"delay_{self._names[activity]}", self._taken)
            self._taken.add(name)
            self._delays[activity] = name
        self._tasks: Dict[str, Dict[str, Any]] = {}

    def layout(self) -> Layout:
        first = self._one(self._write(self._tree, None), "start") or self._route("end")
        order = _reading_order(first, self._tasks)
        tasks = {name: self._tasks[name] for name in order}
        return Layout(first, tasks, self._names, self._delays)

    def _add(self, name: str, body: Dict[str, Any], after: Next) -> str:
        self._tasks[name] = {**body, **_next(after)}
        return name

    def _route(self, name: str, after: Next = None, **body: Any) -> str:
        """Adds a task that takes no time and publishes nothing."""
        free = free_name(name, self._taken)
        self._taken.add(free)
        return self._add(free, {"payload": None, **body}, after)

    def _one(self, after: Next, name: str = "choose") -> Optional[str]:
        """One task for what follows. Weights get a task of their own, so a block with
        several last tasks has them once."""
        if isinstance(after, Decided):
            return self._route(name, after)
        if not isinstance(after, dict):
            return after
        positive = [target for target, count in after.items() if count > 0]
        return positive[0] if len(positive) == 1 else self._route(name, after)

    def _write(self, node: Node, after: Next) -> Next:
        """Adds the tasks of a block that `after` follows, and returns what an entity
        does to begin the block."""
        if node.kind is Kind.SILENT:
            return after
        if node.kind is Kind.ACTIVITY:
            return self._activity(node.name, after)
        if node.kind is Kind.SEQUENCE:
            for child in reversed(node.children):
                after = self._write(child, after)
            return after
        if node.kind is Kind.CHOICE:
            return self._choice(node, after)
        if node.kind is Kind.PARALLEL:
            return self._parallel(node, after)
        if node.kind is Kind.LOOP:
            return self._loop(node, after)
        return self._any_order(node, after)

    def _activity(self, activity: str, after: Next) -> str:
        """Adds the task of an activity, and returns the first task to do for it."""
        name = self._names[activity]
        self._add(name, {"payload": {"activity": activity}}, after)
        delay = self._delays.get(activity)
        if delay is None:
            return name
        return self._add(delay, {"service": delay, "payload": None}, name)

    def _choice(self, node: Node, after: Next) -> Next:
        end = self._one(after)
        firsts: Dict[int, str] = {}
        weights: Dict[str, int] = {}
        for place, child in enumerate(node.children):
            if child.count == 0:
                continue
            first = self._one(self._write(child, end)) or self._route("end")
            firsts[place] = first
            weights[first] = weights.get(first, 0) + child.count
        return self._decided(node, firsts, _CLEAR) or weights

    def _decided(
        self, node: Node, firsts: Mapping[int, str], clear: float
    ) -> Optional[Decided]:
        """The conditions of a choice, or None when it has none. A rule names one branch
        when it has at least the share `clear` of the rule's cases."""
        rules = self._rules.get(id(node), ())
        if not rules or not all(set(rule.counts) <= set(firsts) for rule in rules):
            return None
        *when, default = [
            (each.condition, self._target(each, firsts, clear)) for each in rules
        ]
        return Decided(tuple(when), default[1])

    def _target(self, rule: Rule, firsts: Mapping[int, str], clear: float) -> str:
        most = max(rule.counts, key=lambda place: rule.counts[place])
        if rule.counts[most] >= clear * sum(rule.counts.values()):
            return firsts[most]
        weights: Dict[str, int] = {}
        for place, count in rule.counts.items():
            weights[firsts[place]] = weights.get(firsts[place], 0) + count
        target = self._one(weights)
        assert target is not None  # there are weights
        return target

    def _parallel(self, node: Node, after: Next) -> str:
        def place(child: Node) -> float:
            places = [self._places.get(name, 0.0) for name in child.activities()]
            return sum(places) / len(places)

        # A branch ends with its last task, and the task that waits goes on
        firsts = [
            self._one(self._write(child, None)) or self._route("end")
            for child in sorted(node.children, key=place)
        ]
        branches = {first: {"task": first} for first in firsts}
        return self._route("together", after, wait={"all": branches})

    def _loop(self, node: Node, after: Next) -> Next:
        body, redo = node.children
        leave = self._one(after) or self._route("end")
        # The body's last task names the first task of the redo part, which is written
        # after the body because it names the body's first task
        again = self._route("again")
        # A case could go round for ever without the share of those that left
        after = self._decided(node, {0: leave, 1: again}, 1.0)
        first = self._one(
            self._write(body, after or {leave: node.count, again: redo.count})
        )
        assert first is not None  # the body ends with weights
        self._tasks[again].update(_next(self._write(redo, first)))
        self._skip(again)
        return first

    def _skip(self, name: str) -> None:
        """Takes out a routing task that names one task, and names that one instead."""
        target = self._tasks[name].get("next")
        if not isinstance(target, str) or target == name:
            return
        del self._tasks[name]
        for task in self._tasks.values():
            following = task.get("next")
            if following == name:
                task["next"] = target
            elif isinstance(following, dict) and name in following.get("weights", {}):
                weights = following["weights"]
                count = weights.pop(name)
                weights[target] = weights.get(target, 0) + count
            elif isinstance(following, dict) and "when" in following:
                for rule in following["when"]:
                    rule["task"] = target if rule["task"] == name else rule["task"]
                if following["default"] == name:
                    following["default"] = target

    def _any_order(self, node: Node, after: Next) -> Next:
        end = self._one(after)
        if end is None and any(not second for _, second in node.follows):
            end = self._route("end")
        weights: Dict[str, Dict[str, int]] = {}
        for (first, second), count in sorted(node.follows.items()):
            target = self._delays.get(second, self._names[second]) if second else end
            assert target is not None
            weights.setdefault(first, {})[target] = count
        for name in sorted(node.activities()):
            self._activity(name, weights[name])
        return weights[""]


def _next(after: Next) -> Dict[str, Any]:
    if after is None:
        return {}
    if isinstance(after, str):
        return {"next": after}
    if isinstance(after, Decided):
        rules = [{"condition": test, "task": task} for test, task in after.when]
        return {"next": {"when": rules, "default": after.default}}
    positive = {name: count for name, count in after.items() if count > 0}
    if len(positive) == 1:
        return {"next": next(iter(positive))}
    return {"next": {"weights": positive}}


def following(task: Mapping[str, Any]) -> List[str]:
    """The tasks that a task names: its branches, then what comes next.

    Args:
        task: The task, as a blueprint holds it.
    """
    found = [branch["task"] for branch in task.get("wait", {}).get("all", {}).values()]
    after = task.get("next")
    if isinstance(after, str):
        found.append(after)
    elif after is not None and "when" in after:
        found += [rule["task"] for rule in after["when"]] + [after["default"]]
    elif after is not None:
        found += after["weights"]
    return found


def _reading_order(first: str, tasks: Dict[str, Dict[str, Any]]) -> Tuple[str, ...]:
    """The tasks in the order an entity can reach them, each named once."""
    seen: Dict[str, None] = {}
    waiting = [first]
    while waiting:
        name = waiting.pop(0)
        if name not in seen:
            seen[name] = None
            waiting += following(tasks[name])
    return tuple(seen)
