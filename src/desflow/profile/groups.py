"""Sorts the functions of a profile by the part of a run that they belong to.

A function belongs to a part by the package it is in, so a new or a moved function is
sorted without a change here. The time of a function that belongs to no part, such as one
of Python or of NumPy, goes to the functions that call it.
"""

import ast
import cProfile
import pstats
import sysconfig
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

import simpy

from desflow.core import environment

LOOP = "event loop"
RESOURCES = "resources"
TASKS = "tasks and arrivals"
VALUES = "values"
RECORDS = "records"
STATISTICS = "statistics"
CHANGES = "changes"
MODEL = "code of the model"
REST = "rest"

# The part of each package of desflow, and of the modules of `core`, which serve several
_PACKAGES = {
    "resources": RESOURCES,
    "builder": TASKS,
    "values": VALUES,
    "models": VALUES,
    "connectors": RECORDS,
    "split": CHANGES,
    "core.families": TASKS,
    "core.streams": TASKS,
    "core.replay": TASKS,
    "core.sampler": VALUES,
    "core.draws": VALUES,
    "core.expressions": VALUES,
    "core.registry": VALUES,
    "core.sinks": RECORDS,
    "core.faults": RECORDS,
    "core.statistics": STATISTICS,
    "core.visits": STATISTICS,
}
# The classes that `core.environment` combines and that are no part of the event loop
_CLASSES = {
    "EgressMixIn": RECORDS,
    "StatisticsMixIn": STATISTICS,
    "RegistryMixIn": VALUES,
}

# How many calls deep Python's own functions are followed up to desflow or the model
_DEPTH = 20
# What Python calls a function without a name. Before 3.12 each comprehension is one
_NAMELESS = ("<genexpr>", "<listcomp>", "<dictcomp>", "<setcomp>", "<lambda>")

# A function as `pstats` names it: its file, its first line and its name
Function = Tuple[str, int, str]
Shares = Dict[str, float]


@dataclass(frozen=True)
class Step:
    """What one function takes, with the libraries that it calls.

    Attributes:
        part: The part of the run that it belongs to.
        name: Its name, or that of a library which nothing of desflow called.
        does: The first sentence of its docstring, or nothing.
        share: Its share in the time of the profile.
    """

    part: str
    name: str
    does: str
    share: float


def _folder(module: Any) -> Path:
    return Path(module.__file__).resolve().parent


_DESFLOW = _folder(environment).parent
_SIMPY = _folder(simpy)
_PYTHON = tuple(
    {
        Path(path).resolve()
        for name in ("stdlib", "platstdlib", "purelib", "platlib")
        if (path := sysconfig.get_paths().get(name))
    }
)


def _environment_functions() -> Dict[Tuple[int, str], str]:
    """The part of each method of `core.environment`, by the class that has it, read from
    the classes themselves."""
    found = {}
    for name, kind in vars(environment).items():
        if not isinstance(kind, type) or kind.__module__ != environment.__name__:
            continue
        part = _CLASSES.get(name)
        if part is None:
            if not issubclass(kind, simpy.Environment):
                continue  # a helper, whose time goes to its callers
            part = LOOP
        for member in vars(kind).values():
            function = getattr(member, "fget", None) or getattr(
                member, "__func__", member
            )
            code = getattr(function, "__code__", None)
            if code is not None:
                found[code.co_firstlineno, code.co_name] = part
    return found


class _Sorter:
    """Says which part a function belongs to, or None for one of no part."""

    def __init__(self) -> None:
        self._environment = _environment_functions()
        self._files: Dict[str, Optional[str]] = {}

    def part(self, function: Function) -> Optional[str]:
        """The part of a function.

        Args:
            function: The function.
        """
        file, line, name = function
        if file not in self._files:
            self._files[file] = self._part_of(file)
        part = self._files[file]
        return self._environment.get((line, name)) if part == LOOP + "?" else part

    @staticmethod
    def _part_of(file: str) -> Optional[str]:
        # `~` is a function in C, and `<string>` one that a program made
        if file.startswith(("~", "<")):
            return None
        path = Path(file).resolve()
        if path.is_relative_to(_DESFLOW):
            names = path.relative_to(_DESFLOW).with_suffix("").parts
            if names == ("core", "environment"):
                return LOOP + "?"
            return _PACKAGES.get(".".join(names[:2])) or _PACKAGES.get(names[0], REST)
        if path.is_relative_to(_SIMPY):
            inside = path.relative_to(_SIMPY).parts[0] == "resources"
            return RESOURCES if inside else LOOP
        installed = {"site-packages", "dist-packages"} & set(path.parts)
        if installed or any(path.is_relative_to(each) for each in _PYTHON):
            return None
        return MODEL


def shares_of(profile: cProfile.Profile) -> Shares:
    """The share of each part in the time of a profile. The shares add up to 1.

    Args:
        profile: The profile, which has ended.
    """
    return shares_by_part(steps_of(profile))


def shares_by_part(steps: List[Step]) -> Shares:
    """The share of each part, from those of its functions.

    Args:
        steps: The functions of a profile.
    """
    shares: Shares = {}
    for step in steps:
        shares[step.part] = shares.get(step.part, 0.0) + step.share
    return shares


def steps_of(profile: cProfile.Profile, waits: bool = True) -> List[Step]:
    """The functions of desflow, of SimPy and of the model in a profile, the slowest
    first. Their shares add up to 1.

    Args:
        profile: The profile, which has ended.
        waits: Whether the time in which a thread waits for something counts too.
    """
    profile.create_stats()
    if not profile.stats:  # type: ignore[attr-defined]
        return []  # `pstats` takes no profile in which nothing ran
    stats: Mapping[Function, Any] = pstats.Stats(profile).stats  # type: ignore[attr-defined]
    sorter = _Sorter()
    part_of = {function: sorter.part(function) for function in stats}
    others = [function for function, part in part_of.items() if part is None]
    # Whose time the time of a function is, as shares
    owners: Dict[Function, Dict[Function, float]] = {
        function: {function: 1.0}
        for function, part in part_of.items()
        if part is not None
    }
    # The functions of desflow go down to what they call, one call deeper each time
    for _ in range(_DEPTH):
        for function in others:
            owners[function] = _owners_of(function, stats[function][4], owners)
    seconds: Dict[Tuple[str, str, str], float] = {}
    texts = _Texts()
    for function, (_, _, own, _, _) in stats.items():
        if not waits and (_is_wait(function) or _is_ours(function[0])):
            continue
        found = owners[function]
        if not found:
            key = (REST, _library(function[0]), "")
            seconds[key] = seconds.get(key, 0.0) + own
        for owner, share in found.items():
            if not waits and _is_ours(owner[0]):
                continue
            key = (part_of[owner] or REST, *texts.of(owner))
            seconds[key] = seconds.get(key, 0.0) + own * share
    total = sum(seconds.values()) or 1.0
    ordered = sorted(seconds.items(), key=lambda each: -each[1])
    return [Step(*key, spent / total) for key, spent in ordered]


def _is_wait(function: Function) -> bool:
    """Whether a function only waits: for a socket, for another thread, or for a time."""
    file, _, name = function
    return file == "~" and any(
        each in name
        for each in ("select.", "built-in method time.sleep", "'acquire' of")
    )


def _is_ours(file: str) -> bool:
    """Whether a file is one of this package, which measures and is no part of a run."""
    return Path(file).parent == Path(__file__).parent


def _owners_of(
    function: Function,
    callers: Mapping[Function, Any],
    owners: Mapping[Function, Dict[Function, float]],
) -> Dict[Function, float]:
    """How the time of a function of no part is divided: over its callers and what called
    those, by the time that it took for each."""
    found: Dict[Function, float] = {}
    for caller, (_, _, own, _) in callers.items():
        if caller == function:
            continue
        for owner, share in owners.get(caller, {}).items():
            # A call too short for the clock still says who called
            found[owner] = found.get(owner, 0.0) + max(own, 1e-9) * share
    total = sum(found.values())
    return {owner: share / total for owner, share in found.items()}


def _library(file: str) -> str:
    """The library of a function that nothing of desflow called, such as a task that a
    client runs by itself."""
    parts = Path(file).parts
    for folder in ("site-packages", "dist-packages"):
        if folder in parts:
            name = parts[parts.index(folder) + 1]
            return f"the library {name.removesuffix('.py')}"
    return "Python itself"


class _Texts:
    """Reads what a function does from the source of its file."""

    def __init__(self) -> None:
        self._files: Dict[str, Dict[int, Tuple[str, str]]] = {}

    def of(self, function: Function) -> Tuple[str, str]:
        """The name of a function, which is the class for an `__init__` and the function
        around it for one without a name, and the first sentence of its docstring, or
        nothing.

        Args:
            function: The function.
        """
        file, line, name = function
        if file not in self._files:
            self._files[file] = self._read(file)
        known = self._files[file]
        if line not in known and name in _NAMELESS:
            # It belongs to the function around it, the last one that begins before it
            line = max((first for first in known if first < line), default=line)
        return known.get(line, (name, ""))

    @staticmethod
    def _read(file: str) -> Dict[int, Tuple[str, str]]:
        if file.startswith(("~", "<")):
            return {}
        try:
            tree = ast.parse(Path(file).read_bytes())
        except (OSError, SyntaxError, ValueError):
            return {}
        found: Dict[int, Tuple[str, str]] = {}
        classes: Dict[int, Tuple[str, str]] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                # `__init__` of a class does what the class is
                text = _first_sentence(node)
                for each in node.body:
                    if isinstance(each, ast.FunctionDef) and each.name == "__init__":
                        classes[each.lineno] = (node.name, text)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                # Python counts a function from its first decorator
                first = min([node.lineno, *(d.lineno for d in node.decorator_list)])
                found[first] = node.name, _first_sentence(node)
        return {**found, **classes}


def _first_sentence(node: Any) -> str:
    text = " ".join((ast.get_docstring(node) or "").split())
    return text.split(". ")[0].rstrip(".")
