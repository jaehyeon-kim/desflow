"""The rules of runs and parameters. Nothing here reads a file, a database or a clock."""

import math
import re
import unicodedata
from pathlib import PurePosixPath
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from desflow.models.distributions import TIME_PARAMETERS
from desflow.server import schemas
from desflow.server.errors import Invalid
from desflow.utils import checked_seconds

ACTIVE = ("queued", "starting", "running", "stopping")
# The active statuses in which a run has a process, or is about to have one
WITH_PROCESS = ("starting", "running", "stopping")
# What `started_by` says of the run of an evaluation
EVALUATION = "evaluation"
ENDED = ("finished", "failed", "stopped", "cancelled", "lost")
# Which status may follow which. The first migration writes the same rows into
# `run_transitions`, and a test compares the two
TRANSITIONS: Dict[str, Tuple[str, ...]] = {
    "queued": ("starting", "cancelled", "lost"),
    "starting": ("running", "failed", "stopping", "lost"),
    "running": ("finished", "failed", "stopping", "lost"),
    "stopping": ("stopped", "failed", "lost"),
    **{status: () for status in ENDED},
}
SIMULATION_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
ENTRY_FILES = ("main.yaml", "main.py")
# Seconds without a step after which a run is shown as not responding, and the same
# for one whose code is still loading
STUCK_AFTER = 30.0
SLOW_START_AFTER = 60.0


def can_change(status: str, to: str) -> bool:
    """Whether a run may go from one status to another.

    Args:
        status: The status it has.
        to: The status it would get.
    """
    return to in TRANSITIONS[status]


def check_name(name: str) -> str:
    """Returns the simulation's name, or raises `Invalid` with the rule it breaks.

    Args:
        name: The name.
    """
    if not SIMULATION_NAME.fullmatch(name):
        raise Invalid(
            f"{name!r} is not a simulation name: use up to 63 lower-case letters, "
            f"digits, hyphens and underscores, starting with a letter or a digit"
        )
    return name


def ignored_file(path: str) -> bool:
    """Whether a file in a simulation's folder is left out of its versions.

    Args:
        path: The file's path below the folder, with `/` between its parts.
    """
    parts = path.split("/")
    return any(
        part.startswith(".") or part == "__pycache__" for part in parts
    ) or path.endswith(".pyc")


def check_file(path: str) -> str:
    """Returns the path of an uploaded file, or raises `Invalid` when it could leave
    the simulation's folder or would be left out of the version.

    Args:
        path: The file's path below the folder.
    """
    parts = path.split("/")
    unsafe = not path or "\\" in path or ":" in path or "\0" in path
    if unsafe or any(part in ("", ".", "..") for part in parts):
        raise Invalid(f"{path!r} is not a path inside the simulation's folder")
    # macOS allows 1,024 bytes for a whole path, with the storage folder in front
    if len(path.encode()) > 500 or any(len(part.encode()) > 200 for part in parts):
        raise Invalid(
            f"{path[:50]!r}... is too long: a name has up to 200 bytes, and a path up "
            f"to 500 bytes"
        )
    if ignored_file(path):
        raise Invalid(
            f"{path!r} is left out of every version, as are names that start with a "
            f"dot, __pycache__ and .pyc files"
        )
    return path


def check_files(paths: Iterable[str]) -> None:
    """Checks the paths of one upload, each as `check_file` does and all together.

    Args:
        paths: The files' paths below the folder.

    Raises:
        Invalid: If one is not allowed, or is a file and a folder at once, or two
            are one file on a system that ignores case, as macOS and Windows do.
    """
    known = {check_file(path) for path in paths}
    spellings: Dict[str, str] = {}
    for path in sorted(known):
        name = path
        while name:
            if name != path and name in known:
                raise Invalid(f"{name!r} is a file, and the folder of {path!r}")
            plain = unicodedata.normalize("NFC", name).casefold()
            other = spellings.setdefault(plain, name)
            if other != name:
                raise Invalid(
                    f"{other!r} and {name!r} are the same name on a system that "
                    f"ignores upper and lower case"
                )
            name = name.rpartition("/")[0]


def with_entry_name(files: Mapping[str, bytes]) -> Dict[str, bytes]:
    """The files of an upload, with a single file under the name of an entry file.

    One YAML or Python file can only be the entry file, so its own name does not
    matter. Among several files, one must have the name.

    Args:
        files: The files' contents, by their path below the folder.
    """
    if len(files) == 1:
        [(path, content)] = files.items()
        name = PurePosixPath(path)
        ending = {".yaml": ".yaml", ".yml": ".yaml", ".py": ".py"}.get(name.suffix)
        if ending and len(name.parts) == 1:
            return {f"main{ending}": content}
    return dict(files)


def entry_file(files: Iterable[str]) -> str:
    """The one entry file among a simulation's files.

    Args:
        files: The files' paths below the folder.

    Raises:
        Invalid: If there is none, or both.
    """
    found = [name for name in ENTRY_FILES if name in set(files)]
    if len(found) != 1:
        raise Invalid(
            "the folder has both main.yaml and main.py; keep one"
            if found
            else "the folder has no main.yaml or main.py"
        )
    return found[0]


def check_params(
    paths: Iterable[Mapping[str, Any]], params: Mapping[str, Any]
) -> Dict[str, Any]:
    """The values with the types their paths take, converted only where nothing is
    lost.

    Args:
        paths: The version's registry paths, as the inspector stored them.
        params: The values by path.

    Raises:
        Invalid: If a path is unknown or a value has the wrong type. The message
            names every such path.
    """
    known = {entry["path"]: entry for entry in paths}
    checked: Dict[str, Any] = {}
    problems: List[str] = []
    for path, value in params.items():
        entry = known.get(path)
        if entry is None:
            problems.append(f"{path} is not a parameter of this version")
            continue
        try:
            checked[path] = _converted(value, entry)
        except ValueError as exc:
            problems.append(f"{path} {exc}")
    if problems:
        raise Invalid("; ".join(problems))
    return checked


def is_number(value: Any) -> bool:
    """Whether a value is a number, which true and false are not, and neither is a whole
    number that no float holds.

    Args:
        value: The value.
    """
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    try:
        float(value)
    except OverflowError:
        return False
    return True


def _converted(value: Any, entry: Mapping[str, Any]) -> Any:
    kind = entry["type"]
    if value is None:
        if entry["nullable"]:
            return None
        raise ValueError("does not take null")
    if (
        kind in ("int", "number")
        and isinstance(value, str)
        and entry["path"].rpartition(".")[2] in TIME_PARAMETERS
    ):
        # A time is written as in a blueprint: seconds, or `10 min`
        value = checked_seconds(value, "a time", ends=True, below_zero=True)
        kind = "number"
    number = is_number(value)
    if kind == "bool":
        if isinstance(value, bool):
            return value
        raise ValueError(f"takes true or false, got {value!r}")
    if kind == "int":
        if number and math.isfinite(value) and value == int(value):
            if not -(2**63) <= value < 2**63:
                raise ValueError(f"takes a whole number of 64 bits, got {value!r}")
            return int(value)
        raise ValueError(f"takes a whole number, got {value!r}")
    if kind == "number":
        if number and math.isfinite(value):
            return value
        raise ValueError(f"takes a number, got {value!r}")
    if kind == "str":
        if isinstance(value, str):
            return value
        raise ValueError(f"takes text, got {value!r}")
    held = entry["value"]
    if isinstance(held, (list, dict)) and not isinstance(value, type(held)):
        shape = "a list" if isinstance(held, list) else "a mapping"
        raise ValueError(f"takes {shape}, got {value!r}")
    return value


def check_capacities(
    paths: Iterable[Mapping[str, Any]], params: Mapping[str, Any]
) -> None:
    """Refuses start values that put a `current_cap` above its `max_cap`, which the
    registry would refuse once the run starts.

    Args:
        paths: The version's registry paths.
        params: The start values by path, already converted.

    Raises:
        Invalid: If one pair does not fit, counting the version's own values for
            what `params` leaves out.
    """
    values = {**{entry["path"]: entry["value"] for entry in paths}, **params}
    for path in params:
        owner, _, name = path.rpartition(".")
        if name not in ("current_cap", "max_cap") or f"{owner}.max_cap" not in values:
            continue
        current, most = values[f"{owner}.current_cap"], values[f"{owner}.max_cap"]
        if most is not None and (current is None or current > most):
            shown = "no limit" if current is None else f"{current:g}"
            raise Invalid(
                f"{owner}.current_cap would be {shown}, above its max_cap of {most:g}"
            )


def start_order(
    paths: Iterable[Mapping[str, Any]], params: Mapping[str, Any]
) -> List[str]:
    """The order in which start values are applied, so that no `current_cap` is above
    its `max_cap` at any moment.

    Args:
        paths: The version's registry paths.
        params: The start values by path.
    """
    held = {entry["path"]: entry["value"] for entry in paths}

    def rank(path: str) -> int:
        owner, _, name = path.rpartition(".")
        if name not in ("current_cap", "max_cap"):
            return 0
        most, current = params.get(f"{owner}.max_cap"), held.get(f"{owner}.current_cap")
        lowering = most is not None and (current is None or current > most)
        return 1 if (name == "current_cap") == lowering else 2

    return sorted(params, key=rank)


def live_order(params: Iterable[str]) -> List[str]:
    """The order of the values of one live change: each `max_cap` first, because a
    live change lowers a `current_cap` that is above it.

    Args:
        params: The paths.
    """
    return sorted(params, key=lambda path: not path.endswith(".max_cap"))


def not_responding_since(run: Mapping[str, Any], now: Any, closing: bool) -> Any:
    """The time since which a run has shown no sign of moving, or None.

    Args:
        run: The run's row.
        now: The time now.
        closing: Whether it has begun to close, when it reports the batches left
            instead.
    """
    if closing or run["status"] not in ("starting", "running"):
        return None
    if run["status"] == "starting":
        since, limit = run["started_at"], SLOW_START_AFTER
    else:
        since, limit = run["last_step_at"] or run["started_at"], STUCK_AFTER
    if since is None or (now - since).total_seconds() <= limit:
        return None
    return since


def end_status(exit_code: Optional[int], stop_requested: bool, reported: bool) -> str:
    """The status of a run whose process has ended.

    Args:
        exit_code: The process's exit code.
        stop_requested: Whether someone asked the run to stop.
        reported: Whether the run told the server that it had started.
    """
    if exit_code != 0:
        return "failed"
    if stop_requested:
        return "stopped"
    return "finished" if reported else "failed"


def with_keys(mapping: Any, entries: Mapping[str, List[Any]]) -> Dict[str, Any]:
    """A copy of a mapping variable's value with some of its keys changed.

    Args:
        mapping: The value. Anything but a mapping counts as an empty one.
        entries: The new value of each key in a list, which is empty for a removed key.
            Null is a value here, because the API writes infinity as null.
    """
    changed = dict(mapping) if isinstance(mapping, dict) else {}
    for key, entry in entries.items():
        if entry:
            changed[key] = entry[0]
        else:
            changed.pop(key, None)
    return changed


def values_after(
    first: Mapping[str, Any], changes: Iterable[schemas.ParamChange]
) -> Dict[str, Any]:
    """The values of the parameters after some changes.

    Args:
        first: The values before them, by path.
        changes: The changes, oldest first.
    """
    values = dict(first)
    for one in changes:
        if one.key is None:
            values[one.path] = one.new_value
        else:
            entry = [] if one.removed else [one.new_value]
            values[one.path] = with_keys(values.get(one.path), {one.key: entry})
    return values
