"""What the tools of both endpoints do alike: how a refusal is told, and how the readings
of a run are shown."""

import functools
from typing import Any, Awaitable, Callable, Dict, Iterable, Mapping, Optional, TypeVar

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import ValidationError

from desflow.server.errors import NotFound, ServerError, problems
from desflow.utils import suggestion

READS = ToolAnnotations(read_only_hint=True, open_world_hint=False)
STARTS = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, open_world_hint=False
)
CHANGES = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, open_world_hint=False
)
KINDS = ("resources", "stores", "containers", "tasks", "flows")
Groups = Dict[str, Dict[str, Dict[str, float]]]
Answer = TypeVar("Answer")


def answered(
    tool: Callable[..., Awaitable[Answer]],
) -> Callable[..., Awaitable[Answer]]:
    """The tool, with a refusal of the server as its error.

    Args:
        tool: The tool.
    """

    @functools.wraps(tool)
    async def call(*args: Any, **given: Any) -> Answer:
        try:
            return await tool(*args, **given)
        except ValidationError as exc:
            raise ToolError(problems(exc)) from None
        except (ServerError, ValueError) as exc:
            raise ToolError(str(exc)) from None

    return call


def by_part(latest: Mapping[str, float], name: Optional[str]) -> Groups:
    """The latest readings by the kind of their part, then by its name.

    Args:
        latest: The value of each reading, by a name such as `tasks.pack.finished`.
        name: Only the parts of this name, or None for all.

    Raises:
        NotFound: If no part has the name.
    """
    groups: Groups = {kind: {} for kind in KINDS}
    for path, value in latest.items():
        kind, _, rest = path.partition(".")
        owner, _, statistic = rest.rpartition(".")
        if kind in groups:
            groups[kind].setdefault(owner, {})[statistic] = value
    if name is None:
        return groups
    names = {one for group in groups.values() for one in group}
    if names and name not in names:
        raise NotFound(f"the run has no {name!r}{suggestion(name, names)}")
    return {
        kind: {one: held for one, held in group.items() if one == name}
        for kind, group in groups.items()
    }


def known(names: Iterable[str], series: Mapping[str, Any]) -> None:
    """Refuses the name of a reading that a run does not have.

    Args:
        names: The names.
        series: The readings of the run, by name.

    Raises:
        NotFound: If one is unknown.
    """
    for name in names:
        if name not in series:
            raise NotFound(f"the run has no reading {name!r}{suggestion(name, series)}")


def last_part(points: Any, window: Optional[float]) -> Any:
    """The points of the last seconds of simulation time.

    Args:
        points: The points, oldest first.
        window: The seconds, or None for every point.
    """
    if window is None or not points:
        return points
    first = points[-1][0] - window
    return [point for point in points if point[0] >= first]
