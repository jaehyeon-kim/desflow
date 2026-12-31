"""One run of a split, window by window."""

from typing import TYPE_CHECKING, Any, Generator, List, NamedTuple, Tuple

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext
    from desflow.split.changes import Changes

# The number of each run, from 0, with the changes it made
Taken = List[Tuple[int, bytes]]


class Swap(NamedTuple):
    """What a run hands over at the end of a window.

    Attributes:
        changes: Its changes, as bytes.
        leaves: Whether the run takes part in no later window, because it has reached its
            end.
    """

    changes: bytes
    leaves: bool


class RuleMissing(RuntimeError):
    """A run changed something that the split does not mention."""


def windows(
    context: "SimulationContext",
    changes: "Changes",
    window: Any,
    until: Any,
    drains: bool,
) -> Generator[Swap, Taken, None]:
    """Runs a started context up to its end. At the end of each window it yields the
    changes of the run, and takes those of all runs.

    The end of a window goes before every event of its time, so an event due then sees the
    changes of all runs. A run without a drain swaps once at `until` too, after which all
    runs hold the same values. A run that drains goes on in windows until its own entities
    have left.

    Args:
        context: The started context.
        changes: What notes the changes of the run, made before its start.
        window: The length of a window.
        until: The end of the run.
        drains: Whether the run drains after `until`.

    Yields:
        Swap: The changes of the run.

    Raises:
        RuleMissing: If the run changed something that the split does not mention, or in a
            way that its rule cannot take.
        NotData: If a value cannot go to the other runs.
    """
    start, number, over = context.env.now, 0, False
    while not over:
        number += 1
        # A product, so a late window carries one rounding and not many
        target = start + number * window
        if not drains and target >= until:
            target, over = until, True
        if changes.problem is None:  # there can be one from the start
            context._end_window(target)
        if changes.problem is not None:
            raise RuleMissing(changes.problem.message)
        over = over or context._run_ended()
        changes.apply((yield Swap(changes.take(), over)))
