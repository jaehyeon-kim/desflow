"""How many replications a chosen precision needs.

The precision of a measure is the half-width of its confidence interval as a share of its
mean. Replications are added until every measure is as precise as asked, and stays so
for `LOOK_AHEAD` more, because an interval can be narrow by chance.
"""

import math
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

from desflow.analysis.intervals import interval

# The replications before the rule is asked for the first time: with fewer, the spread
# of the values is not known well enough to stop on it
FIRST = 10
# The replications for which the precision must hold in a row after it is first reached
LOOK_AHEAD = 5


def relative_half_width(values: Sequence[float], level: float) -> float:
    """Returns the half-width of the interval of `values` as a share of their mean.

    Args:
        values: One value per replication, 2 or more.
        level: The confidence level, between 0 and 1.

    Returns:
        float: The share; 0 when every value is the same or the mean is infinite, and
            infinity when the values differ and their mean is 0.
    """
    found = interval(values, level)
    if found.half_width == 0 or not math.isfinite(found.half_width):
        return 0.0
    return found.half_width / abs(found.mean) if found.mean else math.inf


def check_precision(relative: float, n: int, most: int) -> None:
    """Refuses a precision, or numbers of replications, that no study can use.

    Args:
        relative: The precision, as a share of the mean.
        n: The replications to begin with.
        most: The most replications to run.

    Raises:
        ValueError: If `relative` is not above 0 and below 1, `n` is below 10, or `most`
            is below `n`.
    """
    if isinstance(relative, bool) or not 0.0 < relative < 1.0:
        raise ValueError(
            f"precision is a share of the mean above 0 and below 1, such as 0.05 for "
            f"5%, got {relative}"
        )
    if n < FIRST:
        raise ValueError(
            f"precision needs {FIRST} replications or more to begin with, because fewer "
            f"do not show how much the runs differ; got {n}"
        )
    if most < n:
        raise ValueError(
            f"the most replications ({most}) must be {n} or more, the number to begin with"
        )


def run_to_precision(
    add: Callable[[int, int], None],
    series: Callable[[], Mapping[Any, List[float]]],
    *,
    relative: float,
    level: float,
    n: int,
    most: int,
    batch: int,
) -> Dict[str, Any]:
    """Runs replications until every series is as precise as asked.

    The rule is asked after each replication in turn, also when `batch` of them run at
    once, so the number of workers does not change where a study ends.

    Args:
        add: Runs the replications from the first number up to, and not including, the
            second, counted from 0.
        series: Returns the values of each measure over all replications run so far.
        relative: The precision, as a share of the mean.
        level: The confidence level of the intervals.
        n: The replications to begin with.
        most: The most replications to run.
        batch: How many to add at a time.

    Returns:
        Dict[str, Any]: `replications`, how many the study keeps, which can be fewer than
            were run; `reached`; and `missed`, the share each series that is not
            precise enough has, by its key.
    """
    done = 0
    held = 0
    while True:
        until = n if done == 0 else min(done + batch, most)
        add(done, until)
        values = series()
        for count in range(max(done + 1, n), until + 1):
            missed = _missed(values, count, relative, level)
            held = 0 if missed else held + 1
            if held > LOOK_AHEAD or count == most:
                return {"replications": count, "reached": not missed, "missed": missed}
        done = until


def _missed(
    values: Mapping[Any, Sequence[float]], count: int, relative: float, level: float
) -> Dict[Any, float]:
    """The share of each series that is above `relative` over its first `count` values."""
    shares = {
        key: relative_half_width(each[:count], level) for key, each in values.items()
    }
    return {key: share for key, share in shares.items() if share > relative}


def precision_text(found: Optional[Mapping[str, Any]]) -> str:
    """Returns one line on where a study with a precision ended, or an empty text.

    Args:
        found: What `Replications.precision` or an experiment's `precision` holds.

    Returns:
        str: The line.
    """
    if found is None:
        return ""
    share = f"{found['relative'] * 100:g}%"
    if found["reached"]:
        return (
            f"Stopped after {found['replications']} replications: each half-width "
            f"asked for is within {share} of its mean."
        )
    worst = "; ".join(
        (f"{row['design']}: " if "design" in row else "")
        + f"{row['measure']} is within "
        + (
            f"{row['relative'] * 100:.3g}%"
            if row["relative"] is not None
            else "no share"
        )
        for row in found["missed"]
    )
    return (
        f"Stopped at the most replications, {found['replications']}, before each "
        f"half-width asked for was within {share} of its mean: {worst}."
    )
