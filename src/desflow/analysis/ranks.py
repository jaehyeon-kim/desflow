"""Rank correlations, and what they say about the order of measured values."""

import math
from typing import Any, List, Sequence

import numpy as np

# The fewest values whose order is judged, the normal quantile a correlation must pass to
# be beyond chance at 1%, and the smallest one worth a warning in a large file
_FEWEST = 20
_QUANTILE = 2.576
_WORTH = 0.1


def rank_correlation(one: Sequence[float], other: Sequence[float]) -> float:
    """Returns Spearman's rank correlation, 0 when one of the two does not change.

    Args:
        one: The first values.
        other: As many values, each belonging to the one at its place.

    Returns:
        float: From -1 to 1.
    """
    return _correlation(_ranks(one), _ranks(other))


def _correlation(a: Any, b: Any) -> float:
    spread = float(np.std(a) * np.std(b))
    if spread == 0.0:
        return 0.0
    return float(np.mean((a - a.mean()) * (b - b.mean())) / spread)


def _ranks(values: Sequence[float]) -> Any:
    """The rank of each value; equal values share the mean of their ranks."""
    _, place, count = np.unique(values, return_inverse=True, return_counts=True)
    last = np.cumsum(count)
    return (last - (count - 1) / 2.0)[place]


def order_warnings(values: Sequence[float]) -> List[str]:
    """Returns what the order of measured values says against drawing them independently
    from one distribution.

    Args:
        values: The values, in the order they were measured.

    Returns:
        List[str]: A sentence or two for each finding: the values are sorted, they rise or
            fall along the data, or neighbours are alike or unlike.
    """
    x = np.asarray(values, dtype=float)
    if len(x) < _FEWEST or np.all(x == x[0]):
        return []
    steps = np.diff(x)
    if np.all(steps >= 0) or np.all(steps <= 0):
        return [
            "the values are sorted, so the order they were measured in is lost, and a "
            "trend or a link between neighbours cannot be seen. Give them in that order."
        ]
    found = []
    ranks = _ranks(x)
    row = np.arange(len(x), dtype=float)
    limit = max(_WORTH, _QUANTILE / math.sqrt(len(x) - 1))
    trend = _correlation(ranks, row)
    if abs(trend) > limit:
        found.append(
            f"the values {'rise' if trend > 0 else 'fall'} along the file (rank "
            f"correlation {trend:.2f} with the row), so one distribution does not describe "
            f"all of them. Look for what changed, and fit each part on its own."
        )
        # What is left without the trend, so that it is not reported twice
        slope, start = np.polyfit(row, ranks, 1)
        ranks = ranks - (start + slope * row)
    link = _correlation(ranks[:-1], ranks[1:])
    if abs(link) > limit:
        found.append(
            f"neighbouring values are {'alike' if link > 0 else 'unlike'} (rank "
            f"correlation {link:.2f}), but a run draws each value on its own. "
            + (
                "Queues in the run are then shorter than the real ones. "
                if link > 0
                else ""
            )
            + "Look for what neighbours share, such as the product or the hour, and fit "
            "each kind on its own."
        )
    return found
