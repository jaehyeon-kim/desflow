"""How long a model takes to leave its empty start: a suggestion for the warm-up.

`find_warmup` runs a model with several seeds, measures each statistic in equal windows of
the run, and averages every window over the replications, which is the method of Welch
(1983). The run has settled where the smoothed curve first comes as near to the mean of
its second half as that half itself stays. A curve that only gets there in the second half belongs to a run that is too
short, or to a model that never settles, and gives no suggestion.
"""

import logging
import secrets
from dataclasses import dataclass, field
from pathlib import Path
from statistics import fmean, pstdev
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

from desflow.analysis.fit import FIT_EXTRA
from desflow.analysis.models import (
    Model,
    RunResult,
    default_until,
    seconds,
    spawn_seeds,
)
from desflow.analysis.runner import level_for, run_replications, select_measures
from desflow.core.statistics import published_value
from desflow.utils import checked_whole

logger = logging.getLogger(__name__)

# Windows on each side of a window that its smoothed value is the mean of
_REACH = 5
# The fewest windows with a value that show a curve
_FEWEST = 20


@dataclass
class Warmup:
    """
    The result of `find_warmup`: the curve of each measure and the warm-up it suggests.

    Attributes:
        sim_id (str): The model's sim id.
        until (float): The clock's reading at the end of each run.
        every (float): The length of a window, in simulation seconds.
        seeds (List[int]): The seed of each replication.
        curves (Dict[str, List[Optional[float]]]): For each measure its value in each
            window, as the mean over the replications; None where no replication had one.
        levels (Dict[str, float]): For each measure the mean of the second half of its
            curve, which the suggestion takes as the settled level.
        suggestions (Dict[str, Optional[float]]): For each measure the time from which it
            has settled, in simulation seconds after the start of the run; None when it
            has not by half of the run.
    """

    sim_id: str
    until: float
    every: float
    seeds: List[int]
    curves: Dict[str, List[Optional[float]]] = field(repr=False)
    levels: Dict[str, float] = field(default_factory=dict)
    suggestions: Dict[str, Optional[float]] = field(default_factory=dict)

    @property
    def warmup(self) -> Optional[float]:
        """The longest suggestion of the measures, or None when one has none."""
        found = list(self.suggestions.values())
        return None if None in found else max(v for v in found if v is not None)

    def text(self) -> str:
        """The suggestion of each measure as a table, and the warm-up for all of them."""
        width = max(len("measure"), *(len(name) for name in self.curves))
        windows = len(next(iter(self.curves.values())))
        lines = [
            f"{len(self.seeds)} replications of {self.every * windows:g} s, in windows "
            f"of {self.every:g} s",
            f"{'measure':<{width}}  {'level':>10}  {'settled from':>12}",
        ]
        for name, value in self.suggestions.items():
            settled = "not settled" if value is None else f"{value:g} s"
            lines.append(f"{name:<{width}}  {self.levels[name]:>10.4g}  {settled:>12}")
        lines.append(
            "No warm-up is suggested: a measure had not settled by half of the run. Run "
            "longer. A model that keeps changing, such as one with more work than it can "
            "do, never settles."
            if self.warmup is None
            else f"Suggested warm-up: {self.warmup:g} s"
        )
        return "\n".join(lines)

    def plot(self, path: Union[str, Path]) -> Path:
        """
        Draws the curve of each measure, smoothed and not, with its suggestion, as a PNG.

        Args:
            path: The image to write.

        Returns:
            Path: The image written.

        Raises:
            ImportError: If the fit extra, which brings matplotlib, is not installed.
        """
        try:
            from matplotlib.backends.backend_agg import FigureCanvasAgg
            from matplotlib.figure import Figure
        except ImportError:
            raise ImportError(FIT_EXTRA) from None
        figure = Figure(figsize=(9, 3.0 * len(self.curves)))
        FigureCanvasAgg(figure)
        for number, (name, curve) in enumerate(self.curves.items(), start=1):
            panel = figure.add_subplot(len(self.curves), 1, number)
            known = [(i, v) for i, v in enumerate(curve) if v is not None]
            # Each value stands in the middle of its window
            times = [(i + 0.5) * self.every for i, _ in known]
            values = [v for _, v in known]
            panel.plot(times, values, linewidth=0.8, alpha=0.5, label="each window")
            panel.plot(times, _smooth(values), linewidth=2, label="smoothed")
            panel.axhline(
                self.levels[name],
                color="0.4",
                linestyle=":",
                linewidth=1,
                label="settled level",
            )
            suggestion = self.suggestions[name]
            if suggestion is not None:
                panel.axvline(
                    suggestion,
                    color="black",
                    linestyle="--",
                    linewidth=1,
                    label="settled from",
                )
            panel.set_title(name)
            panel.set_xlabel("time since the start of the run (s)")
            # Beside the panel, where it covers no curve
            panel.legend(frameon=False, loc="center left", bbox_to_anchor=(1.01, 0.5))
        figure.tight_layout()
        path = Path(path)
        figure.savefig(path)
        return path


def find_warmup(
    model: Model,
    measures: Sequence[str],
    *,
    seed: Optional[int],
    until: Union[float, str, None] = None,
    replications: int = 10,
    windows: int = 100,
    workers: int = 1,
    overrides: Optional[Mapping[str, Any]] = None,
) -> Warmup:
    """
    Suggests a warm-up: the time from which each measure has settled.

    Every replication starts with the model empty and without the model's own warm-up. It
    is cut into equal windows, and each measure is taken in every window on its own.

    Args:
        model: The path of a model file, a builder factory or a `LowLevelModel`.
        measures: The statistics the study will report, such as `tasks.pack.wait_mean`.
        seed: The seed the replications' seeds are spawned from. None draws one and
            logs it.
        until: The end of each run. It should be many times the warm-up you expect. None
            uses a blueprint's `run.until`.
        replications: How many runs each window is the mean of, 5 or more.
        windows: How many windows a run is cut into, 20 or more.
        workers: Replications run at once, each in its own process.
        overrides: Registry paths and the values they take in every replication.

    Returns:
        Warmup: The curve and the suggestion of each measure.

    Raises:
        ValueError: If no measure is given, a measure is not a statistic of the model,
            `replications` or `windows` is too small, `until` is missing, a run ends
            before `until`, or too few windows have a value.
    """
    if not measures:
        raise ValueError("measures is empty; name the statistics the study reports")
    checked_whole(replications, "replications", 5)
    checked_whole(windows, "windows", _FEWEST)
    if seed is not None:
        checked_whole(seed, "seed", 0)
    else:
        seed = secrets.randbelow(2**32)
        logger.info(f"No seed was given, so the replications use {seed}.")
    end = seconds(until)
    if end is None:
        end = seconds(default_until(model), "run.until")
    if end is None:
        raise ValueError("a warm-up needs an end time: pass until, or set run.until")
    seeds = spawn_seeds(seed, replications)
    results = run_replications(
        model,
        seeds,
        until=end,
        warmup=0.0,
        stats=level_for(measures),
        workers=workers,
        overrides=overrides,
        drain=False,
        windows=windows,
    )
    for result in results:
        if len(result.windows) < windows:
            raise ValueError(
                f"a run ended at {result.ended_at:g} s, before until ({end:g} s). A model "
                f"that ends by itself has no settled state, so it needs no warm-up"
            )
    names = select_measures(
        [
            RunResult(readings=window, streams=[], sim_id=result.sim_id)
            for result in results
            for window in result.windows
        ],
        measures,
    )
    found = Warmup(
        sim_id=results[0].sim_id,
        until=end,
        every=(end - results[0].started_at) / windows,
        seeds=seeds,
        curves={name: _curve(results, name, windows) for name in names},
    )
    for name, curve in found.curves.items():
        known = [(i, v) for i, v in enumerate(curve) if v is not None]
        if len(known) < _FEWEST:
            raise ValueError(
                f"{name} has a value in {len(known)} of the {windows} windows, too few to "
                f"show a curve; run longer, or use fewer windows"
            )
        values = [v for _, v in known]
        found.levels[name] = fmean(values[len(values) // 2 :])
        place = _settled(values, found.levels[name])
        # The windows without a value count too: one after the middle of the run is late
        window = None if place is None else known[place][0]
        if window is not None and window > windows // 2:
            window = None
        found.suggestions[name] = None if window is None else window * found.every
    return found


def _curve(
    results: Sequence[RunResult], name: str, windows: int
) -> List[Optional[float]]:
    """The mean of a measure over the replications in each window."""
    prefix = f"{results[0].sim_id}.stats."
    seen = {key for result in results for window in result.windows for key in window}
    curve: List[Optional[float]] = []
    for number in range(windows):
        values = [
            published_value(result.windows[number], prefix + name, seen, prefix=prefix)
            for result in results
        ]
        known = [float(value) for value in values if value is not None]
        curve.append(fmean(known) if known else None)
    return curve


def _smooth(values: Sequence[float]) -> List[float]:
    """The moving average of Welch's method: each value with its `_REACH` neighbours on
    both sides, and near an end as many on each side as there are."""
    smoothed = []
    for i in range(len(values)):
        reach = min(i, _REACH, len(values) - 1 - i)
        smoothed.append(fmean(values[i - reach : i + reach + 1]))
    return smoothed


def _settled(values: Sequence[float], level: float) -> Optional[int]:
    """The first place where the smoothed curve is as near to `level` as it usually is in
    the second half, or crosses it; None when that is in the second half."""
    smoothed = _smooth(values)
    half = len(values) // 2
    # One standard deviation: a wider band also accepts a curve that never stops rising
    near = pstdev(smoothed[half:])
    below = smoothed[0] < level
    for place, value in enumerate(smoothed[: half + 1]):
        if abs(value - level) <= near or (value < level) != below:
            return place
    return None
