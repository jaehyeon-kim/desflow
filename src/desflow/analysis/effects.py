"""What the inputs do to the measures: the effects of a sweep of two values each, and what
uncertain inputs leave open."""

import itertools
import math
from typing import Any, Dict, List, Sequence

import numpy as np

from desflow.analysis.intervals import interval, t_quantile
from desflow.analysis.ranks import rank_correlation
from desflow.analysis.results import Design, series_of
from desflow.analysis.search import latin_hypercube
from desflow.analysis.spec import ExperimentSpec


def has_effects(spec: ExperimentSpec) -> bool:
    """Returns whether an experiment's sweep gives effects: each path has two values,
    and the designs share their seeds.

    Args:
        spec: The experiment's settings.

    Returns:
        bool: True when it does.
    """
    return (
        bool(spec.sweep)
        and all(len(values) == 2 for values in spec.sweep.values())
        and spec.pairing == "common"
    )


def effect_rows(
    spec: ExperimentSpec, all_designs: Sequence[Design], rows: Sequence[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Returns the effect of each swept path, and of each two together.

    The effect of a path is the change of a measure from its first value to its second,
    as the mean over the settings of the other paths. An interaction is half the
    difference between the effect of one path at the second value of the other and at its
    first. Both are taken seed by seed, so each has a Student t interval.

    Args:
        spec: The experiment's settings.
        all_designs: The designs.
        rows: The rows from `result_rows`.

    Returns:
        List[Dict[str, Any]]: The rows of `effects.csv`; none for another sweep.
    """
    if not has_effects(spec):
        return []
    paths = list(spec.sweep)
    found = []
    all_values = series_of(rows)
    for variant, measure in itertools.product(spec.variants, spec.measures):
        ours = [design for design in all_designs if design.variant == variant]
        values = np.array([all_values[design.name, measure] for design in ours])
        # -1 for the first value of a path and 1 for the second
        signs = {
            path: np.array([1 if d.point[path] == ends[1] else -1 for d in ours])
            for path, ends in spec.sweep.items()
        }
        pairs = [(path, "") for path in paths] + list(itertools.combinations(paths, 2))
        for path, other in pairs:
            sign = signs[path] * (signs[other] if other else 1)
            result = interval(list(sign @ values / (len(ours) / 2)), spec.level)
            found.append(
                {
                    "variant": variant,
                    "measure": measure,
                    "path": path,
                    "with": other,
                    "first": "" if other else spec.sweep[path][0],
                    "second": "" if other else spec.sweep[path][1],
                    "n": result.n,
                    "effect": result.mean,
                    "half_width": result.half_width,
                    "low": result.low,
                    "high": result.high,
                    "level": spec.level,
                }
            )
    return found


def drawn_inputs(spec: ExperimentSpec, design: int) -> List[Dict[str, float]]:
    """Returns the uncertain inputs of each replication of a design.

    With common pairing every design gets the same ones, so that a comparison of two
    designs is one of the designs alone.

    Args:
        spec: The experiment's settings.
        design: The design's number, from 0.

    Returns:
        List[Dict[str, float]]: For each replication the value of each path of
            `inputs_range`; empty when there is none.
    """
    if not spec.inputs_range:
        return []
    own = design if spec.pairing == "independent" else 0
    unit = latin_hypercube(
        spec.replications,
        len(spec.inputs_range),
        np.random.default_rng([spec.seed, 3, own]),
    )
    return [
        {
            path: float(f"{each.low + (each.high - each.low) * u:.12g}")
            for (path, each), u in zip(spec.inputs_range.items(), row)
        }
        for row in unit
    ]


def uncertainty_rows(
    spec: ExperimentSpec, all_designs: Sequence[Design], rows: Sequence[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Returns, for each design and measure, the range the uncertain inputs leave open
    and how strongly the measure follows each input.

    Args:
        spec: The experiment's settings.
        all_designs: The designs, with the inputs of each replication.
        rows: The rows from `result_rows`.

    Returns:
        List[Dict[str, Any]]: The rows of `uncertainty.csv`, the input with the largest
            rank correlation first; none without `inputs_range`.
    """
    found = []
    if not spec.inputs_range:
        return []
    n = spec.replications
    quantile = t_quantile((1.0 + spec.level) / 2.0, n - 2)
    chance = quantile / math.sqrt(n - 2 + quantile**2)
    all_values = series_of(rows)
    for design, measure in itertools.product(all_designs, spec.measures):
        values = all_values[design.name, measure]
        low, high = np.quantile(values, [0.05, 0.95])
        links = {
            path: rank_correlation([each[path] for each in design.inputs], values)
            for path in spec.inputs_range
        }
        for path, link in sorted(links.items(), key=lambda each: -abs(each[1])):
            found.append(
                {
                    "design": design.name,
                    "measure": measure,
                    "low": float(low),
                    "high": float(high),
                    "input": path,
                    "rank_correlation": link,
                    "beyond_chance": abs(link) > chance,
                }
            )
    return found
