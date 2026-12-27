"""Experiments that search, stop at a precision or draw an uncertain input, in Python.

They study the busy hour of the Trusting Results tutorial, as the experiment files of
the same names in docs/snippets/yaml do. The script runs a short form of each.
"""

import logging
import sys
from pathlib import Path

SNIPPETS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SNIPPETS / "tutorials"))

from trusting_results import shop  # noqa: E402
from trusting_results_low_level import WARMUP, model  # noqa: E402

from desflow import (  # noqa: E402
    Check,
    Control,
    ExperimentSpec,
    LowLevelModel,
    Observed,
    Precision,
    Range,
    Search,
    run_experiment,
)

logging.getLogger("desflow").setLevel(logging.WARNING)
MEASURES = ["tasks.pack_order.wait_mean", "resources.packers.utilization_avg"]

# --8<-- [start:search]
PACKERS = "Shop.resources.packers.current_cap"
CHEAPEST = ExperimentSpec(
    experiment="cheapest-shop",
    model=shop,  # a function that returns a new shop
    until="1 h",
    replications=5,
    seed=42,
    measures=MEASURES,
    search=Search(
        # A measure, or measures and controls with a weight each
        minimize={PACKERS: 1},
        # Limits every setting has to keep, in the form of checks
        keep=[Check(measure="tasks.pack_order.wait_mean", max=2)],
        controls={PACKERS: Control(low=2, high=8, step=1)},
        trials=20,
    ),
)
# --8<-- [end:search]

# --8<-- [start:low-level-search]
# The same settings, with a model written with the Low-level API
LOW_LEVEL_CHEAPEST = CHEAPEST.model_copy(
    update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
)
# --8<-- [end:low-level-search]

# --8<-- [start:match]
FITTED = ExperimentSpec(
    experiment="fitted-rate",
    model=shop,
    until="1 h",
    replications=5,
    seed=42,
    measures=MEASURES,
    observed=Observed(file=str(SNIPPETS / "yaml/checking_a_model_observed.csv")),
    search=Search(
        # Measures of the observed file, with how much each counts
        match={
            "tasks.pack_order.wait_mean": 1,
            "resources.packers.utilization_avg": 1,
        },
        controls={"Shop.arrival.orders.rate": Control(low=1.5, high=2.1)},
        trials=20,
    ),
)
# --8<-- [end:match]

# --8<-- [start:low-level-match]
# The same settings, with a model written with the Low-level API
LOW_LEVEL_FITTED = FITTED.model_copy(
    update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
)
# --8<-- [end:low-level-match]

# --8<-- [start:precision]
PRECISE = ExperimentSpec(
    experiment="precise-waits",
    model=shop,
    until="1 h",
    replications=10,  # to begin with; 10 or more with a precision
    precision=Precision(
        relative=0.1,  # every half-width is at most 10% of its mean
        max_replications=100,
        # Leave this out to ask for every measure
        measures=["tasks.pack_order.wait_mean"],
    ),
    seed=42,
    measures=MEASURES,
    variants={"three": {}, "four": {"Shop.resources.packers.current_cap": 4}},
)
# --8<-- [end:precision]

# --8<-- [start:low-level-precision]
# The same settings, with a model written with the Low-level API
LOW_LEVEL_PRECISE = PRECISE.model_copy(
    update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
)
# --8<-- [end:low-level-precision]

# --8<-- [start:range]
UNCERTAIN = ExperimentSpec(
    experiment="uncertain-rate",
    model=shop,
    until="1 h",
    replications=20,  # 10 or more
    seed=42,
    measures=["tasks.pack_order.wait_mean"],
    # Each replication draws its own value
    inputs_range={"Shop.arrival.orders.rate": Range(low=1.7, high=1.9)},
    # Two values each, so the report has the effect of the change
    sweep={"Shop.resources.packers.current_cap": [3, 4]},
)
# --8<-- [end:range]

# --8<-- [start:low-level-range]
# The same settings, with a model written with the Low-level API
LOW_LEVEL_UNCERTAIN = UNCERTAIN.model_copy(
    update={"model": LowLevelModel(model, sim_id="Shop"), "warmup": WARMUP}
)
# --8<-- [end:low-level-range]


if __name__ == "__main__":
    for spec in (
        CHEAPEST,
        LOW_LEVEL_CHEAPEST,
        FITTED,
        LOW_LEVEL_FITTED,
        PRECISE,
        LOW_LEVEL_PRECISE,
        UNCERTAIN,
        LOW_LEVEL_UNCERTAIN,
    ):
        short: dict = {"until": 300, "replications": 10 if spec.search is None else 2}
        if (
            spec.observed is not None and spec.search is not None
        ):  # its values were measured over this hour
            few = spec.search.model_copy(update={"trials": 3})
            short = {"replications": 2, "search": few}
        if spec.precision is not None:
            short["precision"] = Precision(relative=0.5, max_replications=12)
        result = run_experiment(spec.model_copy(update=short))
        assert (result.output / "report.md").is_file()
        print(spec.experiment, len(result.summary))
