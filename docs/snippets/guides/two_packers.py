"""What would the waits be with two packers instead of three?

The Python form of two_packers.yaml: the model is found.yaml, which desflow discover
wrote from the log of the packing line. Run it with: python two_packers.py
"""

from desflow import Compare, ExperimentSpec, run_experiment

EXPERIMENT = ExperimentSpec(
    experiment="two-packers",
    question="How long do orders wait with two packers instead of three?",
    model="found.yaml",
    until="10 days",
    replications=10,
    seed=42,
    measures=[
        "resources.packers.utilization_avg",
        "tasks.sort.wait_mean",
        "tasks.pack.wait_mean",
    ],
    variants={"three": {}, "two": {"Discovered.resources.packers.current_cap": 2}},
    compare=[Compare(baseline="three", variant="two")],
)

if __name__ == "__main__":
    run_experiment(EXPERIMENT)
