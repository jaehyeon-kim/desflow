"""Compares the models of the `d` cases with the shipped examples they were described from.

Usage:

    uv run --all-extras python grade_descriptions.py RESULT.json [--kept FOLDER]

`RESULT.json` is the file `claude plugin eval` writes with `--json`, run with `--keep-temp`.
Open each kept folder first, with `chmod 700 ROOT ROOT/sealed`. For each run the script copies
the agent's workspace, and runs the `model.yaml` of the copy and the example with the same
end, both with a file sink in place of their own. It compares the two logs with
`desflow compare`. It prints, for each run, the distance of every measure as a multiple of its
noise, the distance between the two halves of the example's log. At 1 or less, the two models
cannot be told apart. A value above 1 can also come from the seed alone, so compare it with the
value that the example gives against itself at another seed. A step that only one of the two logs has is named. `--kept` writes the
copies and the logs to a folder that stays.
"""

import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import yaml
from kept_runs import kept_runs

EXAMPLES = Path(__file__).resolve().parents[3] / "examples"
# Each case's example, and the end both runs get, long enough to compare
CASES = {
    "d1-orders": ("yaml/flow.yaml", 1200),
    "d2-bench": ("yaml/competing_resources.yaml", 1200),
    "d3-dispatch": ("yaml/process_interaction.yaml", 3000),
    "d4-carwash": ("yaml/simpy/carwash.yaml", 1200),
    "d5-cable": ("yaml/simpy/latency.yaml", 100),
    "d6-cinema": ("yaml/simpy/movie_renege.yaml", 120),
    "d7-basket": ("gallery/shoppers_add_items_then_pay_or_abandon.yaml", 3600),
    "d8-signup": ("gallery/visitors_drop_out_at_each_signup_step.yaml", 1200),
    "d9-card": ("gallery/stolen_card_makes_three_large_payments.yaml", 3600),
    "d10-films": ("gallery/film_rental_store.yaml", 604800),
    "d11-traces": ("gallery/requests_become_traces_of_nested_spans.yaml", 1200),
    "d12-auction": ("gallery/auction_streams.yaml", 600),
}
_START = "2026-01-01T00:00:00"
# The field of a record that names its step
STEP = "task"
_RUN = (
    "import sys; from desflow import SimulationContext; "
    "SimulationContext.from_yaml(sys.argv[1]).run()"
)


class _Loader(yaml.SafeLoader):
    """Reads `on` as a key, as desflow does, and not as True."""


_Loader.yaml_implicit_resolvers = {
    first: [(tag, form) for tag, form in found if tag != "tag:yaml.org,2002:bool"]
    for first, found in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_Loader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def record(blueprint: Path, folder: Path, until: float, seed: int) -> Optional[str]:
    """Runs a blueprint with a file sink alone, and returns its error, if any.

    Args:
        blueprint: The model; its own sinks and sources are left out.
        folder: The folder its records go to.
        until: The end of the run, in seconds after its start.
        seed: The random seed.

    Returns:
        The last line of the error, or None.
    """
    folder.mkdir(parents=True)
    try:
        model: Dict[str, Any] = yaml.load(blueprint.read_text("utf-8"), _Loader)
        sink = {"default_path": str(folder / "events.jsonl")}
        model["egress"] = [{"type": "Jsonl", "config": sink, "when": "events"}]
        model.pop("ingress", None)
        settings = model.setdefault("simulation", {})
        settings.update(factor=0, random_seed=seed, logical_start_time=_START)
        model["run"] = {"until": until + float(settings.get("initial_time") or 0)}
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"
    # Beside the agent's file, so that a path in it still leads somewhere
    copy = folder.parent / f"{folder.name}.yaml"
    copy.write_text(yaml.safe_dump(model, sort_keys=False), "utf-8")
    done = subprocess.run(
        [sys.executable, "-c", _RUN, str(copy)],
        cwd=blueprint.parent,
        capture_output=True,
        text=True,
        timeout=600,
    )
    if done.returncode == 0:
        return None
    return (done.stderr.strip().splitlines() or ["no message"])[-1]


def compare(example: Path, model: Path) -> str:
    """Returns each measure's distance as a multiple of its noise, in one line.

    Args:
        example: The folder with the records of the example.
        model: The folder with the records of the agent's model.

    Returns:
        The line, with the steps that one log alone has, or the error of the command.
    """
    command = [str(Path(sys.executable).with_name("desflow")), "compare"]
    done = subprocess.run(
        [*command, str(example), str(model), "--fields", "none", "--json"],
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        return done.stderr.strip()
    parts = []
    for row in json.loads(done.stdout)["measures"]:
        if row["distance"] is None or row["noise"] is None:
            continue
        name = " ".join(filter(None, (row["name"], row["pool"], row["activity"])))
        near = row["distance"] <= row["noise"]
        times = row["distance"] / row["noise"] if row["noise"] else float("inf")
        parts.append(f"{name} {0.0 if near and not row['noise'] else times:.1f}")
    ours, theirs = steps(example), steps(model)
    for label, alone in (("missing", ours - theirs), ("extra", theirs - ours)):
        if alone:
            parts.append(f"{label}: {', '.join(sorted(alone))}")
    return "; ".join(parts)


def steps(folder: Path) -> Set[str]:
    """The names of the steps that the records in a folder hold."""
    return {
        str(json.loads(row)[STEP])
        for path in folder.rglob("*.jsonl")
        for row in path.read_text("utf-8").splitlines()
    }


def main(argv: Optional[List[str]] = None) -> int:
    """Prints one line for each run of a `d` case.

    Args:
        argv: The command line without the program name; None reads `sys.argv`.

    Returns:
        0, or 1 when a run left no model that runs.
    """
    parser = argparse.ArgumentParser(description="Compares models with their examples.")
    parser.add_argument("result", type=Path)
    parser.add_argument("--kept", type=Path)
    args = parser.parse_args(argv)
    runs = kept_runs(json.loads(args.result.read_text("utf-8")), "skill")
    failed = False
    with tempfile.TemporaryDirectory() as temporary:
        base = (args.kept or Path(temporary)).resolve()
        for run in runs:
            if run.task not in CASES:
                continue
            source, until = CASES[run.task]
            example = base / run.task / "example"
            if not example.exists():
                error = record(EXAMPLES / source, example, until, 1)
                if error:
                    raise SystemExit(f"{source}: {error}")
            name = f"{run.task} run {run.run}"
            folder = base / run.task / f"run-{run.run}"
            models = []
            if run.root != "-":
                # Nothing runs in the kept folder, which the agent wrote
                copy = folder.with_name(f"{folder.name}-files")
                shutil.copytree(
                    Path(run.root) / "sealed" / "home" / "cwd",
                    copy,
                    ignore=shutil.ignore_patterns("py", "__pycache__"),
                )
                models = sorted(copy.rglob("model.yaml"))
            if not models:
                print(f"{name}: no model.yaml {run.error}")
                failed = True
                continue
            error = record(models[0], folder, until, 2)
            failed = failed or error is not None
            print(f"{name}: {error or compare(example, folder)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
