"""The blocks of the User Guide pages on writing and running a model: Blueprints,
Live Parameters, Ingress, Builder API, Replications and Experiment Results."""

import contextlib
import json
import os
import re
from pathlib import Path
from typing import Any, Callable, Dict, List

from .capture import (
    ROOT,
    capture,
    cwd,
    event_lines,
    fields,
    load_script,
    printed_lines,
    yaml_records,
)


def replications_telemetry() -> List[str]:
    """Replications: the telemetry a sink receives from three replications."""
    module = load_script("docs/snippets/pages/replications.py")
    # The last digits of a mean differ between macOS and Linux, so the page shows 10
    return [
        re.sub(
            r"('value': )(-?\d+\.\d+(?:e[+-]?\d+)?)",
            lambda m: m.group(1) + f"{float(m.group(2)):.10g}",
            line,
        )
        for line in capture(module.builder)
    ]


def replications_summary() -> List[str]:
    """Replications: the summary of the same three replications."""
    module = load_script("docs/snippets/pages/replications.py")
    result: List[object] = []
    capture(lambda: result.append(module.builder()))
    return result[0].summary_text().split("\n")  # type: ignore[attr-defined]


def replications_warmup() -> List[str]:
    """Replications: the warm-up suggested for the same shop."""
    module = load_script("docs/snippets/pages/replications.py")
    result: List[object] = []
    capture(lambda: result.append(module.settled()))
    return result[0].text().split("\n")  # type: ignore[attr-defined]


def replications_file() -> List[str]:
    """Replications: the file `desflow run --summary` writes for three replications of
    the example, run as the page gives the command in the example's folder."""
    import json
    import shutil
    import tempfile

    from typer.testing import CliRunner

    from desflow.cli import app

    with tempfile.TemporaryDirectory() as folder:
        shutil.copy(ROOT / "examples/yaml/replications.yaml", folder)
        with cwd(Path(folder)):
            result = CliRunner().invoke(
                app,
                ["run", "replications.yaml", "--replications", "3", "--measure",
                 "tasks.pack.wait_mean", "--summary", "result.json"],
            )  # fmt: skip
            assert result.exit_code == 0, result.output
            document = json.loads(Path("result.json").read_text(encoding="utf-8"))
    # The versions depend on the machine, and the last digits of a mean differ between
    # macOS and Linux, so the page shows 10
    document["versions"] = {name: "..." for name in document["versions"]}
    text = json.dumps(document, indent=2)
    return re.sub(
        r"(?<=: )(-?\d+\.\d+(?:e[+-]?\d+)?)",
        lambda m: repr(float(f"{float(m.group(1)):.10g}")),
        text,
    ).split("\n")


def experiment_report() -> List[str]:
    """Experiments: the results, comparison, check and observed part of the
    experiment example's report."""
    import tempfile

    module = load_script("examples/builder/experiment_example.py")
    with tempfile.TemporaryDirectory() as folder:
        with contextlib.redirect_stdout(open(os.devnull, "w")):
            report = module.run(output=Path(folder)).report.split("\n")
    return report[report.index("## Results") : report.index("## Limits") - 1]


def blueprint_error() -> List[str]:
    """Blueprints: what a blueprint with a mistake prints."""
    with cwd(ROOT):
        return printed_lines(
            lambda: load_script("docs/snippets/pages/blueprint_errors.py")
        )


def label_records() -> List[str]:
    """Live Parameters: the ground-truth records the labels sink wrote."""
    import tempfile

    with tempfile.TemporaryDirectory() as folder, cwd(Path(folder)):
        yaml_records("docs/snippets/yaml/ground_truth.yaml")
        lines: List[str] = []
        for file in sorted(Path("labels").glob("*.jsonl")):
            lines += file.read_text(encoding="utf-8").splitlines()
    return [re.sub(r'"timestamp":"[^"]*"', '"timestamp":"..."', line) for line in lines]


def change_lands() -> List[str]:
    """Live Parameters: the packers' capacity before and after a scenario step."""
    lines = yaml_records("docs/snippets/yaml/scenario.yaml")
    return [
        line
        for line in lines
        if "packers.capacity'" in line and fields(line)["sim_ts"] in (20.0, 30.0, 40.0)
    ]


def ingress_old_keys() -> List[str]:
    """Ingress: the line a message with the old keys is skipped with."""
    return printed_lines(lambda: load_script("docs/snippets/pages/ingress_senders.py"))


def builder_first() -> List[str]:
    """Builder API: the first events of the guide's simulation."""
    import runpy

    path = str(ROOT / "docs/snippets/pages/builder.py")
    lines = capture(lambda: runpy.run_path(path, run_name="__main__"))
    return event_lines(lines)[:8]


def run_segments() -> List[str]:
    """Run Length: what the first two segments of the shop read and publish."""
    lines = yaml_records("docs/snippets/yaml/run_segments.yaml")
    return [
        line
        for line in lines
        if "queue_read" in line or "system.simulation.segment" in line
    ][:4]


def run_steps() -> List[str]:
    """Run Length: the first readings that `run.steps` publishes."""
    return yaml_records("docs/snippets/yaml/run_steps.yaml")[:7]


def generated_values() -> List[str]:
    """Blueprints: the first records of the generated-values blueprint."""
    return yaml_records("docs/snippets/yaml/generated_values.yaml")[:2]


def expression_functions() -> List[str]:
    """Blueprints: the orders of the blueprint that reads pi and calls clamp."""
    return yaml_records("docs/snippets/yaml/expression_functions.yaml")


def readable_formulas() -> List[str]:
    """Best Practices: the strips of the rolling pass, which the file with the maths
    generators prints too."""
    lines = yaml_records("docs/snippets/yaml/readable_formulas.yaml")
    assert lines == yaml_records("docs/snippets/yaml/maths_generators.yaml")
    return lines


def named_generators() -> List[str]:
    """Best Practices: the demand of a wave and the clipped distances."""
    return yaml_records("docs/snippets/yaml/named_generators.yaml")


def scenario_switch() -> List[str]:
    """Live Parameters: the phone orders of the blueprint whose scenario turns the
    phone line off at 1 min and on at 2 min."""
    lines = yaml_records("docs/snippets/yaml/scenario_switch.yaml")
    return [line for line in lines if "'key': 'phone_orders-" in line]


def change_one_entry() -> List[str]:
    """Live Parameters: the orders of the blueprint whose scenario changes the price of
    one product and removes another."""
    return yaml_records("docs/snippets/yaml/change_one_entry.yaml")


def decided_record() -> List[str]:
    """Decisions: the record of the first order that the reviewer rejects."""
    log = ROOT / "docs/snippets/yaml/review_orders_log.jsonl"
    for line in log.read_text(encoding="utf-8").splitlines():
        if '"answer": "reject"' in line:
            return [re.sub(r'"timestamp": "[^"]*"', '"timestamp": "..."', line)]
    raise AssertionError("no order of the log is rejected")


def _faults_run(name: str) -> List[Dict[str, Any]]:
    """The records that one file sink of the faults example wrote, in their order."""
    import tempfile

    with tempfile.TemporaryDirectory() as folder, cwd(Path(folder)):
        yaml_records("examples/yaml/faults.yaml")
        files = sorted(
            Path("data/faults").glob(f"{name}_*.jsonl"),
            key=lambda f: f.stat().st_mtime_ns,
        )
        return [
            json.loads(line)
            for file in files
            for line in file.read_text(encoding="utf-8").splitlines()
        ]


def faults_received() -> List[str]:
    """Delivery Faults: an order without its weight, a repeated and a corrected one."""
    by_key: Dict[str, List[Dict[str, Any]]] = {}
    for record in _faults_run("received"):
        if record.get("event_type") == "order_packed":
            by_key.setdefault(record["key"], []).append(record)
    orders = list(by_key.values())
    chosen = [
        next(rows for rows in orders if rows[0]["weight"] is None),
        next(rows for rows in orders if len(rows) == 2 and rows[0] == rows[1]),
        next(rows for rows in orders if len(rows) == 2 and rows[0] != rows[1]),
    ]
    shown = ("sim_ts", "timestamp", "key", "event_type", "weight")
    return [
        json.dumps({name: row[name] for name in shown})
        for rows in chosen
        for row in rows
    ]


def faults_labels() -> List[str]:
    """Delivery Faults: the two labels of the ten minutes in which records are late."""
    return [
        json.dumps(record) for record in _faults_run("labels") if record["sim_ts"] > 0
    ]


def keyed_attributes() -> List[str]:
    """Arrivals and Services: the stores of the blueprint whose keys give their own
    attributes."""
    return yaml_records("docs/snippets/yaml/keyed_attributes.yaml")


def unique_reviews() -> List[str]:
    """Blueprints: the reviews of the blueprint whose unique text reads vars."""
    return yaml_records("docs/snippets/yaml/unique_reviews.yaml")


BLOCKS: Dict[str, Callable[[], List[str]]] = {
    "unique-reviews": unique_reviews,
    "keyed-attributes": keyed_attributes,
    "scenario-switch": scenario_switch,
    "change-one-entry": change_one_entry,
    "decided-record": decided_record,
    "faults-received": faults_received,
    "faults-labels": faults_labels,
    "builder-first": builder_first,
    "generated-values": generated_values,
    "expression-functions": expression_functions,
    "readable-formulas": readable_formulas,
    "named-generators": named_generators,
    "run-segments": run_segments,
    "run-steps": run_steps,
    "ingress-old-keys": ingress_old_keys,
    "label-records": label_records,
    "change-lands": change_lands,
    "blueprint-error": blueprint_error,
    "replications-telemetry": replications_telemetry,
    "replications-summary": replications_summary,
    "replications-warmup": replications_warmup,
    "replications-file": replications_file,
    "experiment-report": experiment_report,
}
