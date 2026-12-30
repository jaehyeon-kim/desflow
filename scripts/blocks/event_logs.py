"""The blocks of Example: Packing Line, of Records from Sample or Schema, of the Command
Line section on event logs, and of the opening hours in Check Against Theory."""

import atexit
import functools
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Callable, Dict, List

from .capture import DOCS
from .commands import explain, in_folder, lines_between, lines_from

_COLUMNS = (
    "--case", "order", "--activity", "step", "--enabled", "ready",
    "--start", "begin", "--end", "finish", "--resource", "who",
    "--timezone", "Australia/Sydney",
)  # fmt: skip


def _new_folder() -> Path:
    folder = Path(tempfile.mkdtemp(prefix="desflow-logs-")).resolve()
    atexit.register(shutil.rmtree, folder, True)
    return folder


@functools.lru_cache(maxsize=None)
def _packing() -> Path:
    """The folder of the guide, after its steps: the log, the two discoveries, and the
    experiment."""
    folder = _new_folder()
    shutil.copy(DOCS / "snippets/yaml/packing_line.yaml", folder)
    in_folder(folder, "run", "packing_line.yaml")
    (folder / "first.txt").write_text(
        "\n".join(in_folder(folder, "discover", "packing_log", "--out", "first.yaml")),
        encoding="utf-8",
    )
    in_folder(
        folder, "discover", "packing_log", "--tune",
        "--out", "found.yaml", "--report", "found.md",
    )  # fmt: skip
    shutil.copy(DOCS / "snippets/guides/two_packers.yaml", folder)
    in_folder(folder, "experiment", "two_packers.yaml")
    return folder


def _report(name: str, start: str, end: str) -> List[str]:
    """Lines of a report, without the blank ones at the end."""
    lines = (_packing() / name).read_text(encoding="utf-8").split("\n")
    return "\n".join(lines_between(lines, start, end)).rstrip("\n").split("\n")


def packing_first() -> List[str]:
    """Example: Packing Line: the cases and the order at the default noise."""
    lines = (_packing() / "first.txt").read_text(encoding="utf-8").split("\n")
    cases = next(line for line in lines if " cases. " in line)
    return [cases, "", next(line for line in lines if line.startswith("seq("))]


def packing_tuning() -> List[str]:
    """Example: Packing Line: the settings before and after, and the stages."""
    return _report("found.md", "| Setting", "## Score")


def packing_order() -> List[str]:
    """Example: Packing Line: the cases, the order and the branches after tuning."""
    lines = (_packing() / "found.md").read_text(encoding="utf-8").split("\n")
    cases = next(line for line in lines if " cases. " in line)
    order = next(line for line in lines if line.startswith("seq("))
    return [cases, "", order, "", *_report("found.md", "| After", "## Arrivals")]


def fit_packing() -> List[str]:
    """Fit a Distribution: the table of candidates for the packing times of the log."""
    folder = _packing()
    script = DOCS / "snippets/guides/log_columns.py"
    subprocess.run([sys.executable, str(script)], cwd=folder, check=True)
    return in_folder(
        folder, "fit", "pack_times.csv", "--column", "pack_seconds", "--lower", "0"
    )


def packing_times() -> List[str]:
    """Example: Packing Line: the service times and the pools."""
    return _report("found.md", "## Service Times", "## Waits by Cause")


def packing_fields() -> List[str]:
    """Example: Packing Line: the fields, and what was copied."""
    return _report("found.md", "## Fields", "## Log Against a Run")


def packing_score() -> List[str]:
    """Example: Packing Line: the score on the cases that were kept apart."""
    return _report("found.md", "| Measure", "A model that is close")


def packing_experiment() -> List[str]:
    """Example: Packing Line: the results with three packers and with two."""
    return _report(
        "results/two-packers/report.md", "| Design | Measure", "## Comparisons"
    )


@functools.lru_cache(maxsize=None)
def _payloads() -> Path:
    """The folder of the guide on payloads, with its two files."""
    folder = _new_folder()
    for name in ("order_records.jsonl", "order.schema.json"):
        shutil.copy(DOCS / "snippets/guides" / name, folder)
    return folder


def _payload(*arguments: str) -> List[str]:
    return in_folder(_payloads(), "payload", *arguments, "--force")


def payload_fields() -> List[str]:
    """Records from Sample or Schema: what the command prints for the records."""
    return _payload("order_records.jsonl", "--by", "event_type", "--out", "orders.yaml")


def payload_blueprint() -> List[str]:
    """Records from Sample or Schema: the tasks and the end of the run."""
    payload_fields()
    text = (_payloads() / "orders.yaml").read_text(encoding="utf-8")
    return text.rstrip("\n").split("\n")


def payload_schema() -> List[str]:
    """Records from Sample or Schema: what the command prints for the schema."""
    return _payload("order.schema.json", "--out", "order.yaml")


@functools.lru_cache(maxsize=None)
def _small_log() -> Path:
    """The folder of the Command Line section, with its log and the discovered model."""
    folder = _new_folder()
    shutil.copy(DOCS / "snippets/guides/packing.csv", folder)
    in_folder(
        folder, "discover", "packing.csv", *_COLUMNS,
        "--out", "packing.yaml", "--report", "packing.md",
    )  # fmt: skip
    records = in_folder(folder, "run", "packing.yaml", "--stdout")
    (folder / "packing.jsonl").write_text("\n".join(records) + "\n", encoding="utf-8")
    return folder


def cli_compare() -> List[str]:
    """Command Line: the log against the records of the discovered model."""
    return in_folder(_small_log(), "compare", "packing.csv", "packing.jsonl", *_COLUMNS)


def theory_hours() -> List[str]:
    """Check Against Theory: the shop with opening hours, between its scenario steps."""
    lines = explain("docs/snippets/yaml/explain_opening_hours.yaml")
    return lines_between(
        lines_from(lines, "Between scenario steps"), "Between", "Not estimated:"
    )


BLOCKS: Dict[str, Callable[[], List[str]]] = {
    "packing-first": packing_first,
    "fit-packing": fit_packing,
    "packing-tuning": packing_tuning,
    "packing-order": packing_order,
    "packing-times": packing_times,
    "packing-fields": packing_fields,
    "packing-score": packing_score,
    "packing-experiment": packing_experiment,
    "payload-fields": payload_fields,
    "payload-blueprint": payload_blueprint,
    "payload-schema": payload_schema,
    "cli-compare": cli_compare,
    "theory-hours": theory_hours,
}
