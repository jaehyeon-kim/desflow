"""The blocks of Build a Model from a Log, of Payloads from Your Data, of the Command
Line section on event logs, and of the opening hours in Check Against Theory."""

import atexit
import functools
import shutil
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
def _desk() -> Path:
    """The folder of the guide, after its steps: the log, the two discoveries, and the
    experiment."""
    folder = _new_folder()
    shutil.copy(DOCS / "snippets/yaml/repair_desk.yaml", folder)
    in_folder(folder, "run", "repair_desk.yaml")
    (folder / "first.txt").write_text(
        "\n".join(in_folder(folder, "discover", "repair_log", "--out", "first.yaml")),
        encoding="utf-8",
    )
    in_folder(
        folder, "discover", "repair_log", "--tune",
        "--out", "desk.yaml", "--report", "desk.md",
    )  # fmt: skip
    shutil.copy(DOCS / "snippets/guides/two_technicians.yaml", folder)
    in_folder(folder, "experiment", "two_technicians.yaml")
    return folder


def _report(name: str, start: str, end: str) -> List[str]:
    """Lines of a report, without the blank ones at the end."""
    lines = (_desk() / name).read_text(encoding="utf-8").split("\n")
    return "\n".join(lines_between(lines, start, end)).rstrip("\n").split("\n")


def desk_first() -> List[str]:
    """Build a Model from a Log: the cases and the order at the default noise."""
    lines = (_desk() / "first.txt").read_text(encoding="utf-8").split("\n")
    cases = next(line for line in lines if " cases. " in line)
    return [cases, "", next(line for line in lines if line.startswith("seq("))]


def desk_tuning() -> List[str]:
    """Build a Model from a Log: the settings before and after, and the stages."""
    return _report("desk.md", "| Setting", "## Score")


def desk_order() -> List[str]:
    """Build a Model from a Log: the cases, the order and the branches after tuning."""
    lines = (_desk() / "desk.md").read_text(encoding="utf-8").split("\n")
    cases = next(line for line in lines if " cases. " in line)
    order = next(line for line in lines if line.startswith("seq("))
    return [cases, "", order, "", *_report("desk.md", "| After", "## Arrivals")]


def desk_times() -> List[str]:
    """Build a Model from a Log: the service times and the pools."""
    return _report("desk.md", "## Service Times", "## Waits by Cause")


def desk_fields() -> List[str]:
    """Build a Model from a Log: the fields, and what was copied."""
    return _report("desk.md", "## Fields", "## Log Against a Run")


def desk_score() -> List[str]:
    """Build a Model from a Log: the score on the cases that were kept apart."""
    return _report("desk.md", "| Measure", "A model that is close")


def desk_experiment() -> List[str]:
    """Build a Model from a Log: the results with three technicians and with two."""
    return _report(
        "results/two-technicians/report.md", "| Design | Measure", "## Comparisons"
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
    """Payloads from Your Data: what the command prints for the records."""
    return _payload("order_records.jsonl", "--by", "event_type", "--out", "orders.yaml")


def payload_blueprint() -> List[str]:
    """Payloads from Your Data: the tasks and the end of the run."""
    payload_fields()
    text = (_payloads() / "orders.yaml").read_text(encoding="utf-8")
    return text.rstrip("\n").split("\n")


def payload_schema() -> List[str]:
    """Payloads from Your Data: what the command prints for the schema."""
    return _payload("order.schema.json", "--out", "order.yaml")


@functools.lru_cache(maxsize=None)
def _repairs() -> Path:
    """The folder of the Command Line section, with its log and the discovered model."""
    folder = _new_folder()
    shutil.copy(DOCS / "snippets/guides/repairs.csv", folder)
    in_folder(
        folder, "discover", "repairs.csv", *_COLUMNS,
        "--out", "repairs.yaml", "--report", "repairs.md",
    )  # fmt: skip
    records = in_folder(folder, "run", "repairs.yaml", "--stdout")
    (folder / "repairs.jsonl").write_text("\n".join(records) + "\n", encoding="utf-8")
    return folder


def cli_compare() -> List[str]:
    """Command Line: the log against the records of the discovered model."""
    return in_folder(_repairs(), "compare", "repairs.csv", "repairs.jsonl", *_COLUMNS)


def theory_hours() -> List[str]:
    """Check Against Theory: the shop with opening hours, between its scenario steps."""
    lines = explain("docs/snippets/yaml/explain_opening_hours.yaml")
    return lines_between(
        lines_from(lines, "Between scenario steps"), "Between", "Not estimated:"
    )


BLOCKS: Dict[str, Callable[[], List[str]]] = {
    "desk-first": desk_first,
    "desk-tuning": desk_tuning,
    "desk-order": desk_order,
    "desk-times": desk_times,
    "desk-fields": desk_fields,
    "desk-score": desk_score,
    "desk-experiment": desk_experiment,
    "payload-fields": payload_fields,
    "payload-blueprint": payload_blueprint,
    "payload-schema": payload_schema,
    "cli-compare": cli_compare,
    "theory-hours": theory_hours,
}
