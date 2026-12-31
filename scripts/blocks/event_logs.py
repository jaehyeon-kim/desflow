"""The blocks of Discover a Model, of Fit a Distribution, of Records from Sample or Schema,
of the Command Line section on event logs, and of the opening hours in Check Against
Theory."""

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
def _shop() -> Path:
    """The folder of the two pages, after their steps: the log, the two discoveries, the
    experiment and the fitted step."""
    folder = _new_folder()
    shutil.copy(DOCS / "assets/data/shop_log.csv", folder)
    for options, name in (((), "shop"), (("--tune",), "tuned")):
        in_folder(
            folder, "discover", "shop_log.csv", *options,
            "--out", f"{name}.yaml", "--report", f"{name}.md",
        )  # fmt: skip
    shutil.copy(DOCS / "snippets/guides/more_orders.yaml", folder)
    in_folder(folder, "experiment", "more_orders.yaml")
    printed = in_folder(folder, "fit", "shop_log.csv", "--activity", "pack")
    (folder / "fitted.md").write_text("\n".join(printed), encoding="utf-8")
    return folder


def _report(name: str, start: str, end: str) -> List[str]:
    """Lines of a report, without the blank ones at the end."""
    lines = (_shop() / name).read_text(encoding="utf-8").split("\n")
    return "\n".join(lines_between(lines, start, end)).rstrip("\n").split("\n")


def shop_order() -> List[str]:
    """Discover a Model: the cases, the order of the steps and the branches."""
    lines = (_shop() / "shop.md").read_text(encoding="utf-8").split("\n")
    cases = next(line for line in lines if " cases. " in line)
    order = next(line for line in lines if line.startswith("seq("))
    return [cases, "", order, "", *_report("shop.md", "| After", "## Arrivals")]


def shop_numbers() -> List[str]:
    """Discover a Model: the arrivals, the service times and the pools."""
    return _report("shop.md", "## Arrivals", "## Waits by Cause")


def shop_experiment() -> List[str]:
    """Discover a Model: the waits of today and with more orders."""
    return _report(
        "results/more-orders/report.md", "| Design | Measure", "## Comparisons"
    )


def shop_score() -> List[str]:
    """Discover a Model: the score on the cases that were kept apart."""
    return _report("tuned.md", "| Measure", "A model that is close")


def fit_times() -> List[str]:
    """Fit a Distribution: the families for the packing times."""
    lines = _report("fitted.md", "1661 rows", "## Arrivals")
    return [line for line in lines if line != "```"]


def fit_rest() -> List[str]:
    """Fit a Distribution: the arrivals and the resource."""
    return _report("fitted.md", "## Arrivals", "## Log Against a Run")


def fit_run() -> List[str]:
    """Fit a Distribution: the log against a run of the blueprint."""
    lines = _report("fitted.md", "log: ", "Wrote ")
    return lines[: lines.index("```")]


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
    "shop-order": shop_order,
    "shop-numbers": shop_numbers,
    "shop-experiment": shop_experiment,
    "shop-score": shop_score,
    "fit-times": fit_times,
    "fit-rest": fit_rest,
    "fit-run": fit_run,
    "payload-fields": payload_fields,
    "payload-blueprint": payload_blueprint,
    "payload-schema": payload_schema,
    "cli-compare": cli_compare,
    "theory-hours": theory_hours,
}
