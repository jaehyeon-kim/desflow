"""The steps of Discover a Model, Fit a Distribution, Replay Recorded Arrivals and Records
from Sample or Schema that no record block runs: the comparison of a changed model, the
runs of the written blueprints, and the comparison with a real log."""

import importlib.util
import json
import math
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from how_to_support import GUIDES, YAML, copy_into
from log_facts import facts
from typer.testing import CliRunner

from desflow.cli import app

DOCS = GUIDES.parents[1]
DATA = DOCS / "assets/data"
SECTION = DOCS / "build-a-model/build-from-your-data"
REPLAY = DOCS / "build-a-model/when-things-happen/replay-recorded-arrivals.md"
AMSTERDAM = "Europe/Amsterdam"
ZONE = ZoneInfo(AMSTERDAM)


@pytest.fixture
def desflow(tmp_path, monkeypatch):
    """Runs a command in the folder of the page, and returns what it prints."""
    monkeypatch.chdir(tmp_path)

    def run(*words):
        result = CliRunner().invoke(app, list(words), catch_exceptions=False)
        assert result.exit_code == 0, result.output
        return result.output

    return run


def _events(folder):
    """The keys, tasks and times of the events in a folder, in order."""
    rows = [
        json.loads(line)
        for file in folder.rglob("*.jsonl")
        for line in file.read_text("utf-8").splitlines()
    ]
    assert rows
    return sorted((row["sim_ts"], row["key"], row["task"]) for row in rows)


def _discover_shop(desflow, folder):
    copy_into(folder, DATA / "shop_log.csv")
    desflow("discover", "shop_log.csv", "--out", "shop.yaml", "--report", "shop.md")


def test_the_study_in_python_gives_the_table_of_the_page(desflow, tmp_path):
    """more_orders.py runs the experiment of more_orders.yaml, whose table is on the
    page, and its rate is 1.2 times that of the discovered model."""
    _discover_shop(desflow, tmp_path)
    script = [sys.executable, GUIDES / "more_orders.py"]
    subprocess.run([*map(str, script)], check=True, capture_output=True)
    written = (tmp_path / "results/more-orders/comparisons.csv").read_text("utf-8")
    copy_into(tmp_path, GUIDES / "more_orders.yaml")
    desflow("experiment", "more_orders.yaml", "--output", "yaml")
    assert written == (tmp_path / "yaml/comparisons.csv").read_text("utf-8")
    model = (tmp_path / "shop.yaml").read_text("utf-8")
    mean = re.search(r"dist: exponential\W+mean: ([\d.]+)", model)
    assert mean, "the arrival of shop.yaml has no mean"
    assert round(1.2 / float(mean[1]), 5) == 0.00346


def test_a_sink_in_the_discovered_model_gives_a_log_to_compare(desflow, tmp_path):
    _discover_shop(desflow, tmp_path)
    script = [sys.executable, GUIDES / "changed_log.py"]
    subprocess.run([*map(str, script)], check=True, capture_output=True)
    built = _events(tmp_path / "changed_log")
    script = [sys.executable, GUIDES / "case_times.py"]
    done = subprocess.run(
        [*map(str, script), "changed_log"], capture_output=True, text=True, check=True
    )
    page = (SECTION / "discover-a-model.md").read_text("utf-8")
    assert done.stdout.strip() in page
    shutil.rmtree(tmp_path / "changed_log")
    model = tmp_path / "shop.yaml"
    text = model.read_text("utf-8")
    model.write_text(text + (GUIDES / "changed_log.yaml").read_text("utf-8"), "utf-8")
    desflow("run", "shop.yaml")
    assert _events(tmp_path / "changed_log") == built
    lines = desflow("compare", "shop_log.csv", "changed_log").splitlines()
    measures = {line.split()[0] for line in lines if line.strip()}
    assert {"order", "arrival_gaps", "cycle_time"} <= measures


def test_a_discovered_model_holds_no_name_of_a_customer(desflow, tmp_path):
    copy_into(tmp_path, YAML / "packing_line.yaml")
    desflow("run", "packing_line.yaml")
    desflow("discover", "packing_log", "--no-run", "--out", "found.yaml")
    customers = {
        json.loads(line).get("customer")
        for file in (tmp_path / "packing_log").rglob("*.jsonl")
        for line in file.read_text("utf-8").splitlines()
    } - {None}
    text = (tmp_path / "found.yaml").read_text("utf-8")
    assert len(customers) > 1000
    assert not [name for name in customers if name in text]


def test_the_log_of_the_section_is_what_its_script_makes():
    script = DOCS.parent / "scripts/shop_log.py"
    spec = importlib.util.spec_from_file_location("shop_log", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.shop_log() == (DATA / "shop_log.csv").read_text("utf-8")


@pytest.mark.parametrize(
    "page, file",
    [
        (SECTION / "index.md", "shop_log.csv"),
        (SECTION / "discover-a-model.md", "shop_log.csv"),
        (SECTION / "fit-a-distribution.md", "shop_log.csv"),
        (REPLAY, "orders.csv"),
    ],
    ids=lambda value: value if isinstance(value, str) else value.stem,
)
def test_a_page_shows_the_first_rows_of_its_data(page, file):
    rows = (DATA / file).read_text("utf-8").splitlines()[:4]
    lines = [line.strip() for line in page.read_text("utf-8").splitlines()]
    start = lines.index(rows[0])
    assert lines[start : start + 4] == rows
    assert f"(../../assets/data/{file})" in page.read_text("utf-8")


def _table(page, first):
    """The rows of the comparison with a real log: the name, and the three numbers."""
    text = page.read_text("utf-8").split("## A Real Log")[1]
    table = text[text.index(first) :].split("\n\n")[0]
    rows = [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in table.splitlines()[2:]
    ]
    return {row[0]: [float(cell) for cell in row[1:4]] for row in rows}


def _compare(desflow, folder, model, files):
    """The facts of the first part of a log, of the rest, and of a run of the model."""
    path = folder / model
    sink = (GUIDES / "changed_log.yaml").read_text("utf-8")
    path.write_text(path.read_text("utf-8") + sink, "utf-8")
    desflow("run", model)
    return [facts(DATA / file, ZONE) for file in files] + [
        facts(folder / "changed_log", ZONE)
    ]


def _assert_shown(shown, found, names, days=()):
    for name, measure in names.items():
        for number, side in zip(shown[name], found):
            value = side[measure] / (24 if name in days else 1)
            # The page rounds to the digits that it shows
            assert abs(number - value) <= 0.051 + 0.005 * number, (name, value)


def test_a_fitted_step_is_as_close_to_the_real_log_as_the_page_says(desflow, tmp_path):
    pytest.importorskip("scipy")
    desflow(
        "fit", str(DATA / "applications_first.csv"), "--activity",
        "Complete application", "--timezone", AMSTERDAM, "--no-run",
        "--out", "applications.yaml",
    )  # fmt: skip
    files = ("applications_first.csv", "applications_rest.csv")
    found = _compare(desflow, tmp_path, "applications.yaml", files)
    shown = _table(SECTION / "fit-a-distribution.md", "| | First two weeks")
    _assert_shown(shown, found, {
        "Minutes for one application, mean": "minutes of work a step, mean",
        "Minutes for one application, median": "minutes of work a step, median",
        "Applications on a usual working day": "steps a working day",
    })  # fmt: skip


def test_a_discovered_model_is_as_close_to_the_real_log_as_the_page_says(
    desflow, tmp_path
):
    pytest.importorskip("pyarrow")
    pytest.importorskip("scipy")
    desflow(
        "discover", str(DATA / "loans_first.parquet"), "--timezone", AMSTERDAM,
        "--no-run", "--out", "loans.yaml", "--report", "loans.md",
    )  # fmt: skip
    files = ("loans_first.parquet", "loans_rest.parquet")
    found = _compare(desflow, tmp_path, "loans.yaml", files)
    shown = _table(SECTION / "discover-a-model.md", "| | First two weeks")
    days = {
        "Days from first to last step, mean": "hours from first to last, mean",
        "Days from first to last step, median": "hours from first to last, median",
        "Days, nine in ten loans take less than": (
            "hours from first to last, nine in ten"
        ),
        "Days of waiting in a loan, mean": "hours without work, mean",
    }
    _assert_shown(shown, found, {
        "Loans on a usual working day": "cases a working day",
        "Steps of a loan": "steps a case",
        "Minutes of work in a step, mean": "minutes of work a step, mean",
        **days,
    }, days)  # fmt: skip


def _shown(value, page):
    """Whether a record on the page has the value. A mean over a long run can differ
    in its last digit between operating systems."""
    numbers = re.findall(r'"value":([-+.0-9eE]+)', page)
    return any(math.isclose(value, float(x), rel_tol=1e-12) for x in numbers)


def _python(name):
    done = subprocess.run(
        [sys.executable, name], capture_output=True, text=True, check=True
    )
    return done.stdout.splitlines()


def _last(desflow, statistic, *words):
    """The last value of a statistic that a run prints."""
    lines = desflow("run", *words, "--stdout").splitlines()
    found = [line for line in lines if f".tasks.{statistic}" in line]
    return json.loads(found[-1])["value"]


def test_the_fit_gives_one_answer_in_every_form(desflow, tmp_path):
    """Fit a Distribution: the blueprint by hand has the service that the command wrote,
    and the three forms print the numbers of the page."""
    scripts = ("fit_a_distribution", "fit_a_distribution_low_level")
    copy_into(
        tmp_path, DATA / "shop_log.csv", YAML / "fit_a_distribution.yaml",
        *(GUIDES / f"{name}.py" for name in scripts),
    )  # fmt: skip
    page = (SECTION / "fit-a-distribution.md").read_text("utf-8")
    desflow("fit", "shop_log.csv", "--activity", "pack", "--no-run")
    settings = r"dist: lognormal\W+mean: ([\d.]+)\W+std: ([\d.]+)"
    fitted = re.search(settings, (tmp_path / "fitted.yaml").read_text("utf-8"))
    by_hand = re.search(settings, (YAML / "fit_a_distribution.yaml").read_text("utf-8"))
    assert fitted and by_hand and fitted.groups() == by_hand.groups()

    wait = _last(desflow, "pack.wait_mean", "fit_a_distribution.yaml")
    packing = _last(desflow, "pack.service_mean", "fit_a_distribution.yaml")
    assert _shown(wait, page) and _shown(packing, page)
    lines = [f"mean packing time: {packing:.0f} s", f"mean wait to pack: {wait:.0f} s"]
    assert "\n    ".join(lines) in page
    assert _python("fit_a_distribution.py")[-2:] == lines
    assert _python("fit_a_distribution_low_level.py")[-2:] == lines


def test_the_replay_gives_one_answer_in_every_form(desflow, tmp_path):
    copy_into(
        tmp_path, DATA / "orders.csv", YAML / "packing_replay.yaml",
        GUIDES / "packing_replay.py", GUIDES / "packing_replay_low_level.py",
    )  # fmt: skip
    page = REPLAY.read_text("utf-8")
    lines = []
    for packers in (3, 2):
        words = ("packing_replay.yaml", "--var", f"PACKERS={packers}")
        wait = _last(desflow, "sort.wait_mean", *words)
        assert _shown(wait, page)
        lines.append(
            f"{packers} packers: an order waits {wait / 60:.1f} minutes to be sorted"
        )
    assert "\n    ".join(lines) in page
    assert _python("packing_replay.py") == lines
    assert _python("packing_replay_low_level.py") == lines


def test_the_script_prints_the_ends_of_the_open_cases(desflow, tmp_path):
    copy_into(tmp_path, YAML / "packing_line.yaml")
    desflow("run", "packing_line.yaml")
    desflow(
        "discover", "packing_log", "--open-at", "2026-03-09T10:00", "--no-run",
        "--out", "today.yaml", "--report", "today.md",
    )  # fmt: skip
    path = os.pathsep.join([str(Path(sys.executable).parent), os.environ["PATH"]])
    script = [sys.executable, GUIDES / "open_case_ends.py"]
    done = subprocess.run(
        [*map(str, script), "today.yaml"],
        capture_output=True, text=True, check=True, env={**os.environ, "PATH": path},
    )  # fmt: skip
    title, *rows = done.stdout.splitlines()
    assert title.split() == ["Case", "Expected", "End", "Earliest", "Latest"]
    model = (tmp_path / "today.yaml").read_text("utf-8")
    assert len(rows) == model.count("key: orders-") > 3
    for row in rows:
        case = row.split()[0]
        mean, first, last = re.findall(r"\d{4}-\d\d-\d\d \d\d:\d\d", row)
        assert case in model
        assert "2026-03-09 10:00" <= first <= mean <= last


def test_the_blueprint_of_the_records_checks_and_runs(desflow, tmp_path):
    copy_into(tmp_path, GUIDES / "order_records.jsonl")
    desflow(
        "payload", "order_records.jsonl", "--by", "event_type", "--out", "orders.yaml"
    )
    desflow("check", "orders.yaml")
    copy_into(tmp_path, GUIDES / "shop_from_records.py")
    desflow("check", "shop_from_records.py")
    # The page's script reads the blueprint: _python("shop_from_records.py") runs none
    built = desflow("run", "shop_from_records.py", "--sample", "5")
    assert built.count('"stream_type"') == 5
    records = [
        json.loads(line)["value"]
        for line in desflow("run", "orders.yaml", "--sample", "5").splitlines()
        if line.startswith("{")
    ]
    sample = (tmp_path / "order_records.jsonl").read_text("utf-8")
    kinds = {}
    for line in sample.splitlines():
        record = json.loads(line)
        kinds.setdefault(record["event_type"], set(record))
    assert len(records) == 5
    for record in records:
        assert set(record) == kinds[record["event_type"]]
        if "customer" in record:
            assert record["customer"]["name"] not in sample
            assert 18 <= record["total"] <= 97


def test_the_blueprint_of_the_schema_checks_and_runs(desflow, tmp_path):
    copy_into(tmp_path, GUIDES / "order.schema.json")
    desflow("payload", "order.schema.json", "--out", "order.yaml")
    desflow("check", "order.yaml")
    assert '"value"' in desflow("run", "order.yaml", "--sample", "5")
