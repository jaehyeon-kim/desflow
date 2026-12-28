"""The steps of Example: Packing Line and Records from Sample or Schema that no record
block runs: the comparison of a changed model, and the runs of the written blueprints."""

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from how_to_support import GUIDES, YAML, copy_into
from typer.testing import CliRunner

from desflow.cli import app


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


def test_the_study_in_python_gives_the_table_of_the_page(desflow, tmp_path):
    """two_packers.py runs the experiment of two_packers.yaml, whose table is on the
    page."""
    copy_into(tmp_path, YAML / "packing_line.yaml")
    desflow("run", "packing_line.yaml")
    desflow(
        "discover", "packing_log", "--noise", "0.1", "--no-run", "--out", "found.yaml",
        "--report", "found.md",
    )  # fmt: skip
    script = [sys.executable, GUIDES / "two_packers.py"]
    subprocess.run([*map(str, script)], check=True, capture_output=True)
    written = (tmp_path / "results/two-packers/comparisons.csv").read_text("utf-8")
    copy_into(tmp_path, GUIDES / "two_packers.yaml")
    desflow("experiment", "two_packers.yaml", "--output", "yaml")
    assert written == (tmp_path / "yaml/comparisons.csv").read_text("utf-8")


def test_a_sink_in_the_discovered_model_gives_a_log_to_compare(desflow, tmp_path):
    copy_into(tmp_path, YAML / "packing_line.yaml")
    desflow("run", "packing_line.yaml")
    desflow(
        "discover", "packing_log", "--noise", "0.1", "--no-run", "--out", "found.yaml",
        "--report", "found.md",
    )  # fmt: skip
    script = [sys.executable, GUIDES / "case_times.py"]
    done = subprocess.run(
        [*map(str, script), "packing_log"],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    counted, mean, most = (line.split(": ")[1] for line in done.stdout.splitlines())
    page = (
        GUIDES.parents[1] / "build-a-model/build-from-a-log/packing-line.md"
    ).read_text("utf-8")
    assert counted == "1462"
    assert (
        f"the mean is {mean} minutes, and nine in ten orders take less than {most}"
        in page
    )
    customers = {
        json.loads(line).get("customer")
        for file in (tmp_path / "packing_log").rglob("*.jsonl")
        for line in file.read_text("utf-8").splitlines()
    } - {None}
    model = tmp_path / "found.yaml"
    text = model.read_text("utf-8")
    assert len(customers) > 1000
    assert not [name for name in customers if name in text]
    script = [sys.executable, GUIDES / "changed_log.py"]
    subprocess.run([*map(str, script)], check=True, capture_output=True)
    built = _events(tmp_path / "changed_log")
    shutil.rmtree(tmp_path / "changed_log")
    model.write_text(text + (GUIDES / "changed_log.yaml").read_text("utf-8"), "utf-8")
    desflow("run", "found.yaml")
    assert _events(tmp_path / "changed_log") == built
    lines = desflow("compare", "packing_log", "changed_log").splitlines()
    measures = {line.split()[0] for line in lines if line.strip()}
    assert {"order", "cycle_time", "resource_use", "field"} <= measures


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
