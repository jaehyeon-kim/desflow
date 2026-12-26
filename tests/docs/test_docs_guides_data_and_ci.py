"""The pages Data for a Fraud Model, Run Tests in CI, Give an Order Several Items, Little
Room Between Two Machines, and the pandas and experiment parts of other pages: each file
runs as its page says, and gives the figures the page shows."""

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from how_to_support import GUIDES, SNIPPETS, YAML, copy_into, kafka_messages
from how_to_support import load_from as _load_from

from desflow import SimulationContext, run_experiment

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"


def _page(name):
    return (DOCS / name).read_text(encoding="utf-8")


def _python(script, folder):
    done = subprocess.run(
        [sys.executable, script],
        cwd=folder,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout


def _rows(folder, name):
    """Every record of a sink's files, which have a random part in their names."""
    return [
        json.loads(line)
        for path in sorted(Path(folder).glob(f"{name}*.jsonl"))
        for line in path.read_text(encoding="utf-8").splitlines()
    ]


def test_the_rules_score_the_fraud_data_as_the_page_shows(tmp_path, monkeypatch):
    pytest.importorskip("pandas")
    copy_into(tmp_path, YAML / "fraud_data.yaml", GUIDES / "fraud_model.py")
    monkeypatch.chdir(tmp_path)
    SimulationContext.from_yaml("fraud_data.yaml").run()
    monkeypatch.syspath_prepend(str(tmp_path))
    printed = _python("fraud_model.py", tmp_path)
    assert f"```text\n{printed}```" in _page("testing/fraud-model-data.md")


def test_the_waits_in_pandas_are_those_of_the_page(tmp_path):
    pytest.importorskip("pandas")
    pytest.importorskip("matplotlib")
    copy_into(
        tmp_path, GUIDES / "analyse_the_event_log.py", GUIDES / "events_in_pandas.py"
    )
    _python("analyse_the_event_log.py", tmp_path)
    printed = _python("events_in_pandas.py", tmp_path)
    # pandas pads the header line with spaces, which the page leaves out
    lines = "\n".join(line.rstrip() for line in printed.splitlines())
    assert f"```text\n{lines}\n```" in _page("how-to/analysis/analyse-the-event-log.md")
    assert (tmp_path / "waits.png").stat().st_size > 0


def test_the_items_of_each_order_add_up_to_its_total(tmp_path, monkeypatch):
    copy_into(tmp_path, YAML / "orders_with_items.yaml")
    monkeypatch.chdir(tmp_path)
    SimulationContext.from_yaml("orders_with_items.yaml").run()
    orders, items = _rows("data", "orders"), _rows("data", "items")
    for order in orders:
        lines = [i for i in items if i["order_id"] == order["order_id"]]
        assert [i["line"] for i in lines] == list(range(1, len(lines) + 1))
        assert round(sum(i["amount"] for i in lines), 2) == order["total"]
    page = _page("how-to/generate-data/look-up-other-records.md")
    assert f"{len(orders)} orders and {len(items)} items" in page
    for row in orders[:2] + items[:3]:
        assert json.dumps(row, separators=(",", ":")) in page


@pytest.mark.parametrize("places", [1, 3, 10])
def test_the_table_of_places_between_two_machines(places, tmp_path):
    text = (YAML / "finite_buffer.yaml").read_text(encoding="utf-8")
    assert text.count("place: {current_cap: 3") == 1
    model = tmp_path / "line.yaml"
    model.write_text(
        text.replace("place: {current_cap: 3", f"place: {{current_cap: {places}")
    )
    app = SimulationContext.from_yaml(model)
    app.run()
    read = app.env.stats.readings()
    row = (
        f"| {places} | {read['Line.stats.tasks.finish_part.finished']:,} "
        f"| {read['Line.stats.resources.mill.utilization_avg']:.1f}% "
        f"| {read['Line.stats.tasks.mill_part.wait_mean']:,.0f} s |"
    )
    assert row in _page("user-guide/resources/several-resources.md")


def _experiment(tmp_path, monkeypatch, *files):
    """The result of an experiment, run in a folder of its own."""
    copy_into(tmp_path, *files)
    monkeypatch.chdir(tmp_path)
    return run_experiment(files[0].name)


def test_the_model_and_the_rule_differ_as_the_page_says(tmp_path, monkeypatch):
    result = _experiment(
        tmp_path,
        monkeypatch,
        YAML / "review_policy_experiment.yaml",
        YAML / "review_policy.yaml",
        YAML / "review_policy_logic.py",
    )
    found = {row["measure"]: row for row in result.comparisons}
    wait = found["tasks.pack_order.wait_mean"]
    packed = found["tasks.pack_order.finished"]
    page = _page("user-guide/tasks-and-processes/decisions.md")
    assert (
        f"waits {-wait['difference']:.0f} seconds less before it is packed "
        f"(between {-wait['high']:.0f} and {-wait['low']:.0f})"
    ) in page
    assert f"{-packed['difference']:.0f} fewer orders" in page


def test_three_and_four_packers_wait_as_the_page_says(tmp_path, monkeypatch):
    result = _experiment(
        tmp_path,
        monkeypatch,
        YAML / "staffing_experiment.yaml",
        YAML / "trusting_results.yaml",
    )
    row = result.comparisons[0]
    assert (
        f"mean wait is {row['baseline_mean']:.2f} seconds, "
        f"and with four it is {row['variant_mean']:.2f}"
    ) in _page("user-guide/results/search-and-calibrate.md")


def test_the_ci_example_makes_the_same_records_twice(tmp_path, monkeypatch):
    """The two tests of the page need Kafka: tests/integration runs them against one."""
    monkeypatch.chdir(tmp_path)
    module = _load_from(SNIPPETS / "ci", "test_orders")
    seen = []
    for _ in range(2):
        shutil.rmtree("data", ignore_errors=True)
        with kafka_messages() as (sent, _):
            SimulationContext.from_yaml(SNIPPETS / "ci" / "orders.yaml").run()
        lines = module.sent_lines()
        assert len(lines) == len(sent) > 0
        seen.append(lines)
    assert seen[0] == seen[1]
