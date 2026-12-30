"""The pages Data Pipeline Tests, Test a Model, Give an Order Several Items, Little
Room Between Two Machines, and the pandas and experiment parts of other pages: each file
runs as its page says, and gives the figures the page shows."""

import csv
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
from how_to_support import GUIDES, SNIPPETS, YAML, copy_into

from desflow import InMemoryEgress, SimulationContext, run_experiment

ROOT = Path(__file__).resolve().parents[2]
_FULL = SNIPPETS / "full"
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
    assert f"```text\n{lines}\n```" in _page(
        "run-a-study/measure-one-run/analyse-the-event-log.md"
    )
    assert (tmp_path / "waits.png").stat().st_size > 0


def test_the_items_of_each_order_add_up_to_its_total(tmp_path, monkeypatch):
    copy_into(tmp_path, YAML / "orders_with_items.yaml", YAML / "order_total.py")
    monkeypatch.chdir(tmp_path)
    SimulationContext.from_yaml("orders_with_items.yaml").run()
    orders, items = _rows("data", "orders"), _rows("data", "items")
    for order in orders:
        lines = [i for i in items if i["order_id"] == order["order_id"]]
        assert [i["line"] for i in lines] == list(range(1, len(lines) + 1))
        assert round(sum(i["amount"] for i in lines), 2) == order["total"]
    page = _page("generate-and-send-data/related-records/link-orders-to-customers.md")
    assert f"{len(orders)} orders and {len(items)} items" in page
    for row in orders[:2] + items[:3]:
        assert json.dumps(row, separators=(",", ":")) in page


@pytest.mark.parametrize("places", [1, 3, 10])
def test_the_table_of_places_between_two_machines(places, tmp_path):
    text = (_FULL / "several-resources" / "finite_buffer.yaml").read_text(
        encoding="utf-8"
    )
    assert text.count("place: {current_cap: 3") == 1
    model = tmp_path / "line.yaml"
    model.write_text(
        text.replace("place: {current_cap: 3", f"place: {{current_cap: {places}")
    )
    app = SimulationContext.from_yaml(model)
    app.run()
    read = app.env.stats.readings()
    row = (
        f"| {places} | {read['Shop.stats.tasks.label_parcel.finished']:,} "
        f"| {read['Shop.stats.resources.sealer.utilization_avg']:.1f}% "
        f"| {read['Shop.stats.tasks.seal_parcel.wait_mean']:,.0f} s |"
    )
    assert row in _page("build-a-model/resources-and-queues/hold-several-resources.md")


DOWN = """
simulation: {sim_id: D, factor: 0, random_seed: 1}
arrivals:
  jobs: {dist: constant, value: 1, max_events: 4, spawn: work, ATTRIBUTES}
services: {long: {dist: constant, value: 7}}
resources:
  m:
    current_cap: 1
    QUEUE
    breakdown:
      time_to_failure: {dist: constant, value: 10}
      repair: {dist: constant, value: 10}
tasks:
  work: {service: long, resource: m, payload: {event_type: done}}
run: {until: 80}
"""


def _events(text, tmp_path):
    """The key and the status of each event of a model, in order."""
    model = tmp_path / "model.yaml"
    model.write_text(text, encoding="utf-8")
    app = SimulationContext.from_yaml(model)
    sink = InMemoryEgress()
    app.add_egress(sink)
    app.run()
    return [
        (r["key"], r.get("status") or r.get("event_type"), r["sim_ts"])
        for r in sink.table("events").to_pylist()
    ], app.env.stats.readings()


def test_an_interrupted_order_is_last_or_first_as_the_breakdowns_page_says(tmp_path):
    attributes, queue = (
        "attributes: {came: {gen: expr, expr: t}}",
        "queue: {rank: attr.came}",
    )
    page = _page("build-a-model/resources-and-queues/model-breakdowns.md")
    assert f"`{attributes}`" in page and f"`{queue}`" in page
    last, _ = _events(DOWN.replace(", ATTRIBUTES", "").replace("QUEUE", ""), tmp_path)
    first, _ = _events(
        DOWN.replace("ATTRIBUTES", attributes).replace("QUEUE", queue), tmp_path
    )
    # The machine is repaired at 20 seconds
    assert ("jobs-3", "started", 20) in last and ("jobs-2", "resumed", 40) in last
    assert ("jobs-2", "resumed", 20) in first


def test_the_wait_of_a_parent_task_is_the_time_in_the_system(tmp_path):
    visit = "visit: {wait: {all: {done: {task: pack_order}}}, payload: null}"
    _, readings = _events(
        f"""
simulation: {{sim_id: Shop, factor: 0, random_seed: 1}}
arrivals: {{orders: {{dist: constant, value: 10, max_events: 3, spawn: visit}}}}
tasks:
  {visit}
  pack_order: {{service_time: 2, payload: null, next: load}}
  load: {{service_time: 3, payload: null}}
stats: {{level: typical}}
run: {{until: 60}}
""",
        tmp_path,
    )
    assert readings["Shop.stats.tasks.visit.wait_mean"] == 5


def test_a_sealed_parcel_keeps_the_sealer_when_an_urgent_one_comes(tmp_path):
    preempt = (
        'preempt: {when: "request.rank < holder.rank and holder.attr.sealed == 0", '
        "victim: holder.rank}"
    )
    assert f"`{preempt}`" in _page(
        "build-a-model/resources-and-queues/hold-several-resources.md"
    )
    model = f"""
simulation: {{sim_id: B, factor: 0, random_seed: 1}}
arrivals:
  reg: {{dist: constant, value: 1, max_events: 3, spawn: seal_parcel, attributes: {{tier: 1, sealed: 0}}}}
  rush: {{dist: constant, value: 10, max_events: 1, spawn: seal_rush, attributes: {{tier: 0, sealed: 0}}}}
resources:
  sealer: {{current_cap: 1, queue: {{rank: attr.tier}}, {preempt}}}
  place: {{current_cap: 1}}
  labeller: {{current_cap: 1}}
tasks:
  seal_parcel: {{service_time: 1, resource: sealer, set: {{sealed: 1}}, keep: [sealer], payload: null, next: move_to_belt}}
  seal_rush: {{service_time: 5, resource: sealer, payload: {{event_type: rush_sealed}}}}
  move_to_belt: {{resource: place, service_time: 0, keep: [place], payload: null, next: label_parcel}}
  label_parcel: {{service_time: 20, resource: labeller, payload: null}}
run: {{until: 100}}
"""
    kept, _ = _events(model, tmp_path)
    plain, _ = _events(model.replace(preempt, "preempt: true"), tmp_path)
    # The third parcel waits in the sealer from 4 until the second leaves the place at 22
    assert ("rush-1", "rush_sealed", 27) in kept
    assert "preempted" not in [status for _, status, _ in kept]
    assert ("reg-3", "preempted", 10) in plain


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
    page = _page("build-a-model/custom-logic-in-code/external-decisions.md")
    assert (
        f"waits {-wait['difference']:.0f} seconds less before it is packed "
        f"(between {-wait['high']:.0f} and {-wait['low']:.0f})"
    ) in page
    assert f"{-packed['difference']:.0f} fewer orders" in page
    bad = found["tasks.chargeback.finished"]
    assert (
        f"With the rule {bad['baseline_mean']:.0f} bad orders are packed, "
        f"and with the model {bad['variant_mean']:.0f}."
    ) in page


@pytest.mark.parametrize(
    ("model", "test"),
    [
        ("orders.py", "test_records_builder.py"),
        ("orders_low_level.py", "test_records_low_level.py"),
    ],
)
def test_the_python_shops_make_the_records_of_the_blueprint(tmp_path, model, test):
    folder = SNIPPETS / "ci"
    copy_into(tmp_path, folder / model, folder / test)
    copy_into(tmp_path, folder / "shop_records.yaml", folder / "test_records.py")
    # The records of the blueprint are the saved ones, and the Python shop meets them
    _python("test_records.py", tmp_path)
    command = [sys.executable, "-m", "pytest", test, "-q"]
    done = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True)
    assert "2 passed" in done.stdout, done.stdout
    script = tmp_path / model
    script.write_text(script.read_text("utf-8").replace("value=1.5", "value=1.6"))
    done = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True)
    assert "1 failed, 1 passed" in done.stdout, done.stdout


def test_the_records_test_without_kafka_passes_and_fails(tmp_path):
    folder = SNIPPETS / "ci"
    copy_into(tmp_path, folder / "shop_records.yaml", folder / "test_records.py")
    command = [sys.executable, "-m", "pytest", "test_records.py", "-q"]
    _python("test_records.py", tmp_path)
    done = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True)
    assert "2 passed" in done.stdout, done.stdout
    blueprint = tmp_path / "shop_records.yaml"
    blueprint.write_text(blueprint.read_text("utf-8").replace("high: 5", "high: 6"))
    done = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True)
    assert "1 failed, 1 passed" in done.stdout, done.stdout


def test_the_shop_needs_three_packers_as_the_pages_say(tmp_path, monkeypatch):
    result = _experiment(
        tmp_path,
        monkeypatch,
        YAML / "monday_packers_experiment.yaml",
        YAML / "monday_packers.yaml",
    )
    page = _page("run-a-study/compare-designs/number-of-workers.md")
    told = _page("learn/concepts/readiness-and-reporting.md")
    measures = {(row["variant"], row["statistic"]): row for row in result.summary}
    for count, variant in ((2, "two"), (3, "three"), (4, "four")):
        wait = measures[variant, "tasks.pack_order.wait_mean"]
        busy = measures[variant, "resources.packers.utilization_avg"]["mean"]
        low = (wait["mean"] - wait["half_width"]) / 60
        high = (wait["mean"] + wait["half_width"]) / 60
        assert (
            f"| {count} | {wait['mean'] / 60:.1f} minutes | {low:.1f} to {high:.1f} "
            f"| {busy:.0f}% |"
        ) in page
        if variant == "three":
            assert f"waits {wait['mean'] / 60:.1f} minutes on average" in told
            assert f"95% interval of {low:.1f} to {high:.1f} minutes" in told
    mornings = [
        row["value"] / 60
        for row in result.results
        if (row["variant"], row["statistic"]) == ("three", "tasks.pack_order.wait_mean")
    ]
    over = sum(wait > 10 for wait in mornings)
    assert f"over 10 minutes on {over} of the {len(mornings)} mornings" in page
    assert f"{max(mornings):.1f} minutes on the worst" in page
    assert f"it was {max(mornings):.1f} minutes" in told
    saved = -result.comparisons[0]["difference"] / 60
    assert f"A fourth packer saves {saved:.1f} minutes" in page
    assert f"save about {saved:.1f} minutes" in told


def test_shorter_packing_cuts_the_wait_as_the_page_says(tmp_path, monkeypatch):
    result = _experiment(
        tmp_path,
        monkeypatch,
        YAML / "packing_times_experiment.yaml",
        YAML / "queues_and_capacity.yaml",
    )
    row = result.comparisons[0]
    half = (row["high"] - row["low"]) / 2
    assert (f"a gain of {-row['difference']:.2f} ± {half:.2f} seconds") in _page(
        "learn/concepts/output-analysis.md"
    )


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
    ) in _page("run-a-study/compare-designs/search-and-calibrate.md")


@pytest.mark.parametrize(("more", "ends"), [(0, "1 passed"), (1, "1 failed")])
def test_the_ci_test_of_a_pipeline_passes_and_fails(tmp_path, more, ends):
    """A pipeline that counts each order once passes, and one that counts another fails."""
    test = SNIPPETS / "ci" / "test_pipeline.py"
    copy_into(
        tmp_path, GUIDES / "faulty_shop_builder.py", GUIDES / "right_total.py", test
    )
    _python("faulty_shop_builder.py", tmp_path)
    counted = re.search(r"should count: (\d+)", _python("right_total.py", tmp_path))
    (tmp_path / "data/count.txt").write_text(str(int(counted[1]) + more))
    command = [sys.executable, "-m", "pytest", test.name, "-q"]
    run = subprocess.run(command, cwd=tmp_path, capture_output=True, text=True)
    assert ends in run.stdout, run.stdout


@pytest.mark.parametrize("form", ["", "_low_level"])
def test_the_policy_study_in_python_gives_the_experiment(tmp_path, monkeypatch, form):
    names = ("review_policy_experiment.yaml", "review_policy.yaml")
    script = f"review_policy_study{form}.py"
    files = [YAML / name for name in (*names, "review_policy_logic.py")]
    files.append(_FULL / "decisions" / script)
    expected = _experiment(tmp_path, monkeypatch, *files)
    _python(script, tmp_path)
    written = tmp_path / "results" / "review-policy" / "comparisons.csv"
    with written.open(encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == len(expected.comparisons) == 3
    for row, other in zip(rows, expected.comparisons, strict=True):
        assert row["measure"] == other["measure"]
        assert float(row["difference"]) == pytest.approx(other["difference"])
        assert float(row["half_width"]) == pytest.approx(other["half_width"])


@pytest.mark.parametrize("script", ["review_orders.py", "review_orders_low_level.py"])
def test_the_review_shops_print_the_records_of_the_blueprint(tmp_path, script):
    copy_into(tmp_path, YAML / "review_orders.yaml", YAML / "review_orders_logic.py")
    copy_into(tmp_path, _FULL / "decisions" / script)
    desflow = Path(sys.executable).with_name("desflow")
    command = [str(desflow), "run", "review_orders.yaml"]

    def records(*words):
        done = subprocess.run(
            words, cwd=tmp_path, capture_output=True, text=True, check=True
        )
        rows = [json.loads(x) for x in done.stdout.splitlines() if x[:1] == "{"]
        return [{k: v for k, v in row.items() if k != "timestamp"} for row in rows]

    expected = records(*command)
    assert len(expected) > 100
    assert records(sys.executable, script) == expected
