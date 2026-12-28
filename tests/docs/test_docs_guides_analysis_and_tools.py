"""The pages on testing, logs and tools show what `desflow test` and the blueprint
tests print, the lines of the Check Against Theory list hold, and the recommender of
Call Python from YAML ranks the same in every form."""

import contextlib
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from how_to_support import GUIDES, YAML, copy_into
from how_to_support import load_from as _load_from
from typer.testing import CliRunner

from desflow.cli import app

ROOT = Path(__file__).resolve().parents[2]
PAGE = (ROOT / "docs/run-a-study/check-the-model/test-a-model.md").read_text("utf-8")


def _desflow(*words):
    result = CliRunner().invoke(app, ["test", *words], catch_exceptions=False)
    return result.exit_code, result.output


@pytest.mark.parametrize("form", ["yaml", "builder"])
def test_desflow_test_passes_the_tests_of_each_form(form, tmp_path, monkeypatch):
    """The two tests of the page pass in the blueprint and in the builder file, and
    the page shows the lines they print."""
    monkeypatch.chdir(tmp_path)
    if form == "yaml":
        copy_into(tmp_path, YAML / "test_a_model.yaml")
        name = "test_a_model.yaml"
        holder = name
    else:
        copy_into(tmp_path, GUIDES / "test_a_model.py")
        shutil.copy(YAML / "test_a_model_tests.yaml", tmp_path / "tests.yaml")
        name = "test_a_model.py"
        holder = "tests.yaml"
    code, output = _desflow(name)
    assert code == 0
    assert output == f"ok {holder}: two packers\nok {holder}: another seed\n"
    if form == "yaml":
        assert f"```text\n{output}```" in PAGE


def test_a_test_that_differs_prints_the_page_lines_and_fix_repairs_it(
    tmp_path, monkeypatch
):
    """`finished: 300` in place of 284 fails with the lines the page shows, and
    `--fix` writes the measured value."""
    monkeypatch.chdir(tmp_path)
    blueprint = tmp_path / "test_a_model.yaml"
    blueprint.write_text(
        (YAML / "test_a_model.yaml")
        .read_text("utf-8")
        .replace("finished: 284", "finished: 300")
    )
    code, output = _desflow("test_a_model.yaml")
    assert code == 1
    assert f"```text\n{output}```" in PAGE
    code, output = _desflow("--fix", "test_a_model.yaml")
    assert code == 0 and output.startswith("fixed test_a_model.yaml: two packers")
    assert "finished: 284" in blueprint.read_text("utf-8")
    assert _desflow("test_a_model.yaml")[0] == 0


EXPLAIN = (ROOT / "docs/reference/how-explain-works.md").read_text("utf-8")


def _explain(tmp_path, text):
    from desflow import SimulationContext

    path = tmp_path / "model.yaml"
    path.write_text(text)
    return SimulationContext.from_yaml(path).analyze()


def test_the_formulas_leave_out_a_task_an_interrupt_names(tmp_path):
    """Check Against Theory lists a task that an `interrupt` names, and a task another
    task starts, among the tasks the formulas leave out; the analysis does the same."""
    explanation = _explain(
        tmp_path,
        "simulation: {sim_id: S, factor: 0}\n"
        "resources: {m: {current_cap: 1}}\n"
        "signals: {stop: {on: [{interrupt: {task: work}}]}}\n"
        "arrivals:\n"
        "  a: {dist: exponential, rate: 0.5, spawn: work}\n"
        "  b: {dist: exponential, rate: 0.1, spawn: boss}\n"
        "tasks:\n"
        "  work: {resource: m, service_time: 1, payload: {}, on_interrupt: abandon,"
        " on: [{spawn: {task: side}}]}\n"
        "  boss: {payload: {}, signal: stop}\n"
        "  side: {payload: {}}\n",
    )
    by_name = {task.name: task for task in explanation.tasks}
    assert by_name["work"].rate is None
    assert "interruptions (an interrupt names it)" in by_name["work"].reason
    assert by_name["side"].rate is None and "work" in by_name["side"].reason
    assert (
        "a task that an `interrupt` names, in a task, an `on:` or `listen`" in EXPLAIN
    )
    assert "a task started by an `on:` or `listen` entry" in EXPLAIN


def test_the_list_of_what_the_formulas_leave_out_names_each_feature_with_its_effect():
    """Each feature that explain/features.py reports is on the page, in the row whose
    effect is the one `explain` has: a task feature marks the task and every task after
    it, an arrival feature the arrival and every task after it, a resource feature the
    tasks that use the resource and every task after them."""
    from desflow.explain import features

    block = EXPLAIN.split("| What the model has | What it marks |\n")[1]
    rows = [row.strip("| ") for row in block.split("\n\n")[0].splitlines()[1:]]
    effects = {
        features.INTERRUPTED: ("task that an `interrupt` names", "that task and every"),
        features.SPAWN_COUNT: ("spawn `count` other than 1", "that task and every"),
        features.PICKED_RESOURCE: ("`key` or `lowest`", "that task and every"),
        features.GROUPED_ARRIVALS: (
            "`group` other than 1",
            "the tasks it starts and every",
        ),
        features.INACTIVE_ARRIVAL: ("`active: false`", "the tasks it starts and every"),
        features.RESOURCE_FAMILY: (
            "resource family",
            "the tasks that use it and every",
        ),
        features.CHANGED_CAPACITY: (
            "capacity that an `on:` entry sets",
            "the tasks that use it and every",
        ),
    }
    for feature, (words, effect) in effects.items():
        found = [row for row in rows if words in row]
        assert len(found) == 1, f"{feature}: {len(found)} rows name {words!r}"
        assert found[0].split(" | ")[-1].startswith(effect), feature


def test_a_grouped_or_inactive_arrival_takes_its_tasks_out_of_the_formulas(tmp_path):
    """An arrival with a `group` other than 1, or `active: false`, has no rate, and
    neither has the task after it."""
    for key in ("group: 2", "active: false"):
        explanation = _explain(
            tmp_path,
            "simulation: {sim_id: S, factor: 0}\n"
            "resources: {m: {current_cap: 1}}\n"
            "services: {s: {dist: exponential, rate: 1}}\n"
            f"arrivals: {{a: {{dist: exponential, rate: 0.5, spawn: work, {key}}}}}\n"
            "tasks: {work: {resource: m, service: s, payload: {}}}\n",
        )
        assert explanation.arrivals[0].rate is None, key
        assert explanation.tasks[0].rate is None, key


# --- Call Python from YAML ---------------------------------------------------------


class _Valkey(dict):
    """A stand-in for the Valkey client: the two calls the page makes."""

    def mget(self, keys):
        return [self.get(key) for key in keys]

    def set(self, key, value):
        self[key] = value


def _visit_lines(form, tmp_path, monkeypatch, capsys):
    """Runs one form of the recommender shop against the stand-in and returns the JSON
    records it prints, without their clock timestamps."""
    import json

    from desflow import SimulationContext

    tmp_path.mkdir()
    copy_into(
        tmp_path,
        GUIDES / "call_python_ranking.py",
        GUIDES / "call_python_seed.py",
        GUIDES / "call_python.py",
        GUIDES / "call_python_low_level.py",
        YAML / "call_python.yaml",
    )
    monkeypatch.chdir(tmp_path)
    for name in ("call_python_ranking", "call_python_seed", "call_python"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    ranking = _load_from(tmp_path, "call_python_ranking")
    monkeypatch.setitem(sys.modules, "call_python_ranking", ranking)
    seed = _load_from(tmp_path, "call_python_seed")
    client = _Valkey()
    seed.seed(client)
    monkeypatch.setattr(ranking, "CLIENT", client)
    if form == "yaml":
        SimulationContext.from_yaml(tmp_path / "call_python.yaml").run()
    elif form == "builder":
        _load_from(tmp_path, "call_python").build_shop().run(until=1)
    else:
        low_level = _load_from(tmp_path, "call_python_low_level")
        env = low_level.shop()
        env.run(until=1)
        env.teardown()
    records = [
        json.loads(line)
        for line in capsys.readouterr().out.splitlines()
        if line.startswith("{")
    ]
    for record in records:
        record.pop("timestamp", None)
    return records


def test_the_recommender_forms_rank_alike_and_match_a_reference_score(
    tmp_path, monkeypatch, capsys
):
    """Ten visits in each form, with the same features and the same three products,
    and the three products are the ones a separate computation of the LinUCB score
    ranks first."""
    import json

    import numpy as np

    runs = {
        form: _visit_lines(form, tmp_path / form, monkeypatch, capsys)
        for form in ("yaml", "builder", "low_level")
    }
    for form in runs:
        assert len(runs[form]) == 10
    assert runs["yaml"] == runs["builder"] == runs["low_level"]
    seed_models = _load_from(tmp_path / "yaml", "call_python_seed").MODELS
    identity = {"A_inv": np.eye(3), "b": np.zeros(3)}
    for record in runs["yaml"]:
        x = np.array(record["value"]["features"])
        scores = {}
        for pid in ("p1", "p2", "p3", "p4", "p5"):
            model = seed_models.get(pid, identity)
            a_inv, b = np.array(model["A_inv"]), np.array(model["b"])
            scores[pid] = x @ a_inv @ b + 1.0 * np.sqrt(x @ a_inv @ x)
        best = sorted(scores, key=scores.get, reverse=True)[:3]
        assert record["value"]["shown"] == best
    page = (
        ROOT / "docs/build-a-model/custom-logic-in-code/call-python-from-yaml.md"
    ).read_text("utf-8")
    shown = [
        re.sub(r'"timestamp":"[^"]*",', "", line)
        for line in re.search(r"```text\n(\{.*?)```", page, re.S)[1].splitlines()
    ]
    assert [json.loads(line) for line in shown] == runs["yaml"][:3]


def _run_forms(folder, blueprint, scripts, script):
    """Runs a page's shop as YAML, Builder and Low-level, each in a folder of its own,
    and gives what the page's script prints, which has to be the same for all three."""
    from desflow import SimulationContext

    def python(path, cwd):
        return subprocess.run(
            [sys.executable, path], cwd=cwd, capture_output=True, text=True, check=True
        ).stdout

    printed = set()
    for form in ("yaml", *scripts):
        place = folder / form
        place.mkdir()
        if form == "yaml":
            with contextlib.chdir(place):
                SimulationContext.from_yaml(blueprint).run()
        else:
            python(GUIDES / form, place)
        printed.add(python(GUIDES / script, place))
    assert len(printed) == 1, printed
    return printed.pop()


def test_the_right_total_is_that_of_the_page(tmp_path):
    printed = _run_forms(
        tmp_path,
        YAML / "test_a_data_pipeline.yaml",
        ["faulty_shop_builder.py", "faulty_shop_low_level.py"],
        "right_total.py",
    )
    page = (ROOT / "docs/test-your-systems/test-a-data-pipeline.md").read_text("utf-8")
    assert f"```text\n{printed}```" in page
    packed, lost, arrived, should = re.findall(r": (\d+)$", printed, re.M)
    assert int(should) == int(packed) - int(lost) < int(arrived)
    assert f"| {should} | nothing: " in page
    assert f"the right answer is {should} and not {packed}." in page
    named = subprocess.run(
        [sys.executable, GUIDES / "name_the_faults.py"],
        cwd=tmp_path / "yaml", capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    assert f"```text\n{named}```" in page
    assert f"'lost': {lost}" in named


def test_the_script_names_every_kind_of_fault(tmp_path):
    text = (YAML / "test_a_data_pipeline.yaml").read_text("utf-8")
    more = """\
      null_field: {rate: 0.02, fields: [weight]}
      shift_time: {rate: 0.02, seconds: -1 h}
      change_value: {rate: 0.02, fields: {weight: 9}}
"""
    before = "      drop: {rate: 0.02}\n"
    assert text.count(before) == 1
    (tmp_path / "shop.yaml").write_text(text.replace(before, before + more), "utf-8")
    from desflow import SimulationContext

    with contextlib.chdir(tmp_path):
        SimulationContext.from_yaml("shop.yaml").run()
    named = subprocess.run(
        [sys.executable, GUIDES / "name_the_faults.py"],
        cwd=tmp_path, capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    kinds = ("late", "repeated", "lost", "corrected", "wrong time", "field emptied")
    counts = {k: int(n) for k, n in re.findall(r"'([a-z ]+)': (\d+)", named)}
    # 2 in 100 of about 4,350 orders, 3 in 100 repeated and 5 in 100 late
    assert all(50 < counts[kind] < 280 for kind in kinds), counts


def test_the_alert_is_scored_as_the_page_shows(tmp_path):
    printed = _run_forms(
        tmp_path,
        YAML / "test_a_pipeline.yaml",
        ["rush_builder.py", "rush_low_level.py"],
        "score_the_alert.py",
    )
    page = (ROOT / "docs/test-your-systems/test-an-alert.md").read_text("utf-8")
    assert f"```text\n{printed}```" in page


def test_the_day_has_the_rushes_of_the_page(tmp_path):
    printed = _run_forms(
        tmp_path,
        YAML / "test_a_pipeline_day.yaml",
        ["rush_day_builder.py", "rush_day_low_level.py"],
        "score_the_alert.py",
    )
    rushes = re.search(r"of (\d+)", printed)[1]
    page = (ROOT / "docs/test-your-systems/test-an-alert.md").read_text("utf-8")
    assert f"It has {rushes} rushes to find." in page


def test_a_function_of_a_blueprint_is_tested_without_a_run(tmp_path):
    import subprocess

    copy_into(tmp_path, GUIDES / "test_review.py", YAML / "review_policy_logic.py")
    ran = subprocess.run(
        [sys.executable, "-m", "pytest", "test_review.py", "-p", "no:cacheprovider"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert " 3 passed in " in ran.stdout, ran.stdout


def test_run_before_runs_its_function_when_the_run_starts(tmp_path, monkeypatch):
    """The Run Length page's `run.before` calls the function once, when the run starts
    and not when the file is loaded."""
    from desflow import SimulationContext

    copy_into(tmp_path, YAML / "run_before.yaml", YAML / "run_before_logic.py")
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "run_before_logic", raising=False)
    app = SimulationContext.from_yaml(tmp_path / "run_before.yaml")
    assert not (tmp_path / "events").exists()
    app.run(until=10)
    assert (tmp_path / "events").is_dir()
    page = (
        ROOT / "docs/build-a-model/time-and-run-control/start-end-and-warm-up.md"
    ).read_text("utf-8")
    assert "run_before.yaml:before" in page and "once, when the run starts" in page


def test_the_editor_modeline_is_one_line_that_the_yaml_extension_reads():
    """yaml-language-server reads a modeline from one line and takes the schema from
    it: `#`, white space, `yaml-language-server:` and `$schema=<url>`. Set Up Your Editor
    shows that line, and the blueprint snippet holds it."""
    text = (YAML / "editor_setup.yaml").read_text("utf-8")
    section = text.split("# --8<-- [start:modeline]\n")[1].split("# --8<-- [end:")[0]
    lines = section.splitlines()
    assert len(lines) == 1
    assert re.match(r"^#\s+(?:yaml-language-server\s*:|\$schema:)", lines[0])
    schema = re.search(r"\$schema(?:=|:[^\S\r\n]*)(\S+)", lines[0])
    assert schema and schema.group(1).endswith("/schema/blueprint.schema.json")
    page = (
        ROOT / "docs/build-a-model/ways-to-write-it/set-up-your-editor.md"
    ).read_text("utf-8")
    assert page.count(lines[0]) == 2
