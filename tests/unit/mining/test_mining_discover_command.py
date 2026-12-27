"""`desflow discover` on the command line."""

from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from desflow.blueprint.build import check
from desflow.cli import app

LOG = """order,step,begin,finish,who
1,Pick,2026-03-02 09:00,2026-03-02 09:10,ann
1,Pack,2026-03-02 09:10,2026-03-02 09:15,bob
2,Pick,2026-03-02 09:12,2026-03-02 09:20,ann
2,Pack,2026-03-02 09:20,2026-03-02 09:26,bob
3,Pick,2026-03-02 09:30,2026-03-02 09:41,ann
"""
COLUMNS = [
    *("--case", "order", "--activity", "step", "--start", "begin"),
    *("--end", "finish", "--resource", "who"),
]


@pytest.fixture
def desflow(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "orders.csv").write_text(LOG)

    def invoke(*args):
        return CliRunner().invoke(app, ["discover", "orders.csv", *COLUMNS, *args])

    return invoke


def test_it_writes_a_blueprint_that_loads_and_prints_the_report(desflow, tmp_path):
    result = desflow()
    assert result.exit_code == 0, result.output
    assert "# Discovery Report" in result.output
    assert result.output.endswith("Wrote discovered.yaml\n")
    check(tmp_path / "discovered.yaml")
    tasks = yaml.safe_load((tmp_path / "discovered.yaml").read_text())["tasks"]
    assert set(tasks) == {"pick", "pack", "end"}


def test_the_report_can_go_to_a_file(desflow, tmp_path):
    result = desflow("--out", "a/shop.yaml", "--report", "b/shop.md", "--no-run")
    written = [Path("b/shop.md"), Path("a/shop.yaml")]
    assert result.output == "".join(f"Wrote {path}\n" for path in written)
    text = (tmp_path / "b/shop.md").read_text()
    assert "## Pools" in text and "Log Against a Run" not in text


def test_a_file_that_exists_is_kept_without_force(desflow, tmp_path):
    (tmp_path / "discovered.yaml").write_text("mine")
    result = desflow()
    assert result.exit_code == 2 and "give --force" in result.output
    assert (tmp_path / "discovered.yaml").read_text() == "mine"
    assert desflow("--force").exit_code == 0


def test_payloads_can_be_left_out(desflow, tmp_path):
    def payload(*options):
        assert desflow("--force", "--no-run", *options).exit_code == 0
        text = (tmp_path / "discovered.yaml").read_text()
        return yaml.safe_load(text)["tasks"]["pick"]["payload"]

    (tmp_path / "orders.csv").write_text(
        "".join(
            line + ("," + ("box" if n else "kind")) + "\n"
            for n, line in enumerate(LOG.splitlines() * 3)
            if n == 0 or not line.startswith("order")
        )
    )
    assert "kind" in payload() and "kind" not in payload("--no-payloads")


def test_it_measures_a_blueprint(desflow, tmp_path):
    draft = """
services: {s: {dist: constant, value: 1}}
arrivals: {orders: {dist: constant, value: 1, spawn: take}}
tasks:
  take: {service: s, payload: {}, next: {weights: {pack: 1, stop: 1}}}
  pack: {payload: {}}
  stop: {payload: null}
run: {until: 1 h, drain: true}
"""
    (tmp_path / "draft.yaml").write_text(draft)
    result = desflow("--blueprint", "draft.yaml", "--task", "Pick=take")
    assert result.exit_code == 0, result.output
    assert "# Measurement Report" in result.output
    found = yaml.safe_load((tmp_path / "discovered.yaml").read_text())
    assert found["tasks"]["take"]["next"]["weights"] == {"pack": 2, "stop": 1}
    assert (tmp_path / "draft.yaml").read_text() == draft
    for option in ("--out", "--report"):
        result = desflow("--blueprint", "draft.yaml", option, "draft.yaml", "--force")
        assert result.exit_code == 2 and "name another file" in result.output
    assert (tmp_path / "draft.yaml").read_text() == draft


@pytest.mark.parametrize(
    "options, message",
    [
        (["--task", "Pick=take"], "--task needs --blueprint"),
        (["--blueprint", "orders.csv", "--noise", "0.1"], "--blueprint gives one"),
        (["--blueprint", "orders.csv", "--task", "Pick"], "is not ACTIVITY=TASK"),
        (["--blueprint", "orders.csv"], "has no tasks"),
        (["--timezone", "Mars"], "no time zone"),
        (["--out", "orders.csv", "--force"], "is the log that was given"),
        (["--out", "a.md", "--report", "./a.md"], "name two files"),
    ],
)
def test_options_that_do_not_fit_are_refused(desflow, tmp_path, options, message):
    result = desflow(*options)
    assert result.exit_code == 2 and message in result.output
    assert not (tmp_path / "discovered.yaml").exists()


def test_two_names_of_one_file_are_refused(desflow, tmp_path):
    (tmp_path / "model.yaml").write_text("old")
    (tmp_path / "report.md").hardlink_to(tmp_path / "model.yaml")
    result = desflow("--out", "model.yaml", "--report", "report.md", "--force")
    assert result.exit_code == 2 and "name two files" in result.output
    assert (tmp_path / "model.yaml").read_text() == "old"
