"""`simulation.log_level` and `desflow run --log-level`: the level each sets, the
option over the key, a placeholder, a refused value, the commands that keep
WARNING, and replications.

The root conftest puts every desflow logger's level back after each test.
"""

import logging
import subprocess
import sys
import typing

import pytest
from typer.testing import CliRunner

from desflow import SimulationContext
from desflow.blueprint.build import hold_log_level
from desflow.blueprint.models import Simulation
from desflow.config import LOG_LEVELS
from desflow.blueprint.loader import BlueprintError
from desflow.cli import app as cli

SHOP = """\
simulation: {{sim_id: Shop, factor: 0, random_seed: 7{level}}}
resources:
  packers: {{current_cap: 1, max_cap: 1}}
services:
  packing: {{dist: constant, value: 2}}
arrivals:
  orders: {{dist: constant, value: 5, spawn: pack_order}}
tasks:
  pack_order:
    service: packing
    resource: packers
    payload: {{event_type: packed}}
run: {{until: 21}}
"""


def _shop(tmp_path, level=None):
    """The shop blueprint, with `log_level: <level>` when a level is given."""
    path = tmp_path / "shop.yaml"
    text = f", log_level: {level}" if level is not None else ""
    path.write_text(SHOP.format(level=text))
    return path


def _desflow_level():
    return logging.getLogger("desflow").level


def _info_lines(caplog):
    """The INFO records of desflow's loggers."""
    return [
        r
        for r in caplog.records
        if r.name.startswith("desflow") and r.levelno == logging.INFO
    ]


def test_the_key_takes_the_levels_the_option_takes():
    """The key's type keeps its own list, which the schema reads, so it must equal
    the one in config.py."""
    annotation = Simulation.model_fields["log_level"].annotation
    [literal, _none] = typing.get_args(annotation)
    assert typing.get_args(literal) == tuple(LOG_LEVELS)


@pytest.mark.parametrize("name", ["debug", "info", "warning", "error"])
def test_each_level_sets_the_desflow_logger(tmp_path, name):
    SimulationContext.from_yaml(_shop(tmp_path, name))
    assert _desflow_level() == LOG_LEVELS[name]


def test_no_key_leaves_the_level_alone(tmp_path):
    logging.getLogger("desflow").setLevel(logging.ERROR)
    SimulationContext.from_yaml(_shop(tmp_path))
    assert _desflow_level() == logging.ERROR


def test_a_placeholder_takes_the_variable_or_its_default(tmp_path, monkeypatch):
    path = _shop(tmp_path, '"${LEVEL:-error}"')
    monkeypatch.delenv("LEVEL", raising=False)
    SimulationContext.from_yaml(path)
    assert _desflow_level() == logging.ERROR
    monkeypatch.setenv("LEVEL", "debug")
    SimulationContext.from_yaml(path)
    assert _desflow_level() == logging.DEBUG


def test_a_level_it_does_not_know_is_refused_with_its_line(tmp_path):
    path = _shop(tmp_path, "loud")
    with pytest.raises(BlueprintError) as raised:
        SimulationContext.from_yaml(path)
    message = str(raised.value)
    assert f"{path}:1: simulation.log_level" in message
    assert "'debug', 'info', 'warning' or 'error'" in message


def test_the_previews_build_with_the_level(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    result = CliRunner().invoke(
        cli, ["run", str(_shop(tmp_path, "warning")), "--sample", "2"]
    )
    assert result.exit_code == 0, result.output
    assert not _info_lines(caplog)


def test_run_logs_at_the_level_of_the_key(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    result = CliRunner().invoke(cli, ["run", str(_shop(tmp_path, "warning"))])
    assert result.exit_code == 0, result.output
    assert not _info_lines(caplog)


def test_the_option_overrides_the_key(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    path = _shop(tmp_path, "warning")
    result = CliRunner().invoke(cli, ["run", str(path), "--log-level", "info"])
    assert result.exit_code == 0, result.output
    assert _info_lines(caplog)
    caplog.clear()
    result = CliRunner().invoke(
        cli, ["run", str(_shop(tmp_path, "info")), "--log-level", "warning"]
    )
    assert result.exit_code == 0, result.output
    assert not _info_lines(caplog)


def test_the_option_holds_through_the_replications(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    path = _shop(tmp_path, "info")
    result = CliRunner().invoke(
        cli,
        ["run", str(path), "--replications", "2", "--log-level", "warning"],
    )
    assert result.exit_code == 0, result.output
    assert not _info_lines(caplog)


def test_the_option_refuses_a_level_it_does_not_know(tmp_path):
    result = CliRunner().invoke(
        cli, ["run", str(_shop(tmp_path)), "--log-level", "loud"]
    )
    assert result.exit_code == 2
    assert (
        "--log-level is one of debug, info, warning, error, got 'loud'" in result.output
    )


@pytest.mark.parametrize(
    "name, quiet", [("info", logging.WARNING), ("error", logging.ERROR)]
)
def test_replications_keep_warning_unless_the_level_is_error(tmp_path, name, quiet):
    path = _shop(tmp_path, name)
    result = CliRunner().invoke(cli, ["run", str(path), "--replications", "2"])
    assert result.exit_code == 0, result.output
    for logger in ("desflow.builder", "desflow.core"):
        assert logging.getLogger(logger).level == quiet


@pytest.mark.parametrize(
    "level, option, shown",
    [(None, [], True), ("error", [], False), (None, ["--log-level", "error"], False)],
)
def test_replications_at_error_hide_the_first_builds_warning(
    tmp_path, level, option, shown
):
    """The first build logs its warning before the file's level is set, so this
    runs in a subprocess, where the command's own handler holds the filter;
    under pytest, root already has a handler and the command adds none."""
    path = _shop(tmp_path, level)
    # current_cap above max_cap makes the build warn
    path.write_text(path.read_text().replace("current_cap: 1", "current_cap: 3"))
    done = subprocess.run(
        [
            sys.executable,
            "-c",
            "from desflow.cli import app; app(prog_name='desflow')",
            "run",
            str(path),
            "--replications",
            "2",
            *option,
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr
    assert ("[WARNING] desflow.builder" in done.stderr) is shown, done.stderr


def test_a_held_level_wins_over_the_key_and_is_put_back(tmp_path):
    logging.getLogger("desflow").setLevel(logging.INFO)
    with hold_log_level(logging.WARNING):
        SimulationContext.from_yaml(_shop(tmp_path, "debug"))
        assert _desflow_level() == logging.WARNING
    assert _desflow_level() == logging.INFO


# A test of the shop's finished orders: orders at 5, 10, 15 and 20 take 2 seconds
TESTS = """\
tests:
  - name: finished
    seed: 7
    expect: {tasks.pack_order.finished: 3}
"""

EXPERIMENT = """\
experiment: quiet
model: shop.yaml
until: 21
replications: 2
seed: 7
measures: [tasks.pack_order.finished]
variants: {one: {}}
"""


@pytest.mark.parametrize("command", ["check", "explain", "test", "experiment"])
def test_the_other_commands_keep_warning(tmp_path, monkeypatch, command):
    """Each command that holds WARNING builds the model at WARNING, though the file
    says debug."""
    seen = []
    build = SimulationContext.__init__

    def record_level(self, *args, **kwargs):
        seen.append(_desflow_level())
        build(self, *args, **kwargs)

    monkeypatch.setattr(SimulationContext, "__init__", record_level)
    path = _shop(tmp_path, "debug")
    if command == "test":
        path.write_text(path.read_text() + TESTS)
    if command == "experiment":
        path = tmp_path / "experiment.yaml"
        path.write_text(EXPERIMENT)
        monkeypatch.chdir(tmp_path)  # the results folder is made here
    result = CliRunner().invoke(cli, [command, str(path)])
    assert result.exit_code == 0, result.output
    assert seen and set(seen) == {logging.WARNING}
