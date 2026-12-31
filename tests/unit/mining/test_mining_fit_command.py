"""`desflow fit --activity`: the blueprint of one step, and what is missing for one."""

import csv
import os
import subprocess
import sys
from datetime import datetime, timezone

import numpy as np
import pytest
import yaml
from typer.testing import CliRunner

from desflow import SimulationContext
from desflow.cli import app
from desflow.mining import Activity, EventLog
from desflow.mining.step import fit_step
from tests.unit.mining.mining_orders import COLUMNS, order_rows

pytest.importorskip("scipy")

_NAMES = {"case": "--case", "activity": "--activity-column", "start": "--start"}
_NAMES |= {"end": "--end", "resource": "--resource"}


def options(*without):
    """The options that name the columns of `order_rows`."""
    return [
        text
        for field, column in COLUMNS.items()
        if field not in without
        for text in (_NAMES[field], column)
    ]


@pytest.fixture
def write(tmp_path):
    """Writes rows as a CSV file, and gives its path."""

    def written(rows, name="orders.csv"):
        with open(tmp_path / name, "w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        return str(tmp_path / name)

    return written


@pytest.fixture
def fit(tmp_path, monkeypatch):
    """Runs the command in an empty folder, and gives its exit code and its output."""
    monkeypatch.chdir(tmp_path)

    def run(*arguments):
        result = CliRunner().invoke(app, ["fit", *map(str, arguments)])
        return result.exit_code, " ".join(result.output.split())

    return run


def written(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_it_writes_a_blueprint_that_runs_and_compares_it(write, fit, tmp_path):
    code, printed = fit(write(order_rows()), "--activity", "Pick", *options())
    assert code == 0, printed
    for part in ("# Fit Report: Pick", "60 times", "## Arrivals", "| pickers |"):
        assert part in printed
    assert "Wrote fitted.yaml" in printed and "cycle_time" in printed
    model = written(tmp_path / "fitted.yaml")
    assert model["tasks"]["pick"]["resource"] == "pickers"
    assert model["resources"]["pickers"]["current_cap"] == 1
    # The orders are 200 to 900 seconds apart
    assert model["arrivals"]["cases"]["spawn"] == "pick"
    assert SimulationContext.from_yaml(tmp_path / "fitted.yaml") is not None


def test_the_rate_and_the_capacity_can_be_given(write, fit, tmp_path):
    log = write(order_rows())
    given = ["--activity", "Pick", "--every", "10min", "--capacity", 3, "--no-run"]
    code, printed = fit(log, *given, *options(), "--out", "new/pick.yaml")
    assert code == 0, printed
    assert "Distance" not in printed
    model = written(tmp_path / "new" / "pick.yaml")
    assert model["arrivals"]["cases"]["mean"] == 600
    assert model["resources"]["pickers"]["current_cap"] == 3


def test_a_given_rate_keeps_the_busy_hours():
    """Eight weeks with orders from 9 to 17 on each working day."""
    draw = np.random.default_rng(1)
    monday = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
    times = sorted(
        monday + day * 86400 + float(second)
        for day in range(56)
        if day % 7 < 5
        for second in draw.uniform(9 * 3600, 17 * 3600, 40)
    )
    log = EventLog(
        tuple(
            Activity(str(n), "Pack", at + 60 + n % 90, start=at)
            for n, at in enumerate(times)
        )
    )
    measured = fit_step(log, "Pack", run=False).arrivals.rates
    given = fit_step(log, "Pack", every=360, run=False).arrivals.rates
    assert [rate > 0 for rate in given] == [rate > 0 for rate in measured]
    # An order comes every 6 minutes while the shop is open
    assert max(given) == pytest.approx(10, rel=0.1)


def test_the_times_are_chosen_with_the_options_of_the_fit(write, fit, tmp_path):
    log = write(order_rows())
    step = ["--activity", "Pick", *options(), "--no-run", "--force"]
    code, printed = fit(log, *step, "--candidates", "gamma")
    assert code == 0 and "lognormal" not in printed
    code, printed = fit(log, *step, "--lower", 2, "--unit", "min")
    assert code == 2 and "Leave them out with --drop-invalid" in printed
    code, printed = fit(log, *step, "--lower", 2, "--unit", "min", "--drop-invalid")
    assert code == 0 and "times outside the bounds were left out" in printed
    code, printed = fit(log, *step, "--plot", "times.png")
    assert code == 0 and (tmp_path / "times.png").read_bytes()[:4] == b"\x89PNG"


def test_the_report_names_no_person(write, fit):
    rows = [
        {**row, "who": f"Ann {n % 4}" if row["step"] == "Pick" else "Bob"}
        for n, row in enumerate(order_rows())
    ]
    code, printed = fit(write(rows), "--activity", "Pick", *options(), "--no-run")
    assert code == 0, printed
    assert "Ann 0" not in printed


def test_those_who_do_other_steps_too_are_counted(write, fit):
    rows = [{**row, "who": "ann"} for row in order_rows()]
    code, printed = fit(write(rows), "--activity", "Pick", *options(), "--no-run")
    assert code == 0 and "1 of the 1 resources of Pick do other activities" in printed


def _no_time(row):
    return {**row, "ended": row["begun"]}


@pytest.mark.parametrize(
    "rows, arguments, message",
    [
        (order_rows(), options(), "give --activity, the step to fit"),
        (
            order_rows(),
            ["--activity", "Ship", *options()],
            "no activity 'Ship'; it has Pick (60), Pack (60)",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options("start")],
            "start of Pick is missing, so its times are not known. If the log has it, "
            "name its column with --start",
        ),
        (order_rows()[:2], ["--activity", "Pick", *options()], "such as --every 10min"),
        (
            [_no_time(row) for row in order_rows()],
            ["--activity", "Pick", *options()],
            "every Pick ends when it starts",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options("case")],
            "has no column case_id",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--upper", "1", "--drop-invalid"],
            "no time of Pick is within the bounds",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--candidates", "poisson"],
            "Give other --candidates",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--unit", "day"],
            "unit must be one of",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--every", "0"],
            "--every is a time above 0",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--out", "."],
            "--out . is a folder; name a file",
        ),
        (
            order_rows(),
            ["--activity", "Pick", *options(), "--out", "orders.csv", "--force"],
            "is the log that was given",
        ),
    ],
    ids=[
        *("no-step", "unknown-step", "no-start", "one-case", "no-time", "no-case"),
        *("no-time-inside", "no-family", "unit", "every", "out-folder", "out-log"),
    ],
)
def test_what_is_missing_is_named(write, fit, tmp_path, rows, arguments, message):
    code, printed = fit(write(rows), *arguments)
    assert code == 2 and message in printed, printed
    assert not (tmp_path / "fitted.yaml").exists()


def test_a_blueprint_that_exists_is_kept_without_force(write, fit, tmp_path):
    (tmp_path / "fitted.yaml").write_text("mine", encoding="utf-8")
    given = [write(order_rows()), "--activity", "Pick", *options(), "--no-run"]
    code, printed = fit(*given)
    assert code == 2 and "give --force to replace it" in printed
    assert (tmp_path / "fitted.yaml").read_text(encoding="utf-8") == "mine"
    assert fit(*given, "--force")[0] == 0


def test_the_deprecated_column_warns_and_takes_no_option_of_a_log(write, fit):
    log = write([{"seconds": n % 7 + 1} for n in range(60)])
    result = CliRunner().invoke(app, ["fit", log, "--column", "seconds"])
    assert result.exit_code == 0 and "--column is deprecated" in result.stderr
    assert "deprecated" not in result.stdout
    for option in (
        *(["--activity", "Pick"], ["--every", "1min"], ["--capacity", "2"]),
        *(["--no-run"], ["--force"], ["--case", "a"], ["--timezone", "Europe/Paris"]),
    ):
        code, printed = fit(log, "--column", "seconds", *option)
        assert code == 2 and f"takes no {option[0]}" in printed
    code, printed = fit("s3://shop/times.csv", "--column", "seconds")
    assert code == 2 and "reads a CSV file on this computer" in printed


def test_the_blueprint_is_utf_8_on_every_system(write, tmp_path):
    rows = [{**row, "step": "Prüfen"} for row in order_rows() if row["step"] == "Pick"]
    arguments = [*options(), "--no-run", "--out", str(tmp_path / "fit.yaml")]
    # The C locale without UTF-8 mode stands for a Windows code page
    done = subprocess.run(
        [
            *(sys.executable, "-c"),
            # As ASCII, because a process in the C locale misreads any other argument
            f"import sys; sys.argv += ['--activity', {ascii('Prüfen')}]\n"
            "from desflow.cli import app; app()",
            *("fit", write(rows), *arguments),
        ],
        env={
            **os.environ,
            "LC_ALL": "C",
            "PYTHONUTF8": "0",
            "PYTHONCOERCECLOCALE": "0",
            "PYTHONIOENCODING": "utf-8",
        },
        capture_output=True,
        encoding="utf-8",
    )
    assert done.returncode == 0, done.stderr
    assert "Prüfen" in (tmp_path / "fit.yaml").read_text(encoding="utf-8")


def test_a_given_gap_is_the_mean_of_the_hours_with_cases():
    """The mornings have one case an hour, and the afternoons nine."""
    monday = datetime(2026, 1, 5, tzinfo=timezone.utc).timestamp()
    times = [
        monday + (day * 24 + hour + n / count) * 3600
        for day in range(56)
        for hour, count in [
            *((h, 1) for h in range(8, 12)),
            *((h, 9) for h in range(12, 16)),
        ]
        for n in range(count)
    ]
    log = EventLog(
        tuple(
            Activity(str(n), "Pack", at + 60 + n % 90, start=at)
            for n, at in enumerate(times)
        ),
        notes=("a note of the reader",),
    )
    found = fit_step(log, "Pack", every=600, run=False)
    rates = [rate for rate in found.arrivals.rates if rate]
    assert sum(rates) / len(rates) == pytest.approx(6, rel=0.01)
    assert max(rates) == pytest.approx(9 * min(rates), rel=0.1)
    assert "a note of the reader" in found.notes
