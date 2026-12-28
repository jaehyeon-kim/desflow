"""The Integrations pages run one study from Airflow, Dagster, Prefect and Kestra.

Each orchestrator's file in docs/snippets/orchestrators/ runs with the commands its
page shows, in a folder of its own, under `uv run --isolated --no-dev --group <name>`,
so the orchestrator is installed only for its test and the run uses this checkout's
desflow. Each prints the value that the study checked, which must be the value of
`desflow experiment` run directly and the output block on its page. A check that fails
must fail the orchestrator's run. Kestra needs a server, so its flow is read, and its
files and command run here.
"""

import ast
import csv
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from desflow import InMemoryEgress, SimulationContext

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "docs" / "integrations"
SNIPPETS = ROOT / "docs" / "snippets" / "orchestrators"
DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"
COMMAND = "desflow experiment shop_check.yaml"


def _checked(folder: Path) -> dict:
    """The value of each check, from the study's own table."""
    with open(folder / "results/packers/checks.csv", newline="") as file:
        return {row["measure"]: float(row["value"]) for row in csv.DictReader(file)}


@pytest.fixture(scope="module")
def direct(tmp_path_factory) -> dict:
    """The value of the command run straight from a shell."""
    folder = _folder(tmp_path_factory.mktemp("direct"))
    done = subprocess.run(
        [DESFLOW, *COMMAND.split()[1:]],
        cwd=folder,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return _checked(folder)


def _uv(group: str, args, cwd: Path, env=None, extra=(), fails=False) -> str:
    """Runs `args` in an environment with this checkout and the group, as a reader
    with the orchestrator installed runs them."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not on PATH")
    environment = {**os.environ, **(env or {})}
    # The docs environment's own venv must not stand in for the isolated one
    environment.pop("VIRTUAL_ENV", None)
    done = subprocess.run(
        [uv, "run", "--project", str(ROOT), "--isolated", "--no-dev", "--group", group]
        + [word for name in extra for word in ("--extra", name)]
        + args,
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=900,
    )
    output = done.stdout + done.stderr
    assert (done.returncode != 0) == fails, output[-6000:]
    return output if fails else done.stdout


def _printed(stdout: str) -> dict:
    """The values the script prints as its last dictionary line."""
    lines = [line for line in stdout.splitlines() if line.startswith("{'")]
    assert lines, stdout[-2000:]
    return ast.literal_eval(lines[-1])


def _shown(page: str) -> dict:
    """The value in the output block of a page's Check the Result section."""
    text = (PAGES / page).read_text(encoding="utf-8")
    section = text.split("## Check the Result")[1]
    found = re.search(r"```text\n(\{.*?\})\n```", section, re.S)
    assert found, f"{page} shows no value"
    return ast.literal_eval(found[1])


def _folder(folder: Path, form: str = "", script: str = "", limit: str = "1") -> Path:
    """The files of a page: the script, the shop and the form's study by its name on
    the page, with the limit of its check."""
    names = ["shop.yaml", "shop.py", "shop_low_level.py", *([script] if script else [])]
    for name in names:
        shutil.copy(SNIPPETS / name, folder)
    text = (SNIPPETS / f"shop_check{form}.yaml").read_text(encoding="utf-8")
    assert text.count("max: 1}") == 1
    text = text.replace("max: 1}", f"max: {limit}}}")
    (folder / "shop_check.yaml").write_text(text, encoding="utf-8")
    return folder


# The ending of the file's name in each form
FORMS = pytest.mark.parametrize("form", ["", "_builder", "_low_level"])


@FORMS
def test_airflow_runs_the_dag_once_and_returns_the_value(tmp_path, direct, form):
    """`airflow db migrate`, then `python airflow_dag.py` from the DAGs folder, which
    is `$AIRFLOW_HOME/dags` by default."""
    home = tmp_path / "airflow"
    dags = home / "dags"
    dags.mkdir(parents=True)
    _folder(dags, form, "airflow_dag.py")
    env = {"AIRFLOW_HOME": str(home)}
    _uv("airflow", ["airflow", "db", "migrate"], dags, env)
    printed = _printed(_uv("airflow", ["python", "airflow_dag.py"], dags, env))
    assert printed == direct == _shown("airflow.md")


@FORMS
def test_the_nightly_data_dag_writes_each_order_once(tmp_path, form):
    """A second run of the same night leaves as many orders as the first."""
    home = tmp_path / "airflow"
    dags = home / "dags"
    dags.mkdir(parents=True)
    script = f"airflow_data_dag{form}.py"
    model = {"": "nightly_orders.yaml", "_builder": "nightly_orders.py"}
    for name in (script, model.get(form, "nightly_orders_low_level.py")):
        shutil.copy(SNIPPETS / name, dags)
    env = {"AIRFLOW_HOME": str(home)}
    extra = ("parquet",)
    _uv("airflow", ["airflow", "db", "migrate"], dags, env, extra)
    page = (PAGES / "airflow.md").read_text(encoding="utf-8")
    for _ in range(2):
        output = _uv("airflow", ["python", script], dags, env, extra)
        printed = _printed(output)
        assert f"It prints `{printed}`" in page
        files = (dags / "orders" / "2026-01-01").glob("*.jsonl")
        lines = [n for f in files for n in f.read_text("utf-8").splitlines()]
        assert len(lines) == printed["orders"]


def test_the_orders_belong_to_the_customers_of_the_file():
    """The file starts the customers before the first order, which looks one up."""
    sink = InMemoryEgress()
    app = SimulationContext.from_yaml(SNIPPETS / "same_customers.yaml")
    app.add_egress(sink)
    app.run()
    rows = {"customer": [], "order": []}
    for event in sink.table().to_pylist():
        rows[event["task"]].append(event)
    assert [row["customer_id"] for row in rows["customer"]] == ["c-1", "c-2", "c-3"]
    assert rows["order"]
    assert {row["customer_id"] for row in rows["order"]} <= {"c-1", "c-2", "c-3"}


@FORMS
def test_dagster_materializes_the_asset_with_the_value(tmp_path, direct, form):
    folder = _folder(tmp_path, form, "dagster_asset.py")
    printed = _printed(_uv("dagster", ["python", "dagster_asset.py"], folder))
    assert printed == direct == _shown("dagster.md")


@FORMS
def test_prefect_runs_the_flow_and_returns_the_value(tmp_path, direct, form):
    """With no server set, Prefect starts a temporary one; PREFECT_HOME keeps its
    database in the test's folder."""
    folder = _folder(tmp_path, form, "prefect_flow.py")
    env = {"PREFECT_HOME": str(tmp_path / "prefect")}
    printed = _printed(_uv("prefect", ["python", "prefect_flow.py"], folder, env))
    assert printed == direct == _shown("prefect.md")


@pytest.mark.parametrize(
    ("group", "script"),
    [
        ("airflow", "airflow_dag.py"),
        ("dagster", "dagster_asset.py"),
        ("prefect", "prefect_flow.py"),
    ],
)
def test_a_missed_target_fails_the_run(tmp_path, group, script):
    """The pages change `max: 1` to `max: 0.1` to show it."""
    # Airflow finds the DAG in the DAGs folder of its home
    folder = tmp_path / "airflow" / "dags"
    folder.mkdir(parents=True)
    _folder(folder, "", script, limit="0.1")
    env = {
        "AIRFLOW_HOME": str(tmp_path / "airflow"),
        "PREFECT_HOME": str(tmp_path / "prefect"),
    }
    if group == "airflow":
        _uv(group, ["airflow", "db", "migrate"], folder, env)
        # The DAG run ends as failed, and the task has no value to print
        output = _uv(group, ["python", script], folder, env)
        # Airflow can log an error of its own after it, while the process ends
        assert "None" in output.splitlines()
        assert "CheckFailed" in output
        return
    assert "CheckFailed" in _uv(group, ["python", script], folder, env, fails=True)


@FORMS
def test_the_kestra_flow_holds_the_study_and_its_command(tmp_path, direct, form):
    path = SNIPPETS / f"kestra_flow{form}.yaml"
    flow = yaml.safe_load(path.read_text(encoding="utf-8"))
    check_shop, read_report = flow["tasks"]
    assert check_shop["type"] == "io.kestra.plugin.scripts.python.Commands"
    assert check_shop["outputFiles"] == ["results/packers/report.md"]
    assert "results/packers/report.md" in read_report["message"]
    for name, text in check_shop["inputFiles"].items():
        (tmp_path / name).write_text(text, encoding="utf-8")
        if name != "shop_check.yaml":
            source = (SNIPPETS / name).read_text(encoding="utf-8")
            assert text.strip() == source.strip()
    assert check_shop["commands"] == [COMMAND]
    subprocess.run([DESFLOW, *COMMAND.split()[1:]], cwd=tmp_path, check=True)
    assert _checked(tmp_path) == direct
    report = (tmp_path / "results/packers/report.md").read_text(encoding="utf-8")
    [line] = [row for row in report.splitlines() if "| the upper end |" in row]
    assert line in (PAGES / "kestra.md").read_text(encoding="utf-8").splitlines()


@pytest.mark.parametrize("script", ["same_customers.py", "same_customers_low_level.py"])
def test_the_python_forms_look_up_the_same_customers(tmp_path, script):
    """Each prints the orders of the blueprint."""
    for name in ("same_customers.yaml", "customers.csv", script):
        shutil.copy(SNIPPETS / name, tmp_path)

    def values(*command):
        done = subprocess.run(
            command, cwd=tmp_path, capture_output=True, text=True, check=True
        )
        lines = (done.stdout + done.stderr).splitlines()
        found = [re.findall(r"customer_id\W+(c-\d)", x) for x in lines if "order" in x]
        return [one[0] for one in found if one]

    expected = values(DESFLOW, "run", "same_customers.yaml", "--stdout")
    assert expected and values(sys.executable, script) == expected


@FORMS
def test_the_kestra_and_airflow_schedules_are_nightly(form):
    path = SNIPPETS / f"kestra_flow{form}.yaml"
    flow = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert [trigger["cron"] for trigger in flow["triggers"]] == ["0 2 * * *"]
    for script in ("airflow_dag.py", "dagster_asset.py"):
        assert '"0 2 * * *"' in (SNIPPETS / script).read_text(encoding="utf-8")


@FORMS
@pytest.mark.parametrize(("limit", "code"), [("1", 0), ("0.1", 1)])
def test_the_study_of_the_index_page_passes_and_can_fail(tmp_path, limit, code, form):
    """The page shows the line of the check, and a tighter limit exits 1."""
    folder = _folder(tmp_path, form, limit=limit)
    done = subprocess.run(
        [DESFLOW, *COMMAND.split()[1:]],
        cwd=folder,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == code, done.stderr
    if code == 0:
        page = (PAGES / "index.md").read_text(encoding="utf-8")
        assert done.stdout.splitlines()[-1] in page.splitlines()
