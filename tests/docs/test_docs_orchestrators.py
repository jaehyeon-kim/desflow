"""The Integrations pages run the shop from Airflow, Dagster, Prefect and Kestra.

Each orchestrator's file in docs/snippets/orchestrators/ runs with the commands its
page shows, in a folder of its own, under `uv run --isolated --no-dev --group <name>`,
so the orchestrator is installed only for its test and the run uses this checkout's
desflow. Each prints the figures it read from result.json, which must be the figures
of the same command run directly and the output block on its page. Kestra needs a
server, so its flow is read: the task type, the blueprint it writes and the command,
which runs here.
"""

import ast
import json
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
COMMAND = (
    "desflow run shop.yaml --var PACKERS=3 --until 3600 --seed 7 --summary result.json"
)
FIGURES = (
    "tasks.pack.finished",
    "tasks.pack.wait_mean",
    "resources.packers.utilization_avg",
)


def _figures(folder: Path) -> dict:
    summary = json.loads((folder / "result.json").read_text(encoding="utf-8"))
    return {
        row["statistic"]: row["value"]
        for row in summary["statistics"]
        if row["statistic"] in FIGURES
    }


@pytest.fixture(scope="module")
def direct(tmp_path_factory) -> dict:
    """The figures of the command run straight from a shell."""
    folder = tmp_path_factory.mktemp("direct")
    shutil.copy(SNIPPETS / "shop.yaml", folder)
    done = subprocess.run(
        [DESFLOW, *COMMAND.split()[1:]],
        cwd=folder,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return _figures(folder)


def _uv(group: str, args, cwd: Path, env=None, extra=()) -> str:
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
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    return done.stdout


def _printed(stdout: str) -> dict:
    """The figures the script prints as its last dictionary line."""
    lines = [line for line in stdout.splitlines() if line.startswith("{'")]
    assert lines, stdout[-2000:]
    return ast.literal_eval(lines[-1])


def _shown(page: str) -> dict:
    """The figures in the output block of a page's Check the Result section."""
    text = (PAGES / page).read_text(encoding="utf-8")
    section = text.split("## Check the Result")[1]
    found = re.search(r"```text\n(\{.*?\})\n```", section, re.S)
    assert found, f"{page} shows no figures"
    return ast.literal_eval(found[1])


def _folder(tmp_path: Path, script: str) -> Path:
    for name in (script, "shop.yaml", "shop.py", "shop_low_level.py"):
        shutil.copy(SNIPPETS / name, tmp_path)
    return tmp_path


# The ending of the file's name in each form
FORMS = pytest.mark.parametrize("form", ["", "_builder", "_low_level"])


@pytest.mark.parametrize("script", ["shop.py", "shop_low_level.py"])
def test_the_python_shops_give_the_figures_of_the_command(tmp_path, direct, script):
    folder = _folder(tmp_path, script)
    subprocess.run([sys.executable, script], cwd=folder, check=True)
    assert json.loads((folder / "result.json").read_text("utf-8")) == direct


@FORMS
def test_airflow_runs_the_dag_once_and_returns_the_figures(tmp_path, direct, form):
    """`airflow db migrate`, then `python airflow_dag.py` from the DAGs folder, which
    is `$AIRFLOW_HOME/dags` by default."""
    home = tmp_path / "airflow"
    dags = home / "dags"
    dags.mkdir(parents=True)
    script = f"airflow_dag{form}.py"
    _folder(dags, script)
    env = {"AIRFLOW_HOME": str(home)}
    _uv("airflow", ["airflow", "db", "migrate"], dags, env)
    printed = _printed(_uv("airflow", ["python", script], dags, env))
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
def test_dagster_materializes_the_asset_with_the_figures(tmp_path, direct, form):
    script = f"dagster_asset{form}.py"
    folder = _folder(tmp_path, script)
    printed = _printed(_uv("dagster", ["python", script], folder))
    assert printed == direct == _shown("dagster.md")


@FORMS
def test_prefect_runs_the_flow_and_returns_the_figures(tmp_path, direct, form):
    """With no server set, Prefect starts a temporary one; PREFECT_HOME keeps its
    database in the test's folder."""
    script = f"prefect_flow{form}.py"
    folder = _folder(tmp_path, script)
    env = {"PREFECT_HOME": str(tmp_path / "prefect")}
    printed = _printed(_uv("prefect", ["python", script], folder, env))
    assert printed == direct == _shown("prefect.md")


def test_the_kestra_flow_holds_the_shop_and_the_same_command():
    flow = yaml.safe_load((SNIPPETS / "kestra_flow.yaml").read_text(encoding="utf-8"))
    run_shop = flow["tasks"][0]
    assert run_shop["type"] == "io.kestra.plugin.scripts.python.Commands"
    assert run_shop["outputFiles"] == ["result.json"]
    assert yaml.safe_load(run_shop["inputFiles"]["shop.yaml"]) == yaml.safe_load(
        (SNIPPETS / "shop.yaml").read_text(encoding="utf-8")
    )
    [command] = run_shop["commands"]
    assert command == COMMAND


@pytest.mark.parametrize(
    ("form", "script"), [("_builder", "shop.py"), ("_low_level", "shop_low_level.py")]
)
def test_the_kestra_flows_in_python_hold_the_shop(tmp_path, direct, form, script):
    path = SNIPPETS / f"kestra_flow{form}.yaml"
    run_shop = yaml.safe_load(path.read_text(encoding="utf-8"))["tasks"][0]
    assert run_shop["outputFiles"] == ["result.json"]
    written = run_shop["inputFiles"][script]
    assert written.strip() == (SNIPPETS / script).read_text(encoding="utf-8").strip()
    assert run_shop["commands"] == [f"python {script}"]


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
    for script in (f"airflow_dag{form}.py", f"dagster_asset{form}.py"):
        assert '"0 2 * * *"' in (SNIPPETS / script).read_text(encoding="utf-8")


@FORMS
@pytest.mark.parametrize(("bound", "code"), [("max: 1}", 0), ("max: 0.1}", 1)])
def test_the_study_of_the_index_page_passes_and_can_fail(tmp_path, bound, code, form):
    """The page shows the line of the check, and a tighter bound exits 1."""
    folder = _folder(tmp_path, f"shop_check{form}.yaml")
    study = folder / "shop_check.yaml"  # the name on the page, in every form
    (folder / f"shop_check{form}.yaml").rename(study)
    text = study.read_text(encoding="utf-8")
    assert text.count("max: 1}") == 1
    study.write_text(text.replace("max: 1}", bound), encoding="utf-8")
    done = subprocess.run(
        [DESFLOW, "experiment", "shop_check.yaml"],
        cwd=folder,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == code, done.stderr
    if code == 0:
        page = (PAGES / "index.md").read_text(encoding="utf-8")
        assert done.stdout.splitlines()[-1] in page.splitlines()
