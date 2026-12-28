"""The Builder and Low-level tabs of the Learn pages give the numbers of the commands in
their YAML tabs. The scripts of docs/snippets/full/ run in a folder that holds the
shops of the pages too, as a reader keeps them."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SNIPPETS = ROOT / "docs" / "snippets"
DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    """The Python shops, their data and their tests, in one folder."""
    made = tmp_path_factory.mktemp("learn")
    for source in ("tutorials", "learn"):
        for path in (SNIPPETS / source).iterdir():
            if path.is_file():
                shutil.copy(path, made)
    return made


def _run(folder, *command):
    done = subprocess.run(command, cwd=folder, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout


@pytest.mark.parametrize("form", ["", "_low_level"])
@pytest.mark.parametrize(
    ("script", "line", "page"),
    [
        (
            "trusting-results/ten_runs",
            ("wait_mean", "2.147", "0.3011"),
            "studies/trusting-results.md",
        ),
        (
            "trusting-results/precision",
            ("wait_mean", "20", "2.151"),
            "studies/trusting-results.md",
        ),
        (
            "trusting-results/find_the_warmup",
            ("Suggested warm-up: 108 s",),
            "studies/trusting-results.md",
        ),
        (
            "complete-model/find_the_warmup",
            ("Suggested warm-up: 108 s",),
            "studies/complete-model.md",
        ),
        (
            "choosing-inputs/forty_hours",
            ("wait_mean", "40", "1.913"),
            "inputs/choosing-inputs.md",
        ),
    ],
)
def test_a_script_gives_the_answer_of_the_command(folder, script, form, line, page):
    file = SNIPPETS / "full" / f"{script}{form}.py"
    shutil.copy(file, folder / f"{file.parent.name}_{file.name}")
    output = _run(folder, sys.executable, f"{file.parent.name}_{file.name}")
    assert any(all(part in row for part in line) for row in output.splitlines()), output
    label = f"docs/snippets/full/{script}{form}.py:question"
    assert label in (ROOT / "docs" / "learn" / page).read_text(encoding="utf-8")


def test_the_first_shop_is_tested_in_python(folder):
    output = _run(folder, DESFLOW, "test", "first_shop.py")
    assert "ok tests.yaml: seven_orders_in_20_seconds" in output
    shutil.copy(SNIPPETS / "full" / "first-simulation" / "test_first_shop.py", folder)
    code = "import test_first_shop as t; t.test_seven_orders_in_20_seconds()"
    _run(folder, sys.executable, "-c", code)


def test_the_builder_file_explains_the_load_as_the_blueprint_does(folder):
    built = _run(folder, DESFLOW, "explain", "end_conditions.py")
    blueprint = SNIPPETS / "yaml" / "end_conditions.yaml"
    assert built == _run(folder, DESFLOW, "explain", str(blueprint))
    assert "UNSTABLE" in built


@pytest.mark.parametrize("form", ["", "_low_level"])
@pytest.mark.parametrize(
    ("script", "text", "count"),
    [
        ("patience", "'reneged'", 144),
        ("streaming_out", "'orders-12'", 3),
        ("live_changes", "label at", 2),
        ("measuring_a_run", "Shop.stats.tasks.pack_order.wait_mean =", 1),
    ],
)
def test_a_script_prints_what_the_page_looks_for(folder, script, form, text, count):
    done = subprocess.run(
        [sys.executable, f"{script}{form}.py"],
        cwd=folder,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    lines = (done.stdout + done.stderr).splitlines()
    assert sum(text in line for line in lines) >= count
