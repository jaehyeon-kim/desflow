"""The Agent Skill pages show what the files of docs/snippets/ai/ give.

The drafted shop is run with the commands its pages show: `desflow explain`, 20
replications, `desflow test`, the skill's check on its three forms, and the experiment.
Each output block on a page must be what the command prints, and the tests must fail
when the arrival rate they are about is 10% higher.
"""

import re
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "docs" / "ai"
SNIPPETS = ROOT / "docs" / "snippets" / "ai"
DESFLOW = shutil.which("desflow", path=str(Path(sys.executable).parent)) or "desflow"
CHECK = ROOT / "skills" / "desflow" / "scripts" / "check_model.py"


def _run(args, cwd=SNIPPETS):
    done = subprocess.run(args, cwd=cwd, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout


def _block_after(page, command):
    """The text block that follows the bash block holding `command` on a page."""
    text = (PAGES / page).read_text(encoding="utf-8")
    # A command in a tab is indented, and its output stands in the tab or below the set
    block = re.search(rf"^( *)```bash\n\1{re.escape(command)}\n\1```$", text, re.M)
    after = text[block.end() :]
    found = re.search(r"^ *```(?:text|report)\n(.*?)\n *```$", after, re.S | re.M)
    return textwrap.dedent(found.group(1))


def test_explain_gives_what_draft_a_model_shows():
    shown = _block_after("draft-a-model.md", "desflow explain drafted_shop.yaml")
    assert _run([DESFLOW, "explain", "drafted_shop.yaml"]).rstrip("\n") == shown


def test_replications_give_what_draft_a_model_shows():
    command = (
        'desflow run drafted_shop.yaml --replications 20 | grep -E "^measure|wait_mean"'
    )
    shown = _block_after("draft-a-model.md", command)
    out = _run([DESFLOW, "run", "drafted_shop.yaml", "--replications", "20"])
    lines = [line for line in out.splitlines() if re.search("^measure|wait_mean", line)]
    assert "\n".join(lines) == shown


def test_the_skill_check_passes_on_the_three_forms():
    files = [
        "drafted_shop.yaml",
        "drafted_shop_builder.py",
        "drafted_shop_low_level.py",
    ]
    command = (
        "python <skill folder>/scripts/check_model.py drafted_shop.yaml "
        "drafted_shop_builder.py drafted_shop_low_level.py"
    )
    shown = _block_after("write-another-form.md", command)
    assert _run([sys.executable, str(CHECK), *files]).rstrip("\n") == shown


def test_desflow_test_passes_and_fails_on_a_faster_arrival(tmp_path):
    shown = _block_after("write-tests.md", "desflow test drafted_shop.yaml")
    assert _run([DESFLOW, "test", "drafted_shop.yaml"]).rstrip("\n") == shown
    faster = tmp_path / "drafted_shop.yaml"
    faster.write_text(
        (SNIPPETS / "drafted_shop.yaml")
        .read_text()
        .replace("rate: 0.5,", "rate: 0.55,")
    )
    done = subprocess.run(
        [DESFLOW, "test", str(faster)], capture_output=True, text=True, check=False
    )
    assert done.returncode == 1
    page = (PAGES / "write-tests.md").read_text(encoding="utf-8")
    measured = re.findall(r"measured ([\d.]+)", done.stdout + done.stderr)
    assert len(measured) == 2
    assert f"{int(float(measured[0])):,} orders" in page
    assert f"{round(float(measured[1]))}% busy" in page


def test_the_experiment_gives_the_comparison_run_a_study_shows(tmp_path):
    out = tmp_path / "study"
    _run([DESFLOW, "experiment", "drafted_shop_experiment.yaml", "--output", str(out)])
    report = (out / "report.md").read_text(encoding="utf-8")
    shown = _block_after(
        "run-a-study.md", "desflow experiment drafted_shop_experiment.yaml"
    )
    for line in shown.splitlines():
        assert line in report, line


@pytest.mark.parametrize(
    "script",
    ["drafted_shop_experiment_builder.py", "drafted_shop_experiment_low_level.py"],
)
def test_the_python_studies_give_the_comparison_of_the_experiment_file(
    tmp_path, script
):
    """The Builder and Low-level tabs of Run a Study write the comparison the
    experiment file writes."""
    for name in (
        "drafted_shop.yaml",
        "drafted_shop_builder.py",
        "drafted_shop_low_level.py",
        "drafted_shop_experiment.yaml",
        script,
    ):
        shutil.copy(SNIPPETS / name, tmp_path)
    _run(
        [DESFLOW, "experiment", "drafted_shop_experiment.yaml", "--output", "yaml"],
        tmp_path,
    )
    _run([sys.executable, script], tmp_path)
    written = tmp_path / "results" / "second-packer" / "comparisons.csv"
    assert written.read_text() == (tmp_path / "yaml" / "comparisons.csv").read_text()


def test_the_python_forms_give_the_answers_of_the_commands():
    """The Builder and Low-level tabs of Draft a Model and Ask for Tests."""
    explained = _run([DESFLOW, "explain", "drafted_shop.yaml"])
    assert _run([DESFLOW, "explain", "drafted_shop_builder.py"]) == explained
    command = (
        'desflow run drafted_shop.yaml --replications 20 | grep -E "^measure|wait_mean"'
    )
    shown = _block_after("draft-a-model.md", command)
    for script in ("drafted_shop_answer.py", "drafted_shop_answer_low_level.py"):
        printed = _run([sys.executable, script]).splitlines()[-2:]
        # The columns of a longer table are wider
        assert [row.split() for row in printed] == [
            row.split() for row in shown.splitlines()
        ]
    shown = _block_after("write-tests.md", "desflow test drafted_shop_builder.py")
    assert _run([DESFLOW, "test", "drafted_shop_builder.py"]).rstrip("\n") == shown


def test_the_low_level_tests_pass_and_fail_on_a_faster_arrival(tmp_path):
    command = "desflow test drafted_shop_low_level.py"
    shown = _block_after("write-tests.md", command)
    assert _run([DESFLOW, "test", "drafted_shop_low_level.py"]).rstrip("\n") == shown
    shutil.copy(SNIPPETS / "tests.yaml", tmp_path)
    text = (SNIPPETS / "drafted_shop_low_level.py").read_text(encoding="utf-8")
    assert text.count("rate=0.5)") == 1
    faster = tmp_path / "drafted_shop_low_level.py"
    faster.write_text(text.replace("rate=0.5)", "rate=0.55)"), encoding="utf-8")
    done = subprocess.run(
        [DESFLOW, "test", str(faster)], capture_output=True, text=True, check=False
    )
    assert done.returncode == 1
    assert (done.stdout + done.stderr).count("FAILED") == 2
