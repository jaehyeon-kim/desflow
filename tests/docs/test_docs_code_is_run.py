"""Every Python block in the docs is a copy of a file that a test runs.

A block written straight into a page is never run, and the first such
block that was run had a modelling defect. So a page shows Python only as a labelled
copy (`title="examples/..."` or `title="docs/snippets/..."`), which
test_docs_match_examples.py keeps equal to its file, and each snippet folder has a
test that runs its files:

- `docs/snippets/pages/`: test_docs_page_snippets.py runs every file.
- `docs/snippets/tutorials/`: test_docs_tutorials.py.
- `docs/snippets/guides/`: test_docs_guides.py and every test_docs_guides_*.py file,
  which need a test per file, so a new guide's script is checked against what its page
  says.
- `docs/snippets/editor/`: test_docs_guides.py, test_editor_settings_hold_the_schema_and_the_three_tags.
- `docs/snippets/simpy/`: test_simpy_examples.py runs each of SimPy's files and
  compares what it prints with its `.out` file.
- `docs/snippets/generate-data/`: test_generate_data_snippets.py runs the three forms of
  each snippet and asserts what its page shows.
- `docs/snippets/ai/`: test_docs_ai.py runs the three forms of the drafted shop with
  the skill's check, and its tests and experiment, and asserts what the pages show.
- `docs/snippets/orchestrators/`: test_docs_orchestrators.py runs the Airflow,
  Dagster and Prefect files with their orchestrator and the Kestra flow's command, and
  asserts the figures the Integrations pages show.
- `docs/snippets/integrations/`: test_docs_mcp_server.py runs the MCP Server page's
  two scripts against `desflow mcp` and asserts what the page shows.
- `docs/snippets/server/`: test_docs_server.py starts `desflow serve`, uploads the
  simulations, runs the commands and the script against it, and asserts what the pages
  show.
- `docs/snippets/yaml/` and `yaml_build/`: test_docs_snippets.py runs or builds each
  blueprint that test_docs_tutorials.py and test_docs_guides.py do not run.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SNIPPETS = ROOT / "docs" / "snippets"

_PYTHON_FENCE = re.compile(r"^ *```(?:python|py|python3)\b(.*)$", re.MULTILINE)


def test_every_python_block_is_a_labelled_copy():
    unlabelled = []
    for page in sorted((ROOT / "docs").rglob("*.md")):
        text = page.read_text(encoding="utf-8")
        for match in _PYTHON_FENCE.finditer(text):
            label = match.group(1)
            if not re.search(r'title="(examples|benchmarks|docs/snippets)/', label):
                line = text.count("\n", 0, match.start()) + 1
                unlabelled.append(f"{page.relative_to(ROOT)}:{line}")
    assert unlabelled == [], (
        "Put this code in a file under examples/, benchmarks/ or docs/snippets/ that a "
        "test runs, and show it as a labelled copy: " + ", ".join(unlabelled)
    )


def _run_as_a_form(name, tests):
    """Whether a call of `_run_forms` or `_split_records` runs the script."""
    calls = re.findall(r"= _(?:run_forms|split_records)\((.*?)\n    \)", tests, re.S)
    return any(f'"{name}"' in call for call in calls)


def test_every_guide_script_has_a_test():
    tests = "".join(
        path.read_text(encoding="utf-8")
        for path in sorted((ROOT / "tests" / "docs").glob("test_docs_guides*.py"))
    )
    untested = [
        script.name
        for script in sorted((SNIPPETS / "guides").glob("*.py"))
        if f'_load("{script.stem}")' not in tests
        and not re.search(rf'_load_from\(\w+, "{script.stem}"\)', tests)
        and not re.search(rf"^\s*from {script.stem} import ", tests, re.M)
        and not re.search(rf'run_path\(\s*str\(\w+ / "{script.name}"\)', tests)
        and not re.search(rf'"pytest",\s*"{script.name}"', tests)
        and f'[sys.executable, GUIDES / "{script.name}"]' not in tests
        and f'_python("{script.name}"' not in tests
        and not _run_as_a_form(script.name, tests)
    ]
    assert untested == [], (
        "Add a test to tests/docs/test_docs_guides.py that runs and checks: "
        + ", ".join(untested)
    )


def test_snippet_folders_are_all_run():
    """A new snippet folder needs a test that runs it, listed here."""
    run = {
        "pages",
        "tutorials",
        "guides",
        "yaml",
        "yaml_build",
        "editor",
        "simpy",
        "generate-data",
        "ai",
        "orchestrators",
        "integrations",
        "server",
        "ci",
        "cli",
        "learn",
        "full",
    }
    folders = {
        p.name for p in SNIPPETS.iterdir() if p.is_dir() and p.name != "__pycache__"
    }
    assert folders <= run, f"Add a test that runs: {sorted(folders - run)}"
