"""Decides the test jobs of a pull request, for the `plan` job of `pull-request.yml`.

One run holds every test (owner, 24 Dec 2026). A pull request is up to date with `main`
when it merges, so `main` holds the code it tested, and a push to `main`
(`pipeline.yml`) runs no test job. The test jobs are of three kinds:

- the normal suite, on Python 3.11 to 3.15, every version desflow supports, on Ubuntu,
  and on Python 3.12 on Windows. It runs the tests marked `every_model` on the small set
  of models only (tests/small_set.py). Its Python 3.11 jobs install the lowest Pydantic
  that pyproject.toml allows, and leave out the three tests that compare a committed file
  with one the newest Pydantic writes, which the other versions run.
- the known cases against their original programs (marked `originals`), every case on
  Python 3.11, 3.12 and 3.15 and on Windows, because some failed on one version only.
- the other tests marked `every_model`, on every model once. Each part runs on another
  version or on Windows, so every one of them meets some of the models.

A change to files that no code job reads, such as the stylesheets, skips the code jobs,
and the docs tests run only when the files they read change.

    git diff --name-only <base>...HEAD | python scripts/ci_plan.py

It writes `name=value` lines for `$GITHUB_OUTPUT`. The parts of a job are dealt by the
times in `tests/durations.json`, measured on the runners.
"""

import fnmatch
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Dict, List

ALL = "tests/unit tests/conformance tests/benchtop tests/known_cases"
# Every version desflow supports
VERSIONS = ["3.11", "3.12", "3.13", "3.14", "3.15"]
WINDOWS = ("windows-latest", "3.12")
# The systems that run every known case against its original program
ORIGINALS = [
    ("ubuntu-latest", "3.11"),
    ("ubuntu-latest", "3.12"),
    ("ubuntu-latest", "3.15"),
    WINDOWS,
]
UNIT_PARTS = 3
# This version runs at the lowest Pydantic
FLOOR_VERSION = "3.11"
# Tests that compare a committed file with one the installed Pydantic writes, which
# another release may write differently
NEWEST_PYDANTIC_ONLY = [
    "tests/unit/test_schema.py::test_committed_schema_is_current",
    "tests/unit/test_explain.py::test_json_validates_and_the_committed_schema_is_current",
    "tests/unit/test_public_api.py::test_public_api_matches_the_snapshot",
]
# Tests of an extra whose package needs a newer Pydantic than the floor: the `mcp`
# SDK 2.3.0 requires pydantic>=2.12.0, so `desflow[mcp]` never installs with the floor
ABOVE_THE_FLOOR = ["tests/unit/test_mcp_server.py"]
PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"

# Files no code job reads, whose change alone runs only the docs jobs. The pages and
# snippets under docs/ are not among them: the unit tests check each page's imports
# and run the snippet blueprints, and the regression captures them
DOCS_ONLY = ["mkdocs.yml", "docs/css/*", "docs/js/*", "docs/assets/*"]

# Files the docs tests read
DOCS = DOCS_ONLY + [
    "*.md",
    "docs/*",
    "src/*",
    "examples/*",
    "skills/*",
    "plugin/*",
    ".claude-plugin/*",
    ".agents/*",
    "scripts/*",
    "hooks/*",
    "overrides/*",
    "tests/docs/*",
    "tests/conformance/*",
    "tests/known_cases/*",
    "tests/regression/*",
    "pyproject.toml",
    "uv.lock",
    ".github/workflows/pull-request.yml",
]

SYSTEMS = {
    "ubuntu-latest": "Ubuntu",
    "windows-latest": "Windows",
}


def pydantic_floor() -> str:
    """The lowest Pydantic that pyproject.toml allows, such as `2.7.0`."""
    with open(PYPROJECT, "rb") as file:
        dependencies = tomllib.load(file)["project"]["dependencies"]
    for dependency in dependencies:
        found = re.fullmatch(r"pydantic>=([0-9.]+)", dependency)
        if found:
            return found.group(1)
    raise ValueError("pyproject.toml has no pydantic>= requirement")


def _job(
    label: str, os: str, python: str, marks: str, part: str = "1/1", every: bool = False
) -> Dict:
    """One test job. With `every`, it runs every model and known case. The jobs of
    `FLOOR_VERSION` install the lowest Pydantic and leave out the tests that need the
    newest."""
    floor = python == FLOOR_VERSION
    number, count = part.split("/")
    name = f"{label}, Python {python}{', lowest Pydantic' if floor else ''}"
    args = ["--every-model"] if every else []
    if floor:
        args += [f"--deselect {t}" for t in NEWEST_PYDANTIC_ONLY]
        args += [f"--ignore {t}" for t in ABOVE_THE_FLOOR]
    return {
        "name": f"{name}, {SYSTEMS[os]}"
        + (f", part {number} of {count}" if count != "1" else ""),
        "os": os,
        "python": python,
        "paths": ALL,
        "marks": marks,
        "shard": part,
        "uv_args": f"--with pydantic=={pydantic_floor()}" if floor else "",
        "pytest_args": " ".join(args),
    }


def unit_jobs() -> List[Dict]:
    """The jobs of the three kinds."""
    systems = [("ubuntu-latest", python) for python in VERSIONS] + [WINDOWS]
    normal = [
        _job("Tests", os, python, "not paced", f"{part}/{UNIT_PARTS}")
        for os, python in systems
        for part in range(1, UNIT_PARTS + 1)
    ]
    originals = [
        _job("Known cases", os, python, "originals and not paced", every=True)
        for os, python in ORIGINALS
    ]
    # One part on each system
    marks = "every_model and not originals and not paced"
    models = [
        _job("Every model", os, python, marks, f"{part}/{len(systems)}", every=True)
        for part, (os, python) in enumerate(systems, 1)
    ]
    return [*models, *normal, *originals]


def _matches(path: str, patterns: List[str]) -> bool:
    return any(fnmatch.fnmatch(path, pattern) for pattern in patterns)


def _docs_only(path: str) -> bool:
    """Whether no code job reads the file: one of `DOCS_ONLY`, or a Markdown file at
    the top of the repository. `*` in fnmatch also matches `/`, so `*.md` alone would
    take in the pages under docs/."""
    return ("/" not in path and path.endswith(".md")) or _matches(path, DOCS_ONLY)


def plan(changed: List[str]) -> Dict[str, str]:
    """The jobs of a run. An empty `changed` means the changed files are not known,
    so every job runs."""
    known = bool(changed)
    code = not known or not all(_docs_only(p) for p in changed)
    docs = not known or any(_matches(p, DOCS) for p in changed)
    return {
        "code": json.dumps(code),
        "docs": json.dumps(docs),
        "unit": json.dumps({"include": unit_jobs()}),
    }


if __name__ == "__main__":
    lines = [line.strip() for line in sys.stdin if line.strip()]
    for key, value in plan(lines).items():
        print(f"{key}={value}")
