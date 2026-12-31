"""Decides the test jobs of a pull request, for the `plan` job of `pull-request.yml`.

One run holds every test (owner, 24 Dec 2026). A pull request is up to date with `main`
when it merges, so `main` holds the code it tested, and a push to `main`
(`pipeline.yml`) runs no test job. The test jobs are of two kinds:

- the normal suite, on Python 3.11 to 3.15, every version desflow supports, on Ubuntu,
  and on Python 3.12 on Windows. Each system has three jobs, named for what they test:
  the comparison with SimPy, the connectors and the server, and the rest of the package.
  They take about the same time, except the last one on Windows, which is slower and
  runs as two halves. The tests marked `every_model` run on the small set of
  models only (tests/small_set.py). On four of the systems the comparison with SimPy
  runs every known case against its original program (`--every-original`), because some
  failed on one version only. The Python 3.11 jobs install the lowest Pydantic that
  pyproject.toml allows, and leave out the three tests that compare a committed file with
  one the newest Pydantic writes, which the other versions run.
- the other tests marked `every_model`, on every model once. Each share runs on another
  version or on Windows, so every one of them meets some of the models.

A change to files that no code job reads, such as the stylesheets, skips the code jobs,
and the docs tests run only when the files they read change.

    git diff --name-only <base>...HEAD | python scripts/ci_plan.py

It writes `name=value` lines for `$GITHUB_OUTPUT`. The shares of the models are dealt by
the times in `tests/durations.json`, measured on the runners.
"""

import fnmatch
import json
import re
import sys
import tomllib
from pathlib import Path
from typing import Dict, List, Sequence

ROOT = Path(__file__).resolve().parents[1]
ALL = "tests/unit tests/conformance tests/benchtop tests/known_cases"
SIMPY = "tests/conformance tests/benchtop tests/known_cases"
# The tests of the connectors and the server, as patterns under tests/unit
CONNECTORS = [
    "server",
    "test_admin_*.py",
    "test_connector_*.py",
    "test_egress_*.py",
    "test_ingress_*.py",
    "test_local_connectors.py",
    "test_schema_registry.py",
    "test_sink_records.py",
]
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
PYPROJECT = ROOT / "pyproject.toml"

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


def connector_tests() -> List[str]:
    """The files and folders of `CONNECTORS`. They are named one by one, because the
    shell of a Windows runner expands no pattern."""
    unit = ROOT / "tests" / "unit"
    found = {path for pattern in CONNECTORS for path in unit.glob(pattern)}
    return sorted(path.relative_to(ROOT).as_posix() for path in found)


def _job(
    label: str,
    os: str,
    python: str,
    paths: str,
    marks: str = "not paced",
    share: str = "1/1",
    args: Sequence[str] = (),
) -> Dict:
    """One test job. The jobs of `FLOOR_VERSION` install the lowest Pydantic and leave
    out the tests that need the newest."""
    floor = python == FLOOR_VERSION
    args = list(args)
    if floor:
        args += [f"--deselect {t}" for t in NEWEST_PYDANTIC_ONLY]
        args += [f"--ignore {t}" for t in ABOVE_THE_FLOOR]
    return {
        "name": f"{label}, Python {python}{', lowest Pydantic' if floor else ''}, "
        f"{SYSTEMS[os]}",
        "os": os,
        "python": python,
        "paths": paths,
        "marks": marks,
        "shard": share,
        "uv_args": f"--with pydantic=={pydantic_floor()}" if floor else "",
        "pytest_args": " ".join(args),
    }


def unit_jobs() -> List[Dict]:
    """The jobs of the two kinds."""
    systems = [("ubuntu-latest", python) for python in VERSIONS] + [WINDOWS]
    connectors = connector_tests()
    others = [f"--ignore {path}" for path in connectors]
    jobs = []
    for system in systems:
        if system in ORIGINALS:
            label, every = "SimPy comparison and every known case", ["--every-original"]
        else:
            label, every = "SimPy comparison", []
        jobs.append(_job(label, *system, SIMPY, args=every))
        label, halves = "Engine, builder, YAML and commands", 2
        if system == WINDOWS:
            for half in range(1, halves + 1):
                part, share = f"{label}, half {half}", f"{half}/{halves}"
                jobs.append(_job(part, *system, "tests/unit", share=share, args=others))
        else:
            jobs.append(_job(label, *system, "tests/unit", args=others))
        jobs.append(_job("Connectors and server", *system, " ".join(connectors)))
    for number, system in enumerate(systems, 1):
        jobs.append(
            _job(
                f"Every model, share {number} of {len(systems)}",
                *system,
                ALL,
                marks="every_model and not originals and not paced",
                share=f"{number}/{len(systems)}",
                args=["--every-model"],
            )
        )
    return jobs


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
