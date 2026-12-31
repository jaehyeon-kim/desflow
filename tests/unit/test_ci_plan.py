"""scripts/ci_plan.py plans the test jobs of a pull request, whose one run holds every test.

The normal suite runs on every supported Python, 3.11 at the lowest Pydantic, and on
Windows. Every known case runs against its original program on four systems, and every
other test repeated over the models runs on every model once. A change skips the code
jobs or the docs tests when it touches nothing they read.
"""

import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "ci_plan.py"
_spec = importlib.util.spec_from_file_location("ci_plan", SCRIPT)
assert _spec is not None and _spec.loader is not None
ci_plan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ci_plan)

SRC = ["src/desflow/builder/task.py"]


def _plan(changed):
    return {k: json.loads(v) for k, v in ci_plan.plan(changed).items()}


def _jobs(kind):
    return [job for job in ci_plan.unit_jobs() if job["name"].startswith(kind)]


SYSTEMS = {("ubuntu-latest", v) for v in ("3.11", "3.12", "3.13", "3.14", "3.15")} | {
    ("windows-latest", "3.12")
}


def _systems(jobs):
    return sorted((job["os"], job["python"]) for job in jobs)


def _files(job):
    """The test files that a job's paths and `--ignore` options leave it."""
    root = SCRIPT.parents[1]

    def under(path):
        path = root / path
        return {path} if path.is_file() else set(path.rglob("test_*.py"))

    words = job["pytest_args"].split()
    left_out = [w for flag, w in zip(words, words[1:]) if flag == "--ignore"]
    files = set().union(*(under(path) for path in job["paths"].split()))
    return files - set().union(*(under(path) for path in left_out))


def test_the_normal_suite_runs_whole_on_every_supported_python_and_on_windows():
    # The two halves of Windows are the same job but for the share of the tests
    halves = [job for job in _jobs("Engine") if job["os"] == "windows-latest"]
    assert [job["shard"] for job in halves] == ["1/2", "2/2"]
    assert len({job["name"] for job in halves}) == 2
    first, second = ({**job, "name": "", "shard": ""} for job in halves)
    assert first == second
    subjects = [
        [job for job in _jobs(kind) if job != halves[1]]
        for kind in ("SimPy comparison", "Engine", "Connectors")
    ]
    for jobs in subjects:
        assert _systems(jobs) == sorted(SYSTEMS)
        assert {job["marks"] for job in jobs} == {"not paced"}
        assert {job["shard"] for job in jobs if job != halves[0]} == {"1/1"}
        assert not any("--every-model" in job["pytest_args"] for job in jobs)
    folders = ("unit", "conformance", "benchtop", "known_cases")
    tests = SCRIPT.parents[1] / "tests"
    suite = {path for f in folders for path in (tests / f).rglob("test_*.py")}
    for own in zip(*(sorted(jobs, key=lambda j: j["name"][-20:]) for jobs in subjects)):
        assert len(set(_systems(own))) == 1
        files = [path for job in own for path in _files(job)]
        assert len(files) == len(set(files)), "a file runs in two jobs of a system"
        left = {
            path.relative_to(tests.parent).as_posix() for path in suite - set(files)
        }
        floor = own[0]["python"] == "3.11"
        assert left == (set(ci_plan.ABOVE_THE_FLOOR) if floor else set())


def test_every_known_case_meets_its_original_on_four_systems():
    """Three cases once failed on Python 3.12 and passed on 3.11 and 3.15."""
    jobs = _jobs("SimPy comparison and every known case")
    assert _systems(jobs) == [
        ("ubuntu-latest", "3.11"),
        ("ubuntu-latest", "3.12"),
        ("ubuntu-latest", "3.15"),
        ("windows-latest", "3.12"),
    ]
    for job in ci_plan.unit_jobs():
        assert ("--every-original" in job["pytest_args"]) == (job in jobs)


def test_every_model_runs_once_shared_out_over_the_systems():
    jobs = _jobs("Every model")
    shares = [f"{n}/{len(jobs)}" for n in range(1, len(jobs) + 1)]
    assert sorted(job["shard"] for job in jobs) == shares
    assert _systems(jobs) == sorted(SYSTEMS)
    assert {job["marks"] for job in jobs} == {
        "every_model and not originals and not paced"
    }
    assert all("--every-model" in job["pytest_args"] for job in jobs)


def test_python_3_11_runs_at_the_lowest_pydantic():
    """Its jobs install the floor in pyproject.toml and leave out the tests that need
    the newest Pydantic; the other versions run those tests at the locked one."""
    floor = ci_plan.pydantic_floor()
    pyproject = (SCRIPT.parents[1] / "pyproject.toml").read_text()
    assert f'"pydantic>={floor}"' in pyproject
    for job in ci_plan.unit_jobs():
        lowest = job["python"] == "3.11"
        assert job["uv_args"] == (f"--with pydantic=={floor}" if lowest else "")
        assert ("lowest Pydantic" in job["name"]) == lowest
        for flag, tests in (
            ("--deselect", ci_plan.NEWEST_PYDANTIC_ONLY),
            ("--ignore", ci_plan.ABOVE_THE_FLOOR),
        ):
            for test in tests:
                assert (f"{flag} {test}" in job["pytest_args"]) == lowest
                assert (SCRIPT.parents[1] / test.split("::")[0]).is_file()


def test_a_docs_only_change_skips_the_code_jobs():
    plan = _plan(["docs/css/code-lines.css", "mkdocs.yml", "CONTRIBUTING.md"])
    assert not plan["code"] and plan["docs"]
    assert _plan(["CONTRIBUTING.md", "src/desflow/cli/run.py"])["code"]


def test_a_page_or_snippet_change_runs_the_code_jobs_that_read_it():
    # The unit tests check each page's imports and run the snippet blueprints, and
    # the regression captures the blueprints under docs/
    for path in (
        "docs/index.md",
        "docs/snippets/yaml/dynamic_topology.yaml",
        "docs/snippets/yaml/simpy_forms.py",
    ):
        assert _plan([path])["code"], path


def test_the_docs_tests_run_when_a_test_file_they_read_changes():
    for path in (
        "tests/conformance/test_yaml_only.py",
        "tests/conformance/register.yaml",
        "tests/known_cases/bt_aq1/original.py",
        "tests/regression/left_out.yaml",
    ):
        assert _plan([path])["docs"], path


def test_the_docs_tests_run_only_when_what_they_read_changes():
    assert _plan(SRC)["docs"]
    assert not _plan(["tests/unit/test_values.py"])["docs"]


def test_unknown_changes_run_every_job():
    plan = _plan([])
    assert plan["code"] and plan["docs"]


def test_every_job_of_the_workflow_counts_in_its_result():
    """`checks-passed` is the one check that branch protection requires."""
    import yaml

    workflow = SCRIPT.parents[1] / ".github" / "workflows" / "pull-request.yml"
    jobs = yaml.safe_load(workflow.read_text())["jobs"]
    assert set(jobs["checks-passed"]["needs"]) == set(jobs) - {"checks-passed"}


def test_every_extra_has_an_install_check():
    import tomllib

    pyproject = tomllib.loads((SCRIPT.parents[1] / "pyproject.toml").read_text())
    extras = set(pyproject["project"]["optional-dependencies"])
    checks = {
        p.stem.removeprefix("check_")
        for p in (SCRIPT.parent / "install_checks").glob("check_*.py")
    }
    assert checks == extras | {"core"}


def test_the_all_extra_names_every_other_extra():
    import tomllib

    extras = tomllib.loads((SCRIPT.parents[1] / "pyproject.toml").read_text())[
        "project"
    ]["optional-dependencies"]
    named = extras["all"][0].removeprefix("desflow[").removesuffix("]").split(",")
    assert sorted(named) == sorted(set(extras) - {"all"})


def test_a_step_that_pipes_into_tee_fails_when_the_command_before_it_fails():
    """A step runs as `bash -e {0}` without `shell: bash`, and the status of a pipe is
    then that of `tee`, so a plan that raises would leave every output empty and skip
    every test job while the checks pass."""
    import yaml

    piped = []
    for workflow in (SCRIPT.parents[1] / ".github" / "workflows").glob("*.yml"):
        jobs = yaml.safe_load(workflow.read_text())["jobs"]
        for name, job in jobs.items():
            for step in job.get("steps", []):
                if "| tee" in step.get("run", ""):
                    piped.append((workflow.name, name, step.get("shell")))
    assert piped, "no step pipes into tee, so this test checks nothing"
    assert [p for p in piped if p[2] != "bash"] == []


def test_every_paced_test_runs_in_the_paced_job_without_parallel_workers():
    """The other jobs deselect `paced`, so a paced test under tests/unit that the paced job leaves out would run only where
    other tests' CPU time can make it late."""
    import yaml

    root = SCRIPT.parents[1]
    workflow = root / ".github" / "workflows" / "pull-request.yml"
    jobs = yaml.safe_load(workflow.read_text())["jobs"]
    commands = [
        s["run"] for s in jobs["paced"]["steps"] if "pytest" in s.get("run", "")
    ]
    assert len(commands) == 1 and " -n " not in commands[0]
    folders = {
        path.parent.relative_to(root).as_posix()
        for path in (root / "tests").rglob("test_*.py")
        if any(
            line.lstrip().startswith(("@pytest.mark.paced", "pytestmark"))
            and "paced" in line
            for line in path.read_text(encoding="utf-8").splitlines()
        )
    }
    assert folders
    assert all(folder in commands[0] for folder in folders)
