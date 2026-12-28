"""Every example's Quick Start is the same template, filled from the example list.

`quick_start` builds the Quick Start of one example in one way of writing it, from
`desflow.examples.EXAMPLES`: the files `desflow examples get` downloads, the
odctl profile, the extras, the blueprint `desflow explain` reads, and how the run ends. Every example page, and Getting
Started, must show exactly that text in each tab, so the steps, their names and their
numbers are the same everywhere.
"""

import re
import subprocess
import sys
from pathlib import Path

import pytest

from desflow.examples import EXAMPLES, Example

ROOT = Path(__file__).resolve().parents[2]
PAGES = {
    "local": "docs/examples/complete-models/local-simulation.md",
    "kafka": "docs/examples/complete-models/kafka-digital-twin.md",
    "parquet": "docs/examples/complete-models/fast-forward-to-parquet.md",
    "iceberg": "docs/examples/complete-models/fast-forward-to-iceberg.md",
    "postgres": "docs/examples/complete-models/postgresql.md",
    "redis": "docs/examples/complete-models/redis.md",
    "backfill-live": "docs/examples/complete-models/parquet-history-kafka-live.md",
    "related-records": "docs/examples/complete-models/orders-with-their-items.md",
    # The shop examples of step 1 are shown on the page of their subject.
    "stock": "docs/build-a-model/stock/stores-and-containers.md",
    "flow": "docs/build-a-model/tasks-and-routes/task-flow-routing-rework.md",
    "measuring": "docs/run-a-study/measure-one-run/built-in-statistics.md",
    # The 0.22.0 examples are shown on the page that teaches their feature.
    "patience": "docs/build-a-model/resources-and-queues/leave-or-skip-a-queue.md",
    "filtered-inventory": "docs/build-a-model/stock/stores-and-containers.md",
    "process-interaction": "docs/build-a-model/waiting-and-signals/signals-and-waiting.md",
    "process-events": "docs/build-a-model/waiting-and-signals/signals-and-waiting.md",
    "loading-lane": "docs/build-a-model/stock/advanced-stores.md",
    "interruptions": "docs/build-a-model/resources-and-queues/priority-and-urgent-orders.md",
    "competing-resources": "docs/build-a-model/resources-and-queues/hold-several-resources.md",
    "end-conditions": "docs/build-a-model/time-and-run-control/start-end-and-warm-up.md",
    "breakdowns": "docs/build-a-model/resources-and-queues/model-breakdowns.md",
    "changing-demand": "docs/build-a-model/when-things-happen/opening-hours-and-rush-times.md",
    "local-replay": "docs/build-a-model/inputs-from-your-data/replay-recorded-arrivals.md",
    "faults": "docs/test-your-systems/all-delivery-faults.md",
    "file": "docs/run-live/receive-messages.md",
    "replications": "docs/run-a-study/repeat-the-run/number-of-runs-and-warm-up.md",
    "experiment": "docs/run-a-study/compare-designs/run-experiments.md",
    "fitting": "docs/cli/fit.md",
    "open-orders": "docs/build-a-model/time-and-run-control/start-with-open-work.md",
    # SimPy's own examples, written in desflow
    "simpy-bank-renege": "docs/examples/simpy-examples/bank-renege.md",
    "simpy-carwash": "docs/examples/simpy-examples/carwash.md",
    "simpy-machine-shop": "docs/examples/simpy-examples/machine-shop.md",
    "simpy-movie-renege": "docs/examples/simpy-examples/movie-renege.md",
    "simpy-gas-station-refuel": "docs/examples/simpy-examples/gas-station-refueling.md",
    "simpy-process-communication": "docs/examples/simpy-examples/process-communication.md",
    "simpy-latency": "docs/examples/simpy-examples/event-latency.md",
}
TABS = {"yaml": "YAML", "builder": "Builder", "low-level": "Low-level"}
ODCTL = '"odctl>=1.0,<2"'


def _package(example: Example) -> str:
    return f'"desflow[{example.extras}]"' if example.extras else "desflow"


def _run(example: Example, api: str, uv: bool) -> str:
    main = Path(example.files[api][0]).name
    if api == "yaml":
        return example.yaml_command or f"desflow run {main}"
    if uv:
        return f"uv run --no-project --with {_package(example)} {main}"
    return f"python {main}"


def quick_start(example: Example, api: str) -> str:
    """The Quick Start of one example in one way of writing it, as Markdown.

    Nothing needs a virtual environment. With uv, `uv tool install` installs the
    `desflow` and `odctl` commands, and `uv run --with` runs a Python file without
    installing anything; with pip, `pip install` does both. The other steps are the
    same command in both ways.
    """
    folder = f"{example.name}/{api}"
    run_title = "Run it (Ctrl + C to stop)" if example.until_stopped else "Run it"

    # One command installs both: --with-executables-from also puts odctl on the path.
    uv_install = [f"uv tool install {_package(example)}"]
    if example.profile:
        uv_install = [
            f"uv tool install {_package(example)} --with-executables-from {ODCTL}"
        ]
    pip_packages = _package(example)
    if example.profile:
        pip_packages += f" {ODCTL}"
    if example.watch:
        pip_packages += f" {example.watch_needs}"

    def steps(uv: bool):
        lines = [
            "# 1. Install",
            *(uv_install if uv else [f"pip install {pip_packages}"]),
        ]
        rest = [
            [
                "Download the example",
                f"desflow examples get {example.name} --api {api}",
                f"cd {folder}",
            ]
        ]
        if example.explain and api == "yaml":
            rest.append(
                [
                    "Find the bottleneck, with no run",
                    f"desflow explain {example.explain}",
                ]
            )
        if example.profile:
            rest.append(["Start its service", f"odctl up {example.profile}"])
        rest.append([run_title, _run(example, api, uv)])
        if example.watch:
            watch = (
                f"uv run --no-project --with {_package(example)} --with {example.watch_needs} ../{example.watch}"
                if uv
                else f"python ../{example.watch}"
            )
            rest.append(
                [
                    "In a second terminal, in the same folder, watch and steer it at http://localhost:8080",
                    watch,
                ]
            )
        for number, (title, *commands) in enumerate(rest, start=2):
            lines += ["", f"# {number}. {title}", *commands]
        return lines

    def block(lines):
        return "```bash\n" + "\n".join(lines) + "\n```"

    intro = (
        "**Quick Start**\n\n"
        "`desflow examples get` downloads the example at the release you install, into a "
        "folder of its own. Pick uv or pip:\n\n"
    )

    def tab(title, lines):
        return f'=== "{title}"\n\n' + "\n".join(
            ("    " + row) if row else "" for row in block(lines).split("\n")
        )

    return intro + tab("uv", steps(True)) + "\n\n" + tab("pip", steps(False))


def _tab(text: str, title: str) -> str:
    """The bodies of every tab with this title, without their indent.

    A page can have other tab sets before its example, so every tab of the
    title is searched.
    """
    bodies = re.findall(
        rf'^=== "{title}"\n(.*?)(?=^=== "|^---$|^#|\Z)', text, re.S | re.M
    )
    assert bodies, f"no {title} tab"
    return "\n".join(
        row[4:] if row.startswith("    ") else row
        for body in bodies
        for row in body.split("\n")
    )


@pytest.mark.parametrize("name", list(PAGES))
def test_example_page_quick_starts_follow_the_template(name):
    text = (ROOT / PAGES[name]).read_text(encoding="utf-8")
    for api, title in TABS.items():
        assert quick_start(EXAMPLES[name], api) in _tab(text, title), (
            f"{name}: {title} tab"
        )


def test_getting_started_uses_the_template():
    text = (ROOT / "docs" / "get-started" / "installation.md").read_text(
        encoding="utf-8"
    )
    for api, title in TABS.items():
        assert quick_start(EXAMPLES["local"], api) in _tab(text, title), title


def test_every_example_has_a_page():
    assert set(PAGES) == set(EXAMPLES)


def test_readme_quick_start_runs_the_file_it_shows(tmp_path):
    """The README's Quick Start has one example: the file on the page is the file run,
    and the output below it is what the run prints for the first order."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    start = readme.index("## Quick Start")
    section = readme[start : readme.index("\n## ", start)]
    shown = re.findall(r'^```yaml title="[^"]*/([^"/]+)"$', section, re.M)
    run = re.findall(r"^desflow run (\S+)$", section, re.M)
    assert len(shown) == 1 and run == shown
    output = re.search(r"^```text\n(.*?)^```$", section, re.M | re.S).group(1)
    blueprint = (ROOT / "docs/snippets/yaml" / shown[0]).read_text(encoding="utf-8")
    assert "factor: 1.0" in blueprint
    unpaced = tmp_path / shown[0]
    unpaced.write_text(blueprint.replace("factor: 1.0", "factor: 0"), encoding="utf-8")
    command = "from desflow.cli import app; app()"
    done = subprocess.run(
        [sys.executable, "-c", command, "run", str(unpaced)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
    )
    assert done.returncode == 0, done.stdout
    printed = re.sub(r"'timestamp': '[^']*'", "'timestamp': '...'", done.stdout)
    events = [line for line in printed.splitlines() if "'key': 'orders-1'" in line]
    assert output.splitlines() == events


def test_readme_downloads_examples_that_exist():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    found = re.findall(
        r"^desflow examples get (\S+) --api (\S+)\ndesflow \S+ (\S+)$", readme, re.M
    )
    assert found
    for name, api, path in found:
        folder, api_folder, file = path.split("/")
        assert (folder, api_folder) == (name, api) and name in EXAMPLES
        assert (ROOT / "examples" / api / file).is_file(), path


@pytest.mark.parametrize(
    "name",
    [name for name, example in EXAMPLES.items() if example.profile and name in PAGES],
)
def test_the_service_is_stopped_after_the_check_of_the_result(name):
    """No Quick Start stops its service, so the reader can read the result back first.

    The page reads the result back from the running service under What It Writes and
    stops the service there, after that command.
    """
    text = (ROOT / PAGES[name]).read_text(encoding="utf-8")
    stop = f"odctl down {EXAMPLES[name].profile} --volumes"
    check = text.index("\n## What It Writes")
    assert stop in text[check:], f"{name}: What It Writes does not stop the service"
    assert stop not in text[:check], f"{name}: a Quick Start stops the service"
    section = text[check : text.index("\n## Full Files")]
    read_back = [m for m in ("docker exec", "python -c") if m in section]
    assert read_back, f"{name}: What It Writes has no read-back command"
    assert section.index(read_back[0]) < section.index(stop), (
        f"{name}: the read-back comes after the stop"
    )
