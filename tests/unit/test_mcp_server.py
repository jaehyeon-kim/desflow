"""`desflow mcp` serves desflow's commands as tools, and each tool gives what its
command gives.

Each tool is called through the SDK's in-memory client and compared with its command
run by `CliRunner` on the same files. The tools that write are checked to be absent
without `--allow-changes`, and the names of the tools and their parameters are pinned,
because 1.x keeps them.
"""

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from unittest import mock

import anyio
import pytest
import yaml
from typer.testing import CliRunner

# The jobs at the lowest Pydantic install one below the SDK's floor, so the SDK
# fails to import there and these tests are left to the other jobs
pytest.importorskip("mcp.server.mcpserver")

from mcp import Client, StdioServerParameters  # noqa: E402

from desflow import examples  # noqa: E402
from desflow.cli import app  # noqa: E402
from desflow.mcp_server import build_server  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
READ_TOOLS = {"check", "explain", "test", "fit", "dist", "schema", "list_examples"}
WRITE_TOOLS = {"run", "experiment", "report", "get_example"}
_FIT = [
    "file",
    "activity",
    "column",
    "unit",
    "candidates",
    "lower",
    "upper",
    "bins",
    "min_count",
]
_FIT += ["tolerance", "drop_invalid"]
_DIST = ["family", "rate", "mean", "std", "low", "value", "high", "mode", "shape"]
_DIST += ["scale", "p"]
# The names of the tools and of their parameters stay the same in every 1.x release
TOOL_PARAMETERS = {
    "check": ["files", "variables"],
    "explain": ["source", "verify", "until", "seed", "replications", "target"],
    "test": ["files", "variables"],
    "fit": _FIT,
    "dist": _DIST,
    "schema": [],
    "list_examples": [],
}
CHANGE_PARAMETERS = TOOL_PARAMETERS | {
    "test": ["files", "variables", "fix"],
    "fit": [*_FIT, "out", "plot"],
    "run": ["file", "until", "seed", "drain", "replications", "level", "measures"]
    + ["workers", "variables"],
    "experiment": ["file", "output"],
    "report": ["folder"],
    "get_example": ["name", "api", "dest", "ref", "force"],
}
# The parameters a call must give; a later 1.x release makes no other one required
REQUIRED = {"check": ["files"], "explain": ["source"], "test": ["files"]}
REQUIRED |= {"fit": ["file"], "run": ["file"], "experiment": ["file"]}
REQUIRED |= {"report": ["folder"], "get_example": ["name"]}
# The 40 packing times of the tutorials, in seconds
PACKING = [
    1.5, 2.5, 2.4, 1.2, 1.3, 1.2, 1.8, 1.4, 2.0, 0.7,
    2.7, 1.4, 1.9, 1.4, 1.3, 1.8, 2.0, 1.4, 1.4, 1.9,
    1.1, 0.8, 1.7, 1.1, 0.7, 1.1, 1.2, 0.9, 0.8, 1.5,
    2.1, 1.3, 1.1, 1.7, 1.9, 1.3, 1.8, 2.2, 1.4, 1.1,
]  # fmt: skip
EXPERIMENT = """\
experiment: packers
model: shop.yaml
until: 10 min
replications: 2
seed: 1
measures: [tasks.pack.wait_mean]
variants:
  two: {}
  three: {Shop.resources.packers.current_cap: 3}
"""


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """A folder with the shop of the Command Line page, its packing times and a small
    experiment of it, as the working folder."""
    shutil.copy(
        ROOT / "docs/snippets/yaml/command_line_shop.yaml", tmp_path / "shop.yaml"
    )
    rows = "\n".join(str(value) for value in PACKING)
    (tmp_path / "packing.csv").write_text(f"seconds\n{rows}\n", encoding="utf-8")
    (tmp_path / "experiment.yaml").write_text(EXPERIMENT, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _call(name, arguments=None, allow_changes=False):
    """Calls one tool through an in-process client and returns the result."""

    async def run():
        async with Client(build_server(allow_changes)) as client:
            return await client.call_tool(name, arguments or {})

    return anyio.run(run)


def _tools(allow_changes):
    """The tools an in-process client lists, by name."""

    async def run():
        async with Client(build_server(allow_changes)) as client:
            return (await client.list_tools()).tools

    return {tool.name: tool for tool in anyio.run(run)}


def _command(*arguments):
    """Runs a command as a user does, and gives its result."""
    return CliRunner().invoke(app, list(arguments))


def _text(result):
    """The text a tool returned."""
    assert not result.is_error, result.content[0].text
    return result.structured_content["result"]


def test_the_tools_that_write_are_served_only_with_allow_changes():
    read = _tools(allow_changes=False)
    changes = _tools(allow_changes=True)
    assert set(read) == READ_TOOLS
    assert all(tool.annotations.read_only_hint for tool in read.values())
    assert set(changes) == READ_TOOLS | WRITE_TOOLS
    read_only = {
        name for name, tool in changes.items() if tool.annotations.read_only_hint
    }
    # With --allow-changes, test can fix and fit can write files
    assert read_only == READ_TOOLS - {"test", "fit"}


@pytest.mark.parametrize("allow_changes", [False, True])
def test_tool_and_parameter_names_stay_stable(allow_changes):
    tools = _tools(allow_changes)
    expected = CHANGE_PARAMETERS if allow_changes else TOOL_PARAMETERS
    assert {
        name: sorted(tool.input_schema.get("properties", {}))
        for name, tool in tools.items()
    } == {name: sorted(parameters) for name, parameters in expected.items()}
    assert {
        name: sorted(tool.input_schema.get("required", []))
        for name, tool in tools.items()
    } == {name: REQUIRED.get(name, []) for name in expected}


@pytest.mark.parametrize(
    "tool, arguments, command",
    [
        ("check", {"files": ["shop.yaml"]}, ["check", "shop.yaml"]),
        (
            "check",
            {"files": ["shop.yaml"], "variables": {"PACKERS": "3"}},
            ["check", "shop.yaml", "--var", "PACKERS=3"],
        ),
        ("test", {"files": ["shop.yaml"]}, ["test", "shop.yaml"]),
        (
            "fit",
            {"file": "packing.csv", "column": "seconds", "lower": 0},
            ["fit", "packing.csv", "--column", "seconds", "--lower", "0"],
        ),
        (
            "dist",
            {"family": "gamma", "mean": 1.5, "std": 0.4832},
            ["dist", "gamma", "--mean", "1.5", "--std", "0.4832"],
        ),
        ("dist", {}, ["dist"]),
        ("list_examples", {}, ["examples", "list"]),
    ],
    ids=["check", "check-variables", "test", "fit", "dist", "dist-list", "examples"],
)
def test_the_text_tools_return_what_the_command_prints(
    folder, tool, arguments, command
):
    if tool == "fit":
        pytest.importorskip("scipy")
    printed = _command(*command)
    assert printed.exit_code == 0, printed.output
    assert printed.stdout.strip() in _text(_call(tool, arguments))


@pytest.mark.parametrize(
    "tool, arguments, command",
    [
        ("explain", {"source": "shop.yaml"}, ["explain", "shop.yaml", "--json"]),
        (
            "explain",
            {"source": "shop.yaml", "verify": True, "seed": 3, "target": 0.9},
            ["explain", "shop.yaml", "--json", "--verify", "--seed", "3"]
            + ["--target", "0.9"],
        ),
        ("schema", {}, ["schema"]),
    ],
    ids=["explain", "explain-verify", "schema"],
)
def test_the_json_tools_return_the_document_of_the_command(
    folder, tool, arguments, command
):
    printed = _command(*command)
    assert printed.exit_code == 0, printed.output
    result = _call(tool, arguments)
    assert not result.is_error, result.content[0].text
    assert result.structured_content == json.loads(printed.stdout)


@pytest.mark.parametrize(
    "arguments, options",
    [
        (
            {"until": "1 min", "seed": 5, "variables": {"PACKERS": "3"}},
            ["--until", "1 min", "--seed", "5", "--var", "PACKERS=3"],
        ),
        (
            {"replications": 2, "seed": 5, "measures": ["tasks.pack.wait_mean"]},
            ["--replications", "2", "--seed", "5", "--measure"]
            + ["tasks.pack.wait_mean"],
        ),
    ],
    ids=["single", "replications"],
)
def test_run_returns_the_summary_the_command_writes(folder, arguments, options):
    printed = _command("run", "shop.yaml", *options, "--summary", "summary.json")
    assert printed.exit_code == 0, printed.output
    result = _call("run", {"file": "shop.yaml", **arguments}, allow_changes=True)
    assert not result.is_error, result.content[0].text
    expected = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    assert result.structured_content == expected


@pytest.mark.parametrize(
    "tool, arguments",
    [
        ("explain", {"source": "many.yaml"}),
        ("run", {"file": "many.yaml", "until": "1 min"}),
        ("run", {"file": "many.yaml", "until": "1 min", "replications": 2}),
    ],
    ids=["explain", "run", "replications"],
)
def test_a_json_tool_gives_each_warning_of_the_command_once(folder, tool, arguments):
    """A model that asks for more packers than its limit runs with fewer, which the
    command only logs."""
    text = (folder / "shop.yaml").read_text(encoding="utf-8")
    model = yaml.safe_load(text)
    model["resources"]["packers"] = {"current_cap": 99, "max_cap": 10}
    (folder / "many.yaml").write_text(yaml.safe_dump(model), encoding="utf-8")
    result = _call(tool, arguments, allow_changes=True)
    assert not result.is_error, result.content[0].text
    expected = [
        "current_cap 99 of resource 'packers' is outside [0, max_cap 10]. Using 10."
    ]
    assert result.structured_content["warnings"] == expected
    assert json.loads(result.content[0].text)["warnings"] == expected


def test_test_with_fix_writes_what_the_command_writes(folder):
    shutil.copy("shop.yaml", "copy.yaml")
    for name in ("shop.yaml", "copy.yaml"):
        text = Path(name).read_text(encoding="utf-8")
        Path(name).write_text(text.replace(": 224", ": 1"), encoding="utf-8")
    printed = _command("test", "copy.yaml", "--fix")
    assert printed.exit_code == 0, printed.output
    result = _call("test", {"files": ["shop.yaml"], "fix": True}, allow_changes=True)
    assert "fixed shop.yaml: two packers" in _text(result)
    assert Path("shop.yaml").read_text(encoding="utf-8") == Path("copy.yaml").read_text(
        encoding="utf-8"
    )


def test_fit_with_out_and_plot_writes_what_the_command_writes(folder):
    pytest.importorskip("scipy")
    options = {"file": "packing.csv", "column": "seconds", "lower": 0}
    printed = _command(
        *("fit", "packing.csv", "--column", "seconds", "--lower", "0"),
        *("--out", "cli.yaml", "--plot", "cli.png"),
    )
    assert printed.exit_code == 0, printed.output
    result = _call("fit", options | {"out": "tool.yaml", "plot": "tool.png"}, True)
    assert "tool.yaml" in _text(result)
    assert Path("tool.yaml").read_text() == Path("cli.yaml").read_text()
    assert Path("tool.png").stat().st_size > 0


def test_fit_gives_the_blueprint_of_an_activity_and_writes_it_only_to_out(folder):
    pytest.importorskip("scipy")
    rows = "".join(
        f"{n},pack,2026-03-02T09:{n:02}:00Z,2026-03-02T09:{n:02}:{10 + n % 9}Z\n"
        for n in range(60)
    )
    log = f"case_id,activity,start_time,end_time\n{rows}"
    (folder / "log.csv").write_text(log, encoding="utf-8")
    printed = _command("fit", "log.csv", "--activity", "pack", "--out", "cli.yaml")
    assert printed.exit_code == 0, printed.output
    expected = Path("cli.yaml").read_text(encoding="utf-8")
    before = set(folder.iterdir())
    options = {"file": "log.csv", "activity": "pack"}
    for allow_changes in (False, True):
        text = _text(_call("fit", options, allow_changes))
        assert text.startswith("# Fit Report: pack") and text.endswith(expected)
        assert "Wrote" not in text
    assert set(folder.iterdir()) == before
    assert "Wrote tool.yaml" in _text(
        _call("fit", options | {"out": "tool.yaml"}, True)
    )
    assert Path("tool.yaml").read_text(encoding="utf-8") == expected
    refused = _call("fit", options | {"column": "x"})
    assert refused.is_error and "takes no --activity" in refused.content[0].text
    refused = _call("fit", {"file": "log.csv"})
    assert refused.is_error and "log.csv has pack (60)" in refused.content[0].text


def test_experiment_and_report_write_what_the_commands_write(folder):
    printed = _command("experiment", "experiment.yaml", "--output", "cli")
    assert printed.exit_code == 0, printed.output
    result = _call(
        "experiment", {"file": "experiment.yaml", "output": "tool"}, allow_changes=True
    )
    assert _text(result) == printed.stdout.strip().replace("cli", "tool")
    for name in ("results.csv", "summary.csv", "report.md"):
        assert (folder / "tool" / name).read_text() == (
            folder / "cli" / name
        ).read_text()
    (folder / "tool" / "report.md").unlink()
    report = _call("report", {"folder": "tool"}, allow_changes=True)
    assert "report.md" in _text(report)
    assert (folder / "tool" / "report.md").read_text() == (
        folder / "cli" / "report.md"
    ).read_text()


def test_get_example_downloads_what_the_command_downloads(folder, monkeypatch):
    """The tool and the command read the examples of this repository in place of GitHub.
    The tool's process imports a `sitecustomize` module that does so."""
    fetch = (
        "from pathlib import Path\n"
        "from desflow import examples\n"
        f"_ROOT = Path({str(ROOT)!r})\n"
        "examples._fetch = lambda url: (\n"
        "    _ROOT / 'examples' / url.split('/examples/', 1)[1]\n"
        ").read_bytes()\n"
    )
    (folder / "site").mkdir()
    (folder / "site/sitecustomize.py").write_text(fetch, encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(folder / "site"))

    def read(url):
        return (ROOT / "examples" / url.split("/examples/", 1)[1]).read_bytes()

    with mock.patch.object(examples, "_fetch", side_effect=read):
        printed = _command("examples", "get", "local", "--api", "yaml", "--dest", "cli")
    result = _call(
        "get_example",
        {"name": "local", "api": "yaml", "dest": "tool"},
        allow_changes=True,
    )
    assert printed.exit_code == 0, printed.output
    assert _text(result) == printed.stdout.strip().replace("cli", "tool")
    assert (folder / "tool/local/yaml/local.yaml").read_bytes() == (
        ROOT / "examples/yaml/local.yaml"
    ).read_bytes()


@pytest.mark.parametrize(
    "tool, arguments, message",
    [
        ("check", {"files": ["nope.yaml"]}, "'nope.yaml' does not exist"),
        (
            "run",
            {"file": "shop.yaml", "measures": ["tasks.pack.wait_mean"]},
            "--measure can only be used with --replications",
        ),
        (
            "run",
            {"file": "shop.yaml", "workers": 2},
            "--workers can only be used with --replications",
        ),
        (
            "run",
            {"file": "shop.yaml", "level": 0.9},
            "--level can only be used with --replications",
        ),
        ("explain", {"source": "shop.yaml", "target": 20}, "--target must be above 0"),
    ],
    ids=[
        *("missing-file", "refused-option", "refused-workers", "refused-level"),
        "refused-value",
    ],
)
def test_a_refused_call_returns_the_message_of_the_command(
    folder, tool, arguments, message
):
    result = _call(tool, arguments, allow_changes=True)
    assert result.is_error
    assert message in result.content[0].text


def test_a_file_name_that_looks_like_an_option_stays_a_file_name(folder):
    """A read-only `test` given `--fix` among its files reads it as a file that is
    not there, not as the option that writes the expected values."""
    before = (folder / "shop.yaml").read_text(encoding="utf-8")
    result = _call("test", {"files": ["shop.yaml", "--fix"]})
    assert result.is_error
    assert "--fix" in result.content[0].text
    assert (folder / "shop.yaml").read_text(encoding="utf-8") == before


def test_a_tool_gives_its_text_without_colour_codes(folder, monkeypatch):
    """Typer writes colour codes when GITHUB_ACTIONS, FORCE_COLOR or PY_COLORS is set;
    a tool's text has none, so a client reads the message as the CLI prints it."""
    monkeypatch.setenv("FORCE_COLOR", "1")
    result = _call("test", {"files": ["shop.yaml", "--fix"]})
    assert result.is_error
    assert "\x1b" not in result.content[0].text
    assert "--fix" in result.content[0].text


def test_a_single_run_with_no_end_time_is_refused(folder):
    """The tool refuses a run that never ends, as replications are refused, and a given
    until runs."""
    shop = (folder / "shop.yaml").read_text(encoding="utf-8")
    (folder / "endless.yaml").write_text(
        shop.replace("run: {until: 10 min}", ""), encoding="utf-8"
    )
    result = _call("run", {"file": "endless.yaml"}, allow_changes=True)
    assert result.is_error
    assert "a run needs an end time" in result.content[0].text
    result = _call("run", {"file": "endless.yaml", "until": "1 min"}, True)
    assert not result.is_error, result.content[0].text


# A model in real time that says when its process starts and when it is closed
_PACED = """\
import os
from pathlib import Path

from desflow import SimulationContext

app = SimulationContext(sim_id="Paced", factor=1, random_seed=1)


@app.add_process
def tick(context):
    Path("started.txt").write_text(str(os.getpid()))
    while True:
        yield context.env.timeout(1)
"""


async def _started(folder):
    """Waits until the model of `_PACED` runs, and gives the id of its process."""
    with anyio.fail_after(60):
        while not (folder / "started.txt").exists() or not (
            folder / "started.txt"
        ).read_text(encoding="utf-8"):
            await anyio.sleep(0.05)
    return int((folder / "started.txt").read_text(encoding="utf-8"))


def _is_running(process):
    if sys.platform == "win32":
        # os.kill(process, 0) would end the process there
        command = ["tasklist", "/FI", f"PID eq {process}", "/NH", "/FO", "CSV"]
        found = subprocess.run(command, capture_output=True, text=True, check=True)
        return f'"{process}"' in found.stdout
    try:
        os.kill(process, 0)
    except ProcessLookupError:
        return False
    return True


def test_a_long_run_keeps_no_other_call_waiting_and_ends_when_cancelled(folder):
    """A paced run of an hour goes on while another tool answers, and its process is gone
    once the call is cancelled."""
    (folder / "paced.py").write_text(_PACED, encoding="utf-8")
    seen = {}

    async def run():
        async with (
            Client(build_server(True)) as client,
            anyio.create_task_group() as group,
        ):
            group.start_soon(
                client.call_tool, "run", {"file": "paced.py", "until": "1 h"}
            )
            seen["process"] = await _started(folder)
            with anyio.fail_after(60):
                result = await client.call_tool("check", {"files": ["shop.yaml"]})
            seen["check"] = _text(result)
            seen["running"] = _is_running(seen["process"])
            group.cancel_scope.cancel()

    anyio.run(run)
    assert "ok shop.yaml" in seen["check"]
    assert seen["running"]
    end = time.monotonic() + 30
    while _is_running(seen["process"]) and time.monotonic() < end:
        time.sleep(0.05)
    assert not _is_running(seen["process"])


def test_an_error_of_a_model_is_its_message_without_a_traceback(folder):
    """A task that raises ends the run; the tool's error says why in a few lines."""
    (folder / "broken.py").write_text(
        _PACED.replace("factor=1", "factor=0").replace(
            "    while True:\n",
            "    raise RuntimeError('no such shelf')\n    while True:\n",
        ),
        encoding="utf-8",
    )
    result = _call("run", {"file": "broken.py", "until": "1 min"}, allow_changes=True)
    assert result.is_error
    assert "no such shelf" in result.content[0].text
    assert "Traceback" not in result.content[0].text


def test_the_protocol_stream_holds_only_messages(folder):
    """`desflow mcp` is started as a client starts it, and runs a model whose Console
    sink prints records. Nothing reaches stdout outside the messages: before the first
    message, and during the call."""
    console = (folder / "shop.yaml").read_text(encoding="utf-8")
    console = console.replace(
        "stats: basic", "egress:\n  - {type: Console}\n\nstats: basic"
    )
    (folder / "console.yaml").write_text(console, encoding="utf-8")
    command = [sys.executable, "-c", "from desflow.cli import app; app()", "mcp"]

    closed_at_once = subprocess.run(
        [*command, "--allow-changes"],
        cwd=folder,
        input=b"",
        capture_output=True,
        timeout=60,
    )
    assert closed_at_once.returncode == 0
    assert closed_at_once.stdout == b""

    async def run():
        server = StdioServerParameters(
            command=command[0], args=[*command[1:], "--allow-changes"], cwd=folder
        )
        async with Client(server) as client:
            return await client.call_tool(
                "run", {"file": "console.yaml", "until": "1 min", "seed": 5}
            )

    result = anyio.run(run)
    assert not result.is_error, result.content[0].text
    assert result.structured_content["end_time"] == 60
