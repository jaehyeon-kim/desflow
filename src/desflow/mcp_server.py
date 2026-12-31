"""The MCP server of `desflow mcp`: desflow's commands as tools for an AI assistant.

Each tool runs its command in a process of its own (`cli/_tool.py`), with the arguments a
user would type, so a tool and its command parse, check and refuse the same way. A long
run keeps no other call waiting, a cancelled call ends its command, and no model stays in
the memory of the server. A tool whose command prints JSON (`explain --json`, `schema`,
and the file of `run --summary`) returns that document as its structured content; every
other tool returns what its command prints. A command that exits with a code other than 0
makes the tool return an error with the command's message.

The tools that write nothing are always served. The tools that write, `run`,
`experiment`, `report`, `get_example`, `test` with `fix` and `fit` with `out` or
`plot`, are served only with `desflow mcp --allow-changes`, because a run sends records
to the blueprint's sinks and the others write files.
"""

import json
import os
import re
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Optional, Sequence

import anyio
from anyio.abc import Process
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent, ToolAnnotations

# What runs a command. -P keeps the working folder out of the places that Python imports
# from, so a file there cannot take the place of a module
_PROGRAM = [sys.executable, "-P", "-m", "desflow.cli._tool"]
# How long a cancelled command has to close its sinks, in seconds
_CLOSES_WITHIN = 10.0

# A terminal control sequence, such as the colour codes Typer's Rich console writes
# when GITHUB_ACTIONS, FORCE_COLOR or PY_COLORS is set (typer.rich_utils.FORCE_TERMINAL)
_CONTROL = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
# The message of a warning or an error in the log, as desflow.cli._common.LOG_FORMAT
# writes it
_WARNING = re.compile(r"^\S+ \[(?:WARNING|ERROR|CRITICAL)\] [\w.]+: (.+)$", re.M)

_READ_ONLY = ToolAnnotations(read_only_hint=True)
_WRITES = ToolAnnotations(read_only_hint=False, destructive_hint=True)


class _Printed(NamedTuple):
    """What a command wrote to stdout and to stderr."""

    stdout: str
    stderr: str

    def text(self) -> str:
        """What the command printed, stderr first, without trailing blank lines."""
        return (self.stderr + self.stdout).rstrip()

    def warnings(self) -> List[str]:
        """The warnings and errors that the command logged, each once."""
        return list(dict.fromkeys(_WARNING.findall(self.stderr)))


async def _run(
    arguments: List[str], needs_end: Optional[Dict[str, Any]] = None
) -> _Printed:
    """
    Runs a `desflow` command in a process of its own and gives what it prints. When the
    call is cancelled, the command is stopped as Ctrl+C stops it.

    Args:
        arguments: The command line after `desflow`, such as `["check", "shop.yaml"]`.
        needs_end: The `file` and `variables` of a model that must have an end, or None.

    Returns:
        _Printed: What the command wrote to stdout and to stderr.

    Raises:
        ToolError: With the command's output as the message, when the command exits
            with a code other than 0 or raises.
    """
    command = [*_PROGRAM, json.dumps(needs_end), *arguments]
    # The output goes to files, because a paced run can print for hours
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        process = await anyio.open_process(
            command,
            stdin=subprocess.DEVNULL,  # the server's own holds the client's messages
            stdout=out,
            stderr=err,
            env={**os.environ, "PYTHONIOENCODING": "utf-8"},
            start_new_session=True,
        )
        try:
            code = await process.wait()
        finally:
            if process.returncode is None:
                with anyio.CancelScope(shield=True):
                    await _stop(process)
        printed = _Printed(_text_of(out), _text_of(err))
    if code != 0:
        text = printed.text()
        raise ToolError(text or f"desflow {arguments[0]} exited with code {code}.")
    return printed


def _text_of(file: Any) -> str:
    """What a command wrote to a file. A client reads the text, not a terminal, so it has
    no colour codes."""
    file.seek(0)
    text = file.read().decode("utf-8", "replace").replace("\r\n", "\n")
    return _CONTROL.sub("", text)


async def _stop(process: Process) -> None:
    """Ends a command and the processes that it started, such as those of replications."""
    if sys.platform == "win32":
        process.kill()
        await process.wait()
        return
    process.terminate()
    with anyio.move_on_after(_CLOSES_WITHIN):
        await process.wait()
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass  # all of them have ended
    await process.wait()


def _document(text: str, warnings: Sequence[str] = ()) -> CallToolResult:
    """A JSON document a command printed or wrote, as the tool's structured content. The
    warnings, when there are any, are added under the key `warnings`: an assistant reads
    only the result, not the log."""
    document = json.loads(text)
    if warnings:
        document["warnings"] = list(warnings)
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(document, indent=2))],
        structured_content=document,
    )


# Each tool puts the values a caller gives as file names, sources and names after
# `--`, so a value such as `--fix` is read as a name, never as an option
def _options(**values: Any) -> List[str]:
    """The command-line options for these values, in order: a name becomes
    `--name-with-dashes`, True a flag, a list a repeated option, a mapping repeated
    `--var NAME=VALUE`, and None or False nothing."""
    arguments: List[str] = []
    for name, value in values.items():
        option = "--" + name.replace("_", "-")
        if value is None or value is False:
            continue
        if value is True:
            arguments.append(option)
        elif isinstance(value, dict):
            for key, text in value.items():
                arguments += [option, f"{key}={text}"]
        elif isinstance(value, list):
            for item in value:
                arguments += [option, str(item)]
        else:
            arguments += [option, str(value)]
    return arguments


def build_server(allow_changes: bool) -> MCPServer:
    """
    Builds the MCP server with desflow's tools.

    Args:
        allow_changes: Also serve the tools that write: `run`, `experiment`,
            `report`, `get_example`, `test` with `fix`, and `fit` with `out` and
            `plot`.

    Returns:
        MCPServer: The server. `run()` serves it on stdio.
    """
    server = MCPServer("desflow")

    @server.tool(
        description="Check that each blueprint or Python file builds, without "
        "running it, as `desflow check` does. variables fill ${NAME} as --var does.",
        annotations=_READ_ONLY,
    )
    async def check(
        files: List[str], variables: Optional[Dict[str, str]] = None
    ) -> str:
        """Checks each file and returns what `desflow check` prints."""
        return (await _run(["check", *_options(var=variables), "--", *files])).text()

    @server.tool(
        description="Explain a model as `desflow explain --json` does: its graph, "
        "each resource's utilisation, status and wait where the queueing formulas "
        "apply, the bottleneck and the tuning hints. With verify, also run it "
        "unpaced and compare. The shape can change with its schema_version.",
        annotations=_READ_ONLY,
    )
    async def explain(
        source: str,
        verify: bool = False,
        until: Optional[str] = None,
        seed: Optional[int] = None,
        replications: Optional[int] = None,
        target: float = 0.85,
    ) -> CallToolResult:
        """Explains the model and returns the document `desflow explain --json`
        prints."""
        arguments = ["explain", "--json", "--target", str(target)]
        arguments += _options(
            verify=verify, until=until, seed=seed, replications=replications
        )
        printed = await _run([*arguments, "--", source])
        return _document(printed.stdout, printed.warnings())

    _add_test(server, allow_changes)
    _add_fit(server, allow_changes)

    @server.tool(
        description="List the distribution families, or convert a family's "
        "parameters to its mean and standard deviation and back, as `desflow dist` "
        "does.",
        annotations=_READ_ONLY,
    )
    async def dist(
        family: Optional[str] = None,
        rate: Optional[float] = None,
        mean: Optional[float] = None,
        std: Optional[float] = None,
        low: Optional[float] = None,
        value: Optional[float] = None,
        high: Optional[float] = None,
        mode: Optional[float] = None,
        shape: Optional[float] = None,
        scale: Optional[float] = None,
        p: Optional[float] = None,
    ) -> str:
        """Returns what `desflow dist` prints."""
        arguments = ["dist"]
        arguments += _options(
            rate=rate,
            mean=mean,
            std=std,
            low=low,
            value=value,
            high=high,
            mode=mode,
            shape=shape,
            scale=scale,
            p=p,
        )
        return (await _run([*arguments, "--", *([family] if family else [])])).text()

    @server.tool(
        description="Return the blueprint JSON Schema, as `desflow schema` prints it.",
        annotations=_READ_ONLY,
    )
    async def schema() -> CallToolResult:
        """Returns the blueprint JSON Schema."""
        return _document((await _run(["schema"])).stdout)

    @server.tool(
        description="List the examples, with what each shows and the service it "
        "needs, as `desflow examples list` does.",
        annotations=_READ_ONLY,
    )
    async def list_examples() -> str:
        """Returns what `desflow examples list` prints."""
        return (await _run(["examples", "list"])).text()

    if allow_changes:
        _add_changes(server)
    return server


def _add_test(server: MCPServer, allow_changes: bool) -> None:
    """Adds `test`, with `fix` only when the server allows changes."""
    description = (
        "Run the tests of each blueprint, or of each Python file with a tests.yaml "
        "beside it, and report the statistics that differ, as `desflow test` does. "
        "Each test runs once, unpaced, with no ingress and no egress."
    )
    if not allow_changes:

        @server.tool(name="test", description=description, annotations=_READ_ONLY)
        async def read_test(
            files: List[str], variables: Optional[Dict[str, str]] = None
        ) -> str:
            """Returns what `desflow test` prints."""
            return (await _run(["test", *_options(var=variables), "--", *files])).text()

        return

    @server.tool(
        name="test",
        description=description + " With fix, write the statistics the runs gave "
        "into the expect values that differ, as --fix does.",
        annotations=_WRITES,
    )
    async def fixing_test(
        files: List[str],
        variables: Optional[Dict[str, str]] = None,
        fix: bool = False,
    ) -> str:
        """Returns what `desflow test` prints, after fixing with `fix`."""
        return (
            await _run(["test", *_options(fix=fix, var=variables), "--", *files])
        ).text()


def _add_fit(server: MCPServer, allow_changes: bool) -> None:
    """Adds `fit`, with `out` and `plot` only when the server allows changes."""
    description = (
        "Write a blueprint of one step of an event log, the activity, as `desflow fit` "
        "does: the distribution of its times, how often a case reaches it, and who does "
        "it. Returns the report and the blueprint. The deprecated column, in the place "
        "of activity, fits a column of a CSV file to the distribution families and "
        "ranks them. Needs the fit extra."
    )

    async def fit_command(
        file: str, activity: Optional[str], out: Optional[str] = None, **options: Any
    ) -> str:
        """Runs `desflow fit` with these options and returns what it prints, and the
        blueprint of an activity when no file is named for it."""
        arguments = ["fit", *_options(activity=activity, **options)]
        if activity is None or out is not None:
            arguments += _options(out=out, force=activity is not None)
            return (await _run([*arguments, "--", file])).text()
        with tempfile.TemporaryDirectory() as folder:
            written = Path(folder) / "fitted.yaml"
            printed = await _run([*arguments, "--out", str(written), "--", file])
            report = printed.text().replace(f"Wrote {written}", "").rstrip()
            return f"{report}\n\n{written.read_text(encoding='utf-8')}"

    if not allow_changes:

        @server.tool(name="fit", description=description, annotations=_READ_ONLY)
        async def read_fit(
            file: str,
            activity: Optional[str] = None,
            column: Optional[str] = None,
            unit: str = "s",
            candidates: Optional[str] = None,
            lower: Optional[float] = None,
            upper: Optional[float] = None,
            bins: Optional[int] = None,
            min_count: int = 20,
            tolerance: float = 0.25,
            drop_invalid: bool = False,
        ) -> str:
            """Returns what `desflow fit` prints, and the blueprint."""
            return await fit_command(
                file,
                activity,
                column=column,
                unit=unit,
                candidates=candidates,
                lower=lower,
                upper=upper,
                bins=bins,
                min_count=min_count,
                tolerance=tolerance,
                drop_invalid=drop_invalid,
            )

        return

    @server.tool(
        name="fit",
        description=description + " out writes the blueprint, or the best fit of a "
        "column, as YAML, in the place of a file that is there, and plot "
        "draws the fits as an image, as --out and --plot do.",
        annotations=_WRITES,
    )
    async def writing_fit(
        file: str,
        activity: Optional[str] = None,
        column: Optional[str] = None,
        unit: str = "s",
        candidates: Optional[str] = None,
        lower: Optional[float] = None,
        upper: Optional[float] = None,
        bins: Optional[int] = None,
        min_count: int = 20,
        tolerance: float = 0.25,
        drop_invalid: bool = False,
        out: Optional[str] = None,
        plot: Optional[str] = None,
    ) -> str:
        """Returns what `desflow fit` prints, after writing `out` and `plot`."""
        return await fit_command(
            file,
            activity,
            column=column,
            unit=unit,
            candidates=candidates,
            lower=lower,
            upper=upper,
            bins=bins,
            min_count=min_count,
            tolerance=tolerance,
            drop_invalid=drop_invalid,
            out=out,
            plot=plot,
        )


def _add_changes(server: MCPServer) -> None:
    """Adds the tools that run models with their sinks or write files."""

    @server.tool(
        description="Run a blueprint once, or its replications, as `desflow run "
        "--summary` does, and return the summary it writes: the statistics of the "
        "run, or the seeds, the summary and every replication's values. A run "
        "sends its records to the blueprint's sinks. measures, level and workers "
        "apply only with replications, and a call that gives them without "
        "replications is refused. variables fill ${NAME} as --var does.",
        annotations=_WRITES,
    )
    async def run(
        file: str,
        until: Optional[str] = None,
        seed: Optional[int] = None,
        drain: bool = False,
        replications: Optional[int] = None,
        level: Optional[float] = None,
        measures: Optional[List[str]] = None,
        workers: Optional[int] = None,
        variables: Optional[Dict[str, str]] = None,
    ) -> CallToolResult:
        """Runs the blueprint and returns the document `--summary` writes."""
        # Replications refuse a model with no end in the command
        ends = replications is not None or until is not None
        needs_end = None if ends else {"file": file, "variables": variables}
        arguments = ["run"]
        arguments += _options(
            until=until, seed=seed, drain=drain, replications=replications
        )
        # desflow run refuses --measure, --level and --workers without
        # --replications, and each is passed on only when given, so the tool refuses
        # them as the command does; with replications the command's defaults apply
        arguments += _options(level=level, workers=workers, measure=measures)
        arguments += _options(var=variables)
        with tempfile.TemporaryDirectory() as folder:
            summary = Path(folder) / "summary.json"
            command = [*arguments, "--summary", str(summary), "--", file]
            printed = await _run(command, needs_end)
            text = summary.read_text(encoding="utf-8")
            return _document(text, printed.warnings())

    @server.tool(
        description="Run an experiment file and write its artifacts and report.md, "
        "as `desflow experiment` does. output overrides the folder the file names.",
        annotations=_WRITES,
    )
    async def experiment(file: str, output: Optional[str] = None) -> str:
        """Returns what `desflow experiment` prints."""
        return (await _run(["experiment", *_options(output=output), "--", file])).text()

    @server.tool(
        description="Build an experiment's report.md again from the artifacts in "
        "its output folder, as `desflow report` does.",
        annotations=_WRITES,
    )
    async def report(folder: str) -> str:
        """Returns what `desflow report` prints."""
        return (await _run(["report", "--", folder])).text()

    @server.tool(
        description="Download an example into <dest>/<name>/<api>/ at the installed "
        "release, as `desflow examples get` does. force replaces files that are "
        "already there.",
        annotations=_WRITES,
    )
    async def get_example(
        name: str,
        api: Optional[str] = None,
        dest: str = ".",
        ref: Optional[str] = None,
        force: bool = False,
    ) -> str:
        """Returns what `desflow examples get` prints."""
        arguments = ["examples", "get"]
        arguments += _options(api=api, dest=dest, ref=ref, force=force)
        return (await _run([*arguments, "--", name])).text()
