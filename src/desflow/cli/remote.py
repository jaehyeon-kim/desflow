"""`desflow remote`: uses a running desflow server from a terminal or a script, over its
REST API."""

import json
import sys
from pathlib import Path
from typing import Annotated, Any, Dict, List, Optional

import typer

from desflow.cli._client import (
    Client,
    moment,
    quoted,
    read_model,
    read_values,
    show_json,
    show_table,
    shown,
)
from desflow.cli._common import fail, parse_until, refuse

ENDED = ("finished", "failed", "stopped", "cancelled", "lost")
_LOOK_EVERY = 0.5
# How long an upload is waited for, in seconds
_LONGEST_READ = 600.0

_remote_app = typer.Typer(
    help="Use a running desflow server: upload simulations, run them, change them.",
    no_args_is_help=True,
)
_sim_app = typer.Typer(help="List, show, upload or delete simulations.")
_run_app = typer.Typer(help="Start, list, follow, change or stop runs.")
_schedule_app = typer.Typer(help="List, show, add, change or delete schedules.")
_secret_app = typer.Typer(help="List, save or delete secrets.")
_evaluation_app = typer.Typer(help="List, show or start evaluations of an AI agent.")

Url = Annotated[
    Optional[str],
    typer.Option(
        "--url",
        help="The address of the server. By default DESFLOW_URL, or "
        "http://127.0.0.1:8090.",
    ),
]
AsJson = Annotated[
    bool, typer.Option("--json", help="Print the answer of the API unchanged.")
]
Sim = Annotated[str, typer.Argument(help="The simulation.")]
RunId = Annotated[str, typer.Argument(help="The id of the run.")]
ScheduleId = Annotated[int, typer.Argument(help="The number of the schedule.")]
Version = Annotated[
    Optional[str],
    typer.Option("--version", help="A version, in place of the current one."),
]
Values = Annotated[
    Optional[List[str]],
    typer.Option(
        "--set",
        metavar="PATH=VALUE",
        help="A start value by its registry path. Repeat it for more.",
    ),
]
Until = Annotated[
    Optional[str],
    typer.Option("--until", help="When arrivals stop: seconds, or a time such as 8h."),
]
Factor = Annotated[
    Optional[float],
    typer.Option(
        "--factor",
        help="The real seconds of one simulated second; 0 is as fast as it can.",
    ),
]
Seed = Annotated[Optional[int], typer.Option("--seed", help="The random seed.")]
Start = Annotated[
    Optional[str],
    typer.Option(
        "--logical-start-time",
        help="The date and time at which the simulated clock starts.",
    ),
]
GoLive = Annotated[
    Optional[str],
    typer.Option(
        "--go-live-at", help="When a run that catches up goes on in real time."
    ),
]
Reason = Annotated[
    Optional[str], typer.Option("--reason", help="Why, for the history of the run.")
]
Yes = Annotated[bool, typer.Option("--yes", help="Delete without asking first.")]
Limit = Annotated[int, typer.Option("--limit", min=1, help="How many at most.")]
OfSim = Annotated[
    Optional[str], typer.Option("--sim", help="Only those of this simulation.")
]


_ONE_FORM = "--csv and --json are two forms; give one of them"


def _examples(*pairs: "tuple[str, str]") -> str:
    """The examples --help prints after the options."""
    lines = [
        f"  [dim]# {what}[/dim]\n\n  $ [bold cyan]desflow remote {command}[/bold cyan]"
        for what, command in pairs
    ]
    head = "\n[bold underline]Examples:[/bold underline]\n\n"
    return head + "\n\n\n".join(lines) + "\n"


def register(app: typer.Typer) -> None:
    """Adds the `remote` command and its sub-commands to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.add_typer(
        _remote_app,
        name="remote",
        rich_help_panel="Server",
        epilog=_examples(
            ("Upload the folder shop as a simulation", "sim push shop"),
            ("Run it, and wait for the end", "run start shop --until 8h --wait"),
            ("Use another server", "sim list --url https://desflow.example.com"),
        ),
    )


# Each command is private: typer shows its docstring as the help text, so it carries no
# Args section
@_remote_app.command("status", epilog=_examples(("Is the server well?", "status")))
def _status(url: Url = None, as_json: AsJson = False) -> None:
    """Show whether the server works, and how many runs it has."""
    client = Client(url)
    found = client("GET", "/health", accepts=503)
    if as_json:
        show_json(found)
    if "db" not in found:
        if not as_json:
            typer.echo(f"{client.url}: {found['status']}")
        fail("the server refuses the login; set DESFLOW_USER and DESFLOW_PASSWORD")
    if not as_json:
        typer.echo(f"Server       {client.url}")
        typer.echo(f"Database     {found['db']}")
        typer.echo(f"Storage      {found['storage']}")
        typer.echo(f"Scheduler    {found['scheduler']['status']}")
        if found["workers"] is not None:
            typer.echo(f"Workers      {found['workers']}")
        runs = f"{found['active_runs']} active of at most {found['max_runs']}"
        typer.echo(f"Runs         {runs}, {found['queued_runs']} queued")
    if not found["db"] == found["storage"] == found["scheduler"]["status"] == "ok":
        raise typer.Exit(1)


@_sim_app.command("list", epilog=_examples(("What is on the server?", "sim list")))
def _sim_list(
    deleted: Annotated[
        bool, typer.Option("--deleted", help="Also those that were deleted.")
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """List the simulations, and the folders of the storage that are none."""
    found = Client(url)("GET", "/sims", include_deleted=str(deleted).lower())
    if as_json:
        return show_json(found)
    rows = []
    for one in found["sims"]:
        last = one["recent_runs"][0] if one["recent_runs"] else None
        rows.append(
            {
                "SIMULATION": one["name"],
                "VERSION": one["version_number"],
                "READ": "deleted" if one["deleted_at"] else one["parse_status"],
                "LAST RUN": last and f"{last['number']} {last['status']}",
                "NEXT DUE": moment(one["next_run_at"]),
            }
        )
    show_table(rows, "There is no simulation.")
    for one in found["rejected"]:
        typer.echo(f"Not used: {one['folder']}: {one['error']}", err=True)


@_sim_app.command(
    "show",
    epilog=_examples(
        ("Its parameters with their values", "sim show shop"),
        ("What the queueing formulas say about it", "sim show shop --graph"),
        ("Its blueprint", "sim show shop --file main.yaml"),
    ),
)
def _sim_show(
    name: Sim,
    graph: Annotated[
        bool, typer.Option("--graph", help="Its graph with the estimates instead.")
    ] = False,
    file: Annotated[
        Optional[str], typer.Option("--file", help="The text of this file instead.")
    ] = None,
    version: Version = None,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Show a simulation: its files, how it runs and its parameters."""
    if graph and file is not None:
        refuse("--graph and --file show two things; give one of them")
    client, path = Client(url), f"/sims/{quoted(name)}"
    if file is not None:
        text = client(
            "GET", f"{path}/files/{quoted(file)}", as_text=True, version=version
        )
        if as_json:
            return show_json(text)
        return typer.echo(text, nl=not text.endswith("\n"))
    found = client("GET", f"{path}/graph" if graph else path, version=version)
    if as_json:
        return show_json(found)
    if graph:
        return typer.echo(found["summary"])
    typer.echo(f"{name}, version {found['version_number']} ({found['version']})")
    if found["pattern"]:
        typer.echo(found["pattern"]["description"])
    typer.echo(f"Files   {', '.join(found['files'])}")
    typer.echo(f"Until   {shown(found['until'])}")
    typer.echo(f"Factor  {shown(found['factor'])}")
    if found["parse_status"] != "ok":
        fail(found["parse_error"] or "the version is still being read")
    typer.echo("")
    _show_parameters(found["registry_paths"])


def _show_parameters(paths: List[Dict[str, Any]]) -> None:
    rows = [
        {"PARAMETER": one["path"], "VALUE": one["value"], "UNIT": one["unit"]}
        for one in paths
    ]
    show_table(rows, "It has no parameter.")


@_sim_app.command(
    "push",
    epilog=_examples(
        ("Upload the folder shop as the simulation shop", "sim push shop"),
        ("Upload one file under another name", "sim push model.yaml --name shop"),
    ),
)
def _sim_push(
    folder: Annotated[
        Path,
        typer.Argument(
            help="The folder with main.yaml or main.py, or a single YAML or Python file."
        ),
    ],
    name: Annotated[
        Optional[str],
        typer.Option(
            "--name", help="The simulation. By default the name of the folder or file."
        ),
    ] = None,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Upload a simulation, and wait until the server has read it.

    It replaces every file of a simulation that is there already. Files whose names start
    with a dot are left out.
    """
    files = read_model(folder)
    if name is None:
        whole = folder.resolve()
        name = whole.stem if folder.is_file() else whole.name
    client, path = Client(url), f"/sims/{quoted(name)}"
    made = client("PUT", path, files=files)
    found = client.wait(
        path,
        lambda found: found["parse_status"] != "pending",
        _LOOK_EVERY,
        _LONGEST_READ,
        version=made["version"],
    )
    if as_json:
        show_json(found)
    else:
        typer.echo(f"{name}: version {made['version_number']} ({made['version']})")
    if found["parse_status"] == "pending":
        fail(
            "the server has not read the version in 10 minutes; its log says why, and "
            f"`desflow remote sim show {name}` shows when it has"
        )
    if found["parse_status"] != "ok":
        fail(f"the version cannot run: {found['parse_error']}")


@_sim_app.command(
    "delete", epilog=_examples(("Delete a simulation", "sim delete shop"))
)
def _sim_delete(name: Sim, yes: Yes = False, url: Url = None) -> None:
    """Delete a simulation and turn its schedules off. Its runs stay."""
    client = Client(url)
    if not yes:
        typer.confirm(f"Delete the simulation {name} from {client.url}?", abort=True)
    client("DELETE", f"/sims/{quoted(name)}")
    typer.echo(f"Deleted {name}.")


@_run_app.command(
    "start",
    epilog=_examples(
        (
            "Start a run of 8 hours, and wait for its end",
            "run start shop --until 8h --wait",
        ),
        (
            "Start it with another value",
            "run start shop --set Shop.resources.packers.current_cap=3",
        ),
    ),
)
def _run_start(
    name: Sim,
    values: Values = None,
    until: Until = None,
    factor: Factor = None,
    seed: Seed = None,
    logical_start_time: Start = None,
    go_live_at: GoLive = None,
    version: Version = None,
    reason: Reason = None,
    request_key: Annotated[
        Optional[str],
        typer.Option(
            "--request-key",
            help="A key of your own. A second command with it starts no second run.",
        ),
    ] = None,
    wait: Annotated[
        bool,
        typer.Option(
            "--wait",
            help="Wait for the end of the run. The exit code is 1 unless it finished.",
        ),
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Start a run of a simulation, and print its id."""
    client = Client(url)
    body = _given(
        simulation=name,
        version=version,
        params=read_values(values),
        until=parse_until(until, ends=True),
        factor=factor,
        seed=seed,
        logical_start_time=logical_start_time,
        go_live_at=go_live_at,
        reason=reason,
        request_key=request_key,
    )
    run = client("POST", "/runs", body)
    if not wait:
        show_json(run) if as_json else typer.echo(run["run_id"])
        return
    path = f"/runs/{run['run_id']}"
    if not as_json:
        typer.echo(run["run_id"])
    found = client.wait(path, lambda found: found["status"] in ENDED, _LOOK_EVERY)
    if as_json:
        show_json(found)
    else:
        typer.echo(f"{found['status']} at {shown(found['sim_ts'])} s")
    if found["status"] != "finished":
        fail(found["error"] or f"the run ended as {found['status']}")


def _given(**values: Any) -> Dict[str, Any]:
    return {name: value for name, value in values.items() if value is not None}


@_run_app.command(
    "list",
    epilog=_examples(
        ("The runs that have not ended", "run list --status active"),
        ("The last runs of one simulation", "run list --sim shop --limit 5"),
    ),
)
def _run_list(
    sim: OfSim = None,
    status: Annotated[
        Optional[str],
        typer.Option(
            "--status",
            help="Only those with this status, or one of several with commas. active is "
            "every one that has not ended.",
        ),
    ] = None,
    limit: Limit = 20,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """List runs, newest first."""
    found = Client(url)("GET", "/runs", simulation=sim, status=status, limit=limit)
    if as_json:
        return show_json(found)
    rows = [
        {
            "RUN": one["run_id"],
            "SIMULATION": f"{one['simulation']} {one['number']}",
            "STATUS": one["status"],
            "CLOCK": one["sim_ts"],
            "STARTED BY": one["schedule_name"] or one["actor"] or one["started_by"],
            "CREATED": moment(one["created_at"]),
        }
        for one in found
    ]
    show_table(rows, "There is no run.")


@_run_app.command(
    "show",
    epilog=_examples(
        ("How a run goes", "run show <run>"),
        ("Every change of its parameters", "run show <run> --changes"),
        ("When each entity came and left", "run show <run> --movements"),
    ),
)
def _run_show(
    run: RunId,
    changes: Annotated[
        bool, typer.Option("--changes", help="The changes of its parameters instead.")
    ] = False,
    graph: Annotated[
        bool, typer.Option("--graph", help="Each part with its readings instead.")
    ] = False,
    movements: Annotated[
        bool,
        typer.Option("--movements", help="The way of each entity, after the end."),
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Show a run: how it was started, how it goes and the values it has now."""
    if changes + graph + movements > 1:
        refuse("--changes, --graph and --movements show other things; give one of them")
    part = "/changes" if changes else "/graph" if graph else ""
    part = "/movements" if movements else part
    found = Client(url)("GET", f"/runs/{quoted(run)}{part}")
    if as_json:
        return show_json(found)
    if changes:
        rows = [
            {
                "CLOCK": one["sim_ts"],
                "PARAMETER": one["path"] + (f"[{one['key']}]" if one["key"] else ""),
                "OLD": one["old_value"],
                "NEW": "removed" if one["removed"] else one["new_value"],
                "BY": one["actor"] or one["source"],
                "REASON": one["reason"],
            }
            for one in found
        ]
        return show_table(rows, "The run had no change.")
    if graph:
        return _show_graph(found)
    if movements:
        return _show_movements(found)
    typer.echo(f"{found['simulation']}, run {found['number']}: {found['status']}")
    typer.echo(f"Clock    {shown(found['sim_ts'])} s of {shown(found['until'])} s")
    typer.echo(f"Created  {moment(found['created_at'])}")
    typer.echo(f"Started  {shown(moment(found['started_at']))}")
    typer.echo(f"Ended    {shown(moment(found['ended_at']))}")
    if found["busiest"]:
        busiest = found["busiest"]
        use = f"{shown(busiest['utilization'])}% in use"
        waiting = f"{shown(busiest['queue_length'])} waiting"
        typer.echo(f"Busiest  {busiest['name']}, {use}, {waiting}")
    values = found["live"]["values"] if found["live"] else found["params"]
    if values:
        typer.echo("")
        rows = [{"PARAMETER": path, "VALUE": value} for path, value in values.items()]
        show_table(rows, "")
    if found["error"]:
        typer.echo(f"\n{found['error']}")


def _show_movements(found: Dict[str, Any]) -> None:
    rows = [
        {
            "ENTITY": one["key"],
            "CAME": one["start"],
            "LEFT": one["end"],
            "STATUS": one["status"],
            "TASKS": " > ".join(step["task"] for step in one["steps"]),
        }
        for one in found["entities"]
    ]
    show_table(rows, "The run has no record of its entities.")
    if not found["complete"]:
        typer.echo(f"The record of this long run ends at {shown(found['end'])} s.")


def _show_graph(found: Dict[str, Any]) -> None:
    for number in found["numbers"]:
        value = f"{shown(number['value'])} {number['unit']}".rstrip()
        typer.echo(f"{number['label']}: {value}")
    rows = [
        {
            "PART": node["label"],
            "KIND": node["kind"],
            "STATE": node["state"],
            "READING": reading["label"],
            "VALUE": reading["value"],
            "UNIT": reading["unit"],
        }
        for node in found["nodes"]
        for reading in node["readings"]
    ]
    typer.echo("")
    show_table(rows, "The run has no reading yet.")


@_run_app.command(
    "set",
    epilog=_examples(
        (
            "Open a third station while the run goes",
            "run set <run> Shop.resources.packers.current_cap=3 --reason 'Busy hour'",
        )
    ),
)
def _run_set(
    run: RunId,
    values: Annotated[
        List[str],
        typer.Argument(metavar="PATH=VALUE...", help="The new values, read as YAML."),
    ],
    reason: Reason = None,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Change parameters of a run while it runs."""
    body = _given(params=read_values(values, "PATH=VALUE"), reason=reason)
    found = Client(url)("PATCH", f"/runs/{quoted(run)}/params", body)
    if as_json:
        show_json(found)
    else:
        for path, one in found["applied"].items():
            old, new = shown(one["old"]), shown(one["new"])
            typer.echo(f"{path}: {old} to {new} at {shown(one['sim_ts'])} s")
        for path in found["pending"]:
            typer.echo(f"{path}: the run has not answered yet")
    if found["rejected"]:
        fail("; ".join(f"{path}: {why}" for path, why in found["rejected"].items()))


@_run_app.command("stop", epilog=_examples(("Stop a run", "run stop <run>")))
def _run_stop(run: RunId, url: Url = None, as_json: AsJson = False) -> None:
    """Stop a run once its sinks have written their records, or cancel a queued one."""
    found = Client(url)("POST", f"/runs/{quoted(run)}/stop")
    show_json(found) if as_json else typer.echo(found["status"])


@_run_app.command(
    "log", epilog=_examples(("The last lines it printed", "run log <run> --tail 50"))
)
def _run_log(
    run: RunId,
    tail: Annotated[
        int, typer.Option("--tail", min=1, help="How many lines at most.")
    ] = 200,
    url: Url = None,
) -> None:
    """Print the last lines of what a run printed and logged."""
    text = Client(url)("GET", f"/runs/{quoted(run)}/log", as_text=True, tail=tail)
    if text:
        typer.echo(text, nl=not text.endswith("\n"))


@_run_app.command(
    "records",
    epilog=_examples(
        ("Follow the events of a run", "run records <run> --types event --follow"),
        ("The newest records as CSV", "run records <run> --csv"),
    ),
)
def _run_records(
    run: RunId,
    types: Annotated[
        Optional[str],
        typer.Option(
            "--types",
            help="Which records, with commas: event, telemetry, label. With --follow "
            "also change and status.",
        ),
    ] = None,
    limit: Limit = 100,
    csv: Annotated[bool, typer.Option("--csv", help="Print them as CSV.")] = False,
    follow: Annotated[
        bool,
        typer.Option("--follow", help="Print each record as it comes, until the end."),
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Print the newest records of a run, one JSON object for each line.

    The server keeps a sample of them. The sinks of the simulation have them all.
    """
    if csv and as_json:
        refuse(_ONE_FORM)
    client, path = Client(url), f"/runs/{quoted(run)}"
    if follow:
        if csv:
            refuse("--follow prints JSON lines; leave out --csv")
        for kind, data in client.events(f"{path}/stream", types=types):
            _show_record(kind, json.loads(data))
        # A server that ends also ends the stream, and a program would take that for
        # the end of the run
        if client("GET", path)["status"] not in ENDED:
            refuse(f"{client.url} ended the stream before the run ended")
        return
    form = "csv" if csv else "json"
    found = client(
        *("GET", f"{path}/records"),
        as_text=csv,
        types=types,
        limit=limit,
        format=form,
    )
    if csv:
        return typer.echo(found, nl=False)
    if as_json:
        return show_json(found)
    for one in found:
        _show_record(one["type"], one["data"])


def _show_record(kind: str, data: Any) -> None:
    typer.echo(json.dumps({"type": kind, **data}, ensure_ascii=False))
    # A program that reads the lines gets each one at once
    sys.stdout.flush()


@_run_app.command(
    "telemetry",
    epilog=_examples(
        ("The last value of every reading", "run telemetry <run>"),
        (
            "One reading over the run as CSV",
            "run telemetry <run> --path Shop.stats.tasks.pack.wait_mean --csv",
        ),
    ),
)
def _run_telemetry(
    run: RunId,
    paths: Annotated[
        Optional[List[str]],
        typer.Option("--path", help="Only this reading. Repeat it for more."),
    ] = None,
    csv: Annotated[
        bool, typer.Option("--csv", help="Print every point as CSV.")
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Show the readings of a run, during it and after it."""
    if csv and as_json:
        refuse(_ONE_FORM)
    form = "csv" if csv else "json"
    path = f"/runs/{quoted(run)}/telemetry"
    found = Client(url)("GET", path, as_text=csv, path_id=paths or None, format=form)
    if csv:
        return typer.echo(found, nl=False)
    if as_json:
        return show_json(found)
    rows = [
        {
            "READING": name,
            "LAST": series["points"][-1][1],
            "UNIT": series["unit"],
            "MEANING": series["label"],
        }
        for name, series in found["series"].items()
        if series["points"]
    ]
    show_table(rows, "The run has no reading.")


Cron = Annotated[
    Optional[str],
    typer.Option("--cron", help="The times as a cron expression, such as '0 6 * * *'."),
]
Zone = Annotated[
    Optional[str], typer.Option("--timezone", help="The time zone of the cron times.")
]
Overlap = Annotated[
    Optional[str],
    typer.Option(
        "--overlap",
        help="When the last run is still active: skip, allow or replace.",
    ),
]
Catchup = Annotated[
    Optional[str],
    typer.Option(
        "--catchup",
        help="The runs that were due while the server was off: none, latest or all.",
    ),
]
MaxCatchup = Annotated[
    Optional[int],
    typer.Option("--max-catchup", help="How many of them at most with all."),
]
_SCHEDULE = "/schedules/{}"


def _show_schedules(found: List[Dict[str, Any]]) -> None:
    rows = [
        {
            "ID": one["schedule_id"],
            "NAME": one["name"],
            "SIMULATION": one["simulation"],
            "CRON": one["cron"],
            "ZONE": one["timezone"],
            "NEXT DUE": moment(one["next_run_at"]) if one["enabled"] else "off",
            "LAST RUN": one["last_run"] and one["last_run"]["status"],
        }
        for one in found
    ]
    show_table(rows, "There is no schedule.")


@_schedule_app.command("list", epilog=_examples(("All of them", "schedule list")))
def _schedule_list(url: Url = None, as_json: AsJson = False) -> None:
    """List the schedules."""
    found = Client(url)("GET", "/schedules")
    show_json(found) if as_json else _show_schedules(found)


@_schedule_app.command("show", epilog=_examples(("Every field", "schedule show 1")))
def _schedule_show(
    schedule: ScheduleId, url: Url = None, as_json: AsJson = False
) -> None:
    """Show every field of a schedule."""
    found = Client(url)("GET", _SCHEDULE.format(schedule))
    if as_json:
        return show_json(found)
    rows = [{"FIELD": name, "VALUE": value} for name, value in found.items()]
    show_table(rows, "")


@_schedule_app.command(
    "create",
    epilog=_examples(
        (
            "Run shop every morning at 6",
            "schedule create morning shop '0 6 * * *' --timezone Australia/Sydney",
        )
    ),
)
def _schedule_create(
    name: Annotated[str, typer.Argument(help="The name of the schedule.")],
    sim: Sim,
    cron: Annotated[
        str, typer.Argument(help="The times as a cron expression, such as '0 6 * * *'.")
    ],
    zone: Zone = None,
    values: Values = None,
    until: Until = None,
    factor: Factor = None,
    seed: Seed = None,
    logical_start_time: Start = None,
    go_live_at: GoLive = None,
    version: Version = None,
    overlap: Overlap = None,
    catchup: Catchup = None,
    max_catchup: MaxCatchup = None,
    disabled: Annotated[
        bool, typer.Option("--disabled", help="Add it without starting any run.")
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Add a schedule, which starts a run at each time of its cron expression."""
    body = _given(
        name=name,
        simulation=sim,
        cron=cron,
        timezone=zone,
        params=read_values(values),
        until=parse_until(until, ends=True),
        factor=factor,
        seed=seed,
        logical_start_time=logical_start_time,
        go_live_at=go_live_at,
        version=version,
        overlap=overlap,
        catchup=catchup,
        max_catchup=max_catchup,
        enabled=not disabled,
    )
    found = Client(url)("POST", "/schedules", body)
    show_json(found) if as_json else _show_schedules([found])


@_schedule_app.command(
    "change",
    epilog=_examples(
        ("Turn a schedule off", "schedule change 1 --off"),
        ("Give it another time", "schedule change 1 --cron '0 7 * * *'"),
    ),
)
def _schedule_change(
    schedule: ScheduleId,
    name: Annotated[
        Optional[str], typer.Option("--name", help="Another name for it.")
    ] = None,
    sim: Annotated[
        Optional[str], typer.Option("--sim", help="Another simulation to run.")
    ] = None,
    cron: Cron = None,
    zone: Zone = None,
    values: Values = None,
    until: Until = None,
    factor: Factor = None,
    seed: Seed = None,
    logical_start_time: Start = None,
    go_live_at: GoLive = None,
    version: Version = None,
    overlap: Overlap = None,
    catchup: Catchup = None,
    max_catchup: MaxCatchup = None,
    enabled: Annotated[
        Optional[bool], typer.Option("--on/--off", help="Turn it on or off.")
    ] = None,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Change the given fields of a schedule. The others stay, but --set replaces every
    start value it has."""
    body = _given(
        name=name,
        simulation=sim,
        cron=cron,
        timezone=zone,
        params=read_values(values) if values else None,
        until=parse_until(until, ends=True),
        factor=factor,
        seed=seed,
        logical_start_time=logical_start_time,
        go_live_at=go_live_at,
        version=version,
        overlap=overlap,
        catchup=catchup,
        max_catchup=max_catchup,
        enabled=enabled,
    )
    if not body:
        refuse("give at least one field to change")
    found = Client(url)("PATCH", _SCHEDULE.format(schedule), body)
    show_json(found) if as_json else _show_schedules([found])


@_schedule_app.command("delete", epilog=_examples(("Delete one", "schedule delete 1")))
def _schedule_delete(schedule: ScheduleId, yes: Yes = False, url: Url = None) -> None:
    """Delete a schedule and cancel its queued runs. Its active runs go on."""
    client = Client(url)
    if not yes:
        typer.confirm(f"Delete schedule {schedule} from {client.url}?", abort=True)
    client("DELETE", _SCHEDULE.format(schedule))
    typer.echo(f"Deleted schedule {schedule}.")


@_secret_app.command("list", epilog=_examples(("Their names", "secret list")))
def _secret_list(url: Url = None, as_json: AsJson = False) -> None:
    """List the secrets. The server never gives their values back."""
    found = Client(url)("GET", "/secrets")
    if as_json:
        return show_json(found)
    rows = [
        {
            "SECRET": one["name"],
            "SIMULATIONS": ", ".join(one["simulations"]),
            "CHANGED": moment(one["updated_at"]),
            "BY": one["updated_by"],
        }
        for one in found["secrets"]
    ]
    show_table(rows, "There is no secret.")


@_secret_app.command(
    "set",
    epilog=_examples(
        ("Type the value, which is not shown", "secret set DB_PASSWORD --sim shop"),
        ("Read it from a file", "secret set DB_PASSWORD --sim shop < password.txt"),
    ),
)
def _secret_set(
    name: Annotated[
        str, typer.Argument(help="The environment variable that a run reads it from.")
    ],
    sims: Annotated[
        List[str],
        typer.Option("--sim", help="A simulation that gets it. Repeat it for more."),
    ],
    keep: Annotated[
        bool,
        typer.Option("--keep", help="Keep its value, and change its simulations only."),
    ] = False,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Save a secret. It asks for the value, or reads it from standard input.

    The value is no option, because other programs can read a command line.
    """
    client = Client(url)
    value = None
    if not keep:
        if sys.stdin.isatty():
            value = typer.prompt("Value", hide_input=True)
        else:
            value = sys.stdin.read().removesuffix("\n").removesuffix("\r")
        if not value:
            refuse("the value is empty")
    body = _given(value=value, simulations=sims)
    found = client("PUT", f"/secrets/{quoted(name)}", body)
    if as_json:
        return show_json(found)
    typer.echo(f"Saved {name} for {', '.join(found['simulations'])}.")
    if not found["hidden"]:
        typer.echo("It is too short to be hidden in the logs of a run.", err=True)


@_secret_app.command(
    "delete", epilog=_examples(("Delete one", "secret delete DB_PASSWORD"))
)
def _secret_delete(
    name: Annotated[str, typer.Argument(help="The secret.")],
    yes: Yes = False,
    url: Url = None,
) -> None:
    """Delete a secret. A run that is active keeps the value it started with."""
    client = Client(url)
    if not yes:
        typer.confirm(f"Delete the secret {name} from {client.url}?", abort=True)
    client("DELETE", f"/secrets/{quoted(name)}")
    typer.echo(f"Deleted {name}.")


@_evaluation_app.command(
    "list", epilog=_examples(("With their scores", "evaluation list --sim shop"))
)
def _evaluation_list(
    sim: OfSim = None, limit: Limit = 20, url: Url = None, as_json: AsJson = False
) -> None:
    """List the evaluations, newest first."""
    found = Client(url)("GET", "/evaluations", simulation=sim, limit=limit)
    if as_json:
        return show_json(found)
    rows = [
        {
            "EVALUATION": one["evaluation_id"],
            "SIMULATION": one["simulation"],
            "STATUS": one["status"],
            "FAULT": one["fault"],
            "ANSWER": one["answer"] and one["answer"]["fault"],
            "SCORE": one["score"],
            "CREATED": moment(one["created_at"]),
        }
        for one in found
    ]
    show_table(rows, "There is no evaluation.")


@_evaluation_app.command(
    "show", epilog=_examples(("Its parts and calls", "evaluation show <evaluation>"))
)
def _evaluation_show(
    evaluation: Annotated[str, typer.Argument(help="The id of the evaluation.")],
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Show an evaluation: the fault, the answer, the score and every call."""
    found = Client(url)("GET", f"/evaluations/{quoted(evaluation)}")
    if as_json:
        return show_json(found)
    calls = found.pop("history")
    rows = [{"FIELD": name, "VALUE": value} for name, value in found.items()]
    show_table(rows, "")
    typer.echo("")
    rows = [
        {
            "CALLED": moment(one["called_at"]),
            "TOOL": one["tool"],
            "ARGUMENTS": one["arguments"],
            "REFUSED": one["refused"],
        }
        for one in calls
    ]
    show_table(rows, "The agent has made no call.")


@_evaluation_app.command(
    "start", epilog=_examples(("Plant a fault for an agent", "evaluation start shop"))
)
def _evaluation_start(
    sim: Sim,
    seed: Seed = None,
    version: Version = None,
    reason: Reason = None,
    url: Url = None,
    as_json: AsJson = False,
) -> None:
    """Start an evaluation, and print the address and the token for the agent. The token
    is not shown again."""
    client = Client(url)
    body = _given(simulation=sim, seed=seed, version=version, reason=reason)
    found = client("POST", "/evaluations", body)
    if as_json:
        return show_json(found)
    typer.echo(f"Evaluation  {found['evaluation_id']}")
    typer.echo(f"Seed        {found['seed']}")
    typer.echo(f"Address     {client.url}{found['path']}")
    typer.echo(f"Token       {found['token']}")
    if found["warning"]:
        typer.echo(found["warning"], err=True)


for _group, _name, _example in (
    (_sim_app, "sim", ("Upload the folder shop", "sim push shop")),
    (_run_app, "run", ("Run it, and wait for the end", "run start shop --wait")),
    (_schedule_app, "schedule", ("Every schedule", "schedule list")),
    (_secret_app, "secret", ("The names of the secrets", "secret list")),
    (_evaluation_app, "evaluation", ("Every evaluation", "evaluation list")),
):
    _remote_app.add_typer(
        _group, name=_name, no_args_is_help=True, epilog=_examples(_example)
    )
