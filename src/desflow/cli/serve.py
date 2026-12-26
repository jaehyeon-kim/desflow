"""`desflow serve` runs the simulation server, `desflow worker` runs simulations for it
on this machine or another, and `desflow clean` deletes its old runs."""

import asyncio
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Annotated, Optional

import typer

from desflow.cli._common import fail, refuse, setup_logging
from desflow.utils import time_to_seconds

_NEEDS_EXTRA = (
    "desflow {} needs the server extra. Install it with pip install 'desflow[server]'"
)
# The examples --help prints after the options, as odctl's help does
_SERVE_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Serve on this machine only, with the login user and password[/dim]\n
  $ [bold cyan]desflow serve[/bold cyan]\n\n
  [dim]# Serve other machines, once DESFLOW_PASSWORD holds a password of your own[/dim]\n
  $ [bold cyan]desflow serve --host 0.0.0.0[/bold cyan]
"""
_WORKER_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Run simulations for the server whose settings the variables hold[/dim]\n
  $ [bold cyan]desflow worker[/bold cyan]
"""
_CLEAN_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# Show what would be deleted[/dim]\n
  $ [bold cyan]desflow clean --before 30d --dry-run[/bold cyan]\n\n
  [dim]# Delete the runs of one simulation without a question[/dim]\n
  $ [bold cyan]desflow clean --before 30d --simulation shop --yes[/bold cyan]
"""


def register(app: typer.Typer) -> None:
    """Adds the `serve`, `worker` and `clean` commands to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("serve", rich_help_panel="Server", epilog=_SERVE_EPILOG)(_serve)
    app.command("worker", rich_help_panel="Server", epilog=_WORKER_EPILOG)(_worker)
    app.command("clean", rich_help_panel="Server", epilog=_CLEAN_EPILOG)(_clean)


# Each command is private: typer shows its docstring as the help text, so it
# carries no Args section, and register() gives the command its name
def _serve(
    host: Annotated[
        str, typer.Option("--host", help="The address to listen on.")
    ] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port", help="The port to listen on.")] = 8090,
    new_secret_key: Annotated[
        bool,
        typer.Option(
            "--new-secret-key",
            help="Print a new key for DESFLOW_SECRET_KEYS, and stop.",
        ),
    ] = False,
) -> None:
    """Run the simulation server, with its pages and its REST API.

    Upload a simulation, then start, change, follow and stop its runs, or put it on a
    schedule. The server keeps its data in ~/.desflow, or in DESFLOW_WORK_DIR, and
    reads its other settings from DESFLOW_* environment variables. Needs the server
    extra.
    """
    try:
        from desflow.server.app import serve
        from desflow.server.config import DEFAULT_PASSWORD, read_settings
        from desflow.server.errors import ConfigError
        from desflow.server.kept_secrets import new_key
    except ImportError:
        fail(_NEEDS_EXTRA.format("serve"))
    if new_secret_key:
        typer.echo(new_key())
        return
    setup_logging(logging.INFO)
    try:
        settings = read_settings(os.environ, host, port)
        typer.echo(
            f"Starting desflow at http://{host}:{port}, with its API at /api/v1. "
            f"Ctrl+C stops it."
        )
        if settings.auth == "basic" and settings.password == DEFAULT_PASSWORD:
            typer.echo(
                f"The login is {settings.user} and {DEFAULT_PASSWORD}. "
                f"DESFLOW_USER and DESFLOW_PASSWORD change it."
            )
        serve(settings)
    except ConfigError as exc:
        fail(str(exc))


def _worker() -> None:
    """Run simulations for a desflow server, on this machine or another.

    The server only queues the runs when it is started with DESFLOW_EXECUTOR=postgres,
    and each worker takes as many of them as DESFLOW_MAX_RUNS allows. A worker needs the
    same DESFLOW_DATABASE_URL and DESFLOW_STORAGE_URI as the server, and the variables
    that the simulations read. Ctrl+C stops its runs and then the worker. Needs the
    server and postgres extras.
    """
    try:
        from desflow.server.config import read_settings
        from desflow.server.errors import ConfigError
        from desflow.server.worker import work
    except ImportError:
        fail(_NEEDS_EXTRA.format("worker"))
    setup_logging(logging.INFO)
    try:
        work(read_settings({**os.environ, "DESFLOW_EXECUTOR": "postgres"}))
    except ConfigError as exc:
        fail(str(exc))


def _clean(
    before: Annotated[
        str,
        typer.Option(
            "--before", help="Delete runs that ended longer ago than this, such as 30d."
        ),
    ],
    simulation: Annotated[
        Optional[str],
        typer.Option("--simulation", help="Delete runs of this simulation only."),
    ] = None,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Show what would be deleted, and stop.")
    ] = False,
    yes: Annotated[
        bool, typer.Option("--yes", help="Delete without asking first.")
    ] = False,
) -> None:
    """Delete old runs of the server, with their logs, telemetry and files.

    It shows how many runs of each simulation it would delete, then asks. Active runs
    stay, and so does everything a simulation wrote to its own sinks. It reads the
    settings desflow serve reads, and works while the server runs. Needs the server
    extra.
    """
    try:
        age = timedelta(seconds=time_to_seconds(before))
        limit = datetime.now(timezone.utc) - age
    except (ValueError, OverflowError) as exc:
        refuse(f"--before: {exc}")
    if age < timedelta(0):
        refuse("--before is a time such as 30d, not a negative one")
    try:
        from desflow.server.cleaning import delete_runs, find_old_runs
        from desflow.server.config import read_settings
        from desflow.server.errors import ConfigError
    except ImportError:
        fail(_NEEDS_EXTRA.format("clean"))
    try:
        settings = read_settings(os.environ)
        found = asyncio.run(find_old_runs(settings, limit, simulation))
    except ConfigError as exc:
        fail(str(exc))
    if not found:
        typer.echo(f"No run ended more than {before} ago.")
        return
    for name, old in sorted(found.items()):
        size = old.size / 1_000_000
        typer.echo(f"{name}: {_runs(len(old.runs))}, {size:.1f} MB")
    run_ids = [run_id for old in found.values() for run_id in old.runs]
    if dry_run:
        typer.echo("Nothing was deleted.")
        return
    if not yes:
        typer.confirm(f"Delete {_runs(len(run_ids))}?", abort=True)
    asyncio.run(delete_runs(settings, run_ids))
    typer.echo(f"Deleted {_runs(len(run_ids))}.")


def _runs(count: int) -> str:
    return f"{count} run" if count == 1 else f"{count} runs"
