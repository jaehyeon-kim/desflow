"""`desflow warmup`: suggests a warm-up through `desflow.analysis.warmup`."""

import functools
import logging
import secrets
from pathlib import Path
from typing import Annotated, Any, List, Optional

import typer

from desflow.cli._common import (
    fail,
    hold_warning,
    parse_until,
    parse_variables,
    quiet_builds,
    setup_logging,
)

# The examples --help prints after the options, as odctl's help does
_EPILOG = """
[bold underline]Examples:[/bold underline]\n
  [dim]# When does the mean wait settle?[/dim]\n
  $ [bold cyan]desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean[/bold cyan]\n\n
  [dim]# Draw the curve as well[/dim]\n
  $ [bold cyan]desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean --plot warmup.png[/bold cyan]
"""


def register(app: typer.Typer) -> None:
    """Adds the `warmup` command to the app.

    Args:
        app: The `desflow` Typer app.
    """
    app.command("warmup", rich_help_panel="Studies", epilog=_EPILOG)(_warmup)


# Each command is private: typer shows its docstring as the help text, so it
# carries no Args section
def _warmup(
    ctx: typer.Context,
    file: Annotated[
        Path,
        typer.Argument(
            help="The simulation: a YAML blueprint, or a builder or low-level Python file.",
            metavar="FILE",
            exists=True,
            dir_okay=False,
            readable=True,
        ),
    ],
    measure: Annotated[
        List[str],
        typer.Option(
            metavar="NAME",
            help="A statistic the study reports, such as tasks.pack.wait_mean; repeat it "
            "for more.",
        ),
    ],
    until: Annotated[
        Optional[str],
        typer.Option(
            metavar="TIME",
            help="The end of each run, in seconds or as a duration such as '40 h'. Take "
            "many times the warm-up you expect. Overrides run.until in the file.",
        ),
    ] = None,
    replications: Annotated[
        int,
        typer.Option(metavar="N", min=5, help="How many runs to average."),
    ] = 10,
    windows: Annotated[
        int,
        typer.Option(metavar="N", min=20, help="How many windows to cut a run into."),
    ] = 100,
    seed: Annotated[
        Optional[int],
        typer.Option(
            metavar="N",
            min=0,
            help="The random seed. Overrides simulation.random_seed in the file.",
        ),
    ] = None,
    workers: Annotated[
        int,
        typer.Option(metavar="N", min=1, help="Runs at once, each in its own process."),
    ] = 1,
    var: Annotated[
        Optional[List[str]],
        typer.Option(
            "--var",
            metavar="NAME=VALUE",
            help="Fill ${NAME} in the file, before the environment does. A Python file "
            "reads it with os.environ. Repeat it for more.",
        ),
    ] = None,
    plot: Annotated[
        Optional[Path],
        typer.Option(
            metavar="FILE",
            help="Draw the curve of each measure, as a PNG. Needs the fit extra.",
        ),
    ] = None,
) -> None:
    """Suggest a warm-up: the time from which each measure has settled.

    Runs FILE from empty with several seeds and averages each measure over equal windows.
    Exits 1 when a measure has not settled by half of the run.
    """
    from desflow.analysis.warmup import find_warmup
    from desflow.cli.check import error_place
    from desflow.loading import is_builder_file, load_context

    end = parse_until(until, ends=True)
    variables = parse_variables(var)
    setup_logging(logging.WARNING)
    hold_warning(ctx)
    # Each run builds the file again, with the same variables
    model: Any = functools.partial(
        load_context, file.parent, file.name, variables=variables
    )
    try:
        with quiet_builds():
            if seed is None:
                seed = model().random_seed
            if seed is None:
                seed = secrets.randbelow(2**32)
            found = find_warmup(
                model,
                measure,
                seed=seed,
                until=end,
                replications=replications,
                windows=windows,
                workers=workers,
            )
    except ValueError as exc:
        fail(str(exc))
    except (Exception, SystemExit) as exc:
        if not is_builder_file(file):
            raise
        # A Python file runs code of its own, so any error or exit is the file's
        fail(error_place(file, exc))
    typer.echo(found.text())
    typer.echo(f"Seed {seed}")
    if plot is not None:
        try:
            found.plot(plot)
        except (ImportError, OSError) as exc:
            fail(str(exc))
        typer.echo(f"Wrote {plot}")
    if found.warmup is None:
        raise typer.Exit(code=1)
