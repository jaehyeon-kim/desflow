"""The parts more than one page uses."""

import contextlib
import json
import logging
from datetime import datetime
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence

from nicegui import events, ui
from pydantic import ValidationError

from desflow.server import schemas, services
from desflow.server.errors import Invalid, ServerError, problems
from desflow.server.ui.layout import Pages

logger = logging.getLogger(__name__)

# Of a version, a run and a resource's queueing estimate
STATUS_COLORS = {
    "ok": "positive",
    "pending": "grey",
    "error": "negative",
    "queued": "grey",
    "starting": "info",
    "running": "primary",
    "stopping": "warning",
    "finished": "positive",
    "stopped": "grey",
    "cancelled": "grey",
    "failed": "negative",
    "lost": "negative",
    "OK": "positive",
    "CONGESTED": "warning",
    "UNSTABLE": "negative",
}


@contextlib.contextmanager
def told() -> Iterator[None]:
    """Shows the reason when the server refuses or cannot do what the block asks."""
    try:
        yield
        return
    except ServerError as exc:
        reason = str(exc)
    except ValidationError as exc:
        reason = problems(exc)
    except Exception as exc:
        logger.exception("A page could not do what was asked")
        reason = f"The server could not do this: {exc or type(exc).__name__}"
    ui.notify(reason, type="negative", multi_line=True, close_button=True)


def when(moment: Optional[datetime]) -> str:
    """A time as the pages show it, in UTC.

    Args:
        moment: The time, or None.
    """
    return "" if moment is None else f"{moment:%Y-%m-%d %H:%M:%S}"


def seconds(value: Optional[float]) -> str:
    """A number of seconds as the pages show it.

    Args:
        value: The seconds, or None.
    """
    return "" if value is None else f"{value:,.1f} s"


def reached(sim_ts: Optional[float], until: Optional[float]) -> str:
    """How far a run is, in simulation time.

    Args:
        sim_ts: Its simulation clock, or None.
        until: Where it ends, or None.
    """
    if sim_ts is None:
        return ""
    end = "no end" if until is None else seconds(until)
    return f"{seconds(sim_ts)} of {end}"


def table_columns(titles: Mapping[str, str]) -> List[Dict[str, Any]]:
    """The columns of a table, as NiceGUI takes them.

    Args:
        titles: The title of each column, by the key of its value in a row.
    """
    return [
        {"name": name, "label": title, "field": name, "align": "left"}
        for name, title in titles.items()
    ]


def table(
    columns: Mapping[str, str], rows: List[Dict[str, Any]], key: str, link: str = ""
) -> ui.table:
    """A table with a coloured status and links.

    Args:
        columns: The title of each column, by the key of its value in a row.
        rows: The rows. With a link, each has its address as `link`.
        key: The key whose value is different in every row.
        link: The column whose values are links, or "" for none.
    """
    shown = ui.table(columns=table_columns(columns), rows=rows, row_key=key).classes(
        "w-full"
    )
    shown.props("flat bordered dense wrap-cells")
    if link:
        shown.add_slot(
            f"body-cell-{link}",
            '<q-td :props="props"><a :href="props.row.link" class="nicegui-link">'
            "{{ props.value }}</a></q-td>",
        )
    if "status" in columns:
        colors = json.dumps(STATUS_COLORS).replace('"', "'")
        shown.add_slot(
            "body-cell-status",
            f'<q-td :props="props"><q-badge :color="({colors})[props.value]">'
            "{{ props.value }}</q-badge></q-td>",
        )
    return shown


def started_by(run: schemas.RunSummary) -> str:
    """Who or what started a run: its schedule, or the person.

    Args:
        run: The run.
    """
    if run.started_by.startswith("schedule:"):
        return run.started_by
    return run.actor or run.started_by


def run_rows(runs: Sequence[schemas.RunSummary]) -> List[Dict[str, Any]]:
    """The rows of a table of runs.

    Args:
        runs: The runs.
    """
    rows = []
    for run in runs:
        note = ""
        if run.not_responding_since is not None:
            note = f"not responding since {when(run.not_responding_since)}"
        length = None
        if run.started_at is not None and run.ended_at is not None:
            length = (run.ended_at - run.started_at).total_seconds()
        rows.append(
            {
                "run_id": run.run_id,
                "link": f"/runs/{run.run_id}",
                "simulation": run.simulation,
                "status": run.status,
                "note": note,
                "reached": reached(run.sim_ts, run.until),
                "started_by": started_by(run),
                "created_at": when(run.created_at),
                "length": seconds(length),
            }
        )
    return rows


RUN_COLUMNS = {
    "run_id": "Run",
    "simulation": "Simulation",
    "status": "Status",
    "note": "",
    "reached": "Simulation time",
    "started_by": "Started by",
    "created_at": "Created (UTC)",
    "length": "Took",
}


class ParamInputs:
    """One input for each parameter. An empty one leaves its parameter as it is.

    Args:
        paths: The parameters of the version.
    """

    def __init__(self, paths: Sequence[schemas.RegistryPath]):
        self._types = {entry.path: entry.type for entry in paths}
        self._now: Dict[str, ui.label] = {}
        self._inputs: Dict[str, ui.input] = {}
        rows: Dict[str, ui.row] = {}

        def narrow(event: events.ValueChangeEventArguments) -> None:
            for path, row in rows.items():
                row.visible = event.value.lower() in path.lower()

        if len(paths) > 10:
            ui.input("Find a parameter", on_change=narrow).classes("w-full")
        for entry in paths:
            rows[entry.path] = ui.row().classes("w-full items-center no-wrap gap-4")
            with rows[entry.path]:
                ui.label(entry.path).classes("grow font-mono text-sm break-all")
                self._now[entry.path] = ui.label(_text(entry.value)).classes(
                    "font-mono text-sm"
                )
                kind = f"{entry.type} or null" if entry.nullable else entry.type
                box = ui.input(placeholder=kind).props("dense outlined")
                self._inputs[entry.path] = box.mark(entry.path).classes("w-40")

    def show(self, values: Mapping[str, Any]) -> None:
        """Shows the current values.

        Args:
            values: The values by path.
        """
        for path, label in self._now.items():
            if path in values:
                label.text = _text(values[path])

    def values(self) -> Dict[str, Any]:
        """The values that were typed, by path.

        Raises:
            Invalid: If one cannot be read as its type.
        """
        found: Dict[str, Any] = {}
        for path, box in self._inputs.items():
            text = (box.value or "").strip()
            if not text:
                continue
            if self._types[path] == "str":
                found[path] = box.value
                continue
            try:
                found[path] = json.loads(text)
            except ValueError:
                raise Invalid(
                    f"{path}: {text!r} is not a {self._types[path]}"
                ) from None
        return found

    def fill(self, values: Mapping[str, Any]) -> List[str]:
        """Puts values into their inputs, and gives the paths that have no input.

        Args:
            values: The values by path.
        """
        for path, value in values.items():
            if path in self._inputs:
                text = value if self._types[path] == "str" else json.dumps(value)
                self._inputs[path].value = text
        return [path for path in values if path not in self._inputs]

    def clear(self) -> None:
        """Empties the inputs."""
        for box in self._inputs.values():
            box.value = ""


def _text(value: Any) -> str:
    return "no limit" if value is None else json.dumps(value)


def upload_form(pages: Pages, name: Optional[str] = None) -> None:
    """The form that uploads a simulation, then shows its page.

    Args:
        pages: The pages.
        name: The simulation whose files are replaced, or None to ask for a name.
    """
    named = None if name else ui.input("Name").props("dense outlined")

    async def upload(event: events.MultiUploadEventArguments) -> None:
        content = {file.name: await file.read() for file in event.files}
        chosen = name or (named.value if named else "")
        with told():
            done = await services.upload_simulation(pages.server, chosen, content)
            ui.navigate.to(f"/sims/{done.name}")
        event.sender.reset()  # type: ignore[attr-defined]

    ui.upload(
        multiple=True,
        label="One YAML or Python file, or several with a main.yaml or main.py",
        on_multi_upload=upload,
    ).props("flat bordered").classes("w-full")
