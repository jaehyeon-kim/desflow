"""The page of one simulation: its start form, graph, files and runs."""

from typing import Any, Dict, List, Mapping, Optional

from nicegui import ui

from desflow.server import schemas, services, views
from desflow.server.ui import components
from desflow.server.ui.layout import Pages


def add(pages: Pages) -> None:
    """Adds the page.

    Args:
        pages: The pages.
    """
    server = pages.server

    @pages.page("/sims/{name}", "Simulation")
    async def simulation(name: str, version: Optional[str] = None) -> None:
        found = await views.get_simulation(server, name, version)
        with ui.row().classes("w-full items-center"):
            ui.label(name).classes("text-2xl")
            ui.badge(
                found.parse_status, color=components.STATUS_COLORS[found.parse_status]
            )
            if found.deleted_at is not None:
                ui.badge("deleted", color="negative")
            ui.space()
            ui.select(
                {
                    one.version: f"{one.version}, {components.when(one.detected_at)} UTC"
                    for one in found.versions
                },
                value=found.version,
                label="Version",
                on_change=lambda event: ui.navigate.to(
                    f"/sims/{name}?version={event.value}"
                ),
            ).classes("w-96")
        if found.parse_error:
            ui.label(found.parse_error).classes(
                "font-mono whitespace-pre-wrap text-negative"
            )

        with ui.tabs() as tabs:
            for title in ("Start", "Graph", "Files", "Runs", "Upload"):
                ui.tab(title)
        usable = found.parse_status == "ok" and found.deleted_at is None
        with ui.tab_panels(tabs, value="Start" if usable else "Files").classes(
            "w-full"
        ):
            with ui.tab_panel("Start"):
                if usable:
                    _start_form(pages, found)
                else:
                    ui.label("This version cannot be started.")
            with ui.tab_panel("Graph"):
                if found.has_graph:
                    _graph(await views.get_graph(server, name, found.version))
                else:
                    ui.label("This version has no graph.")
            with ui.tab_panel("Files"):
                await _files(pages, found)
            with ui.tab_panel("Runs"):
                runs = components.table(
                    components.RUN_COLUMNS, [], "run_id", link="run_id"
                )

                async def refresh() -> None:
                    listed = await views.list_runs(server, simulation=name, limit=20)
                    runs.rows = components.run_rows(listed)

                await refresh()
                ui.timer(2.0, refresh)
            with ui.tab_panel("Upload"):
                ui.label("The files replace the simulation's folder as a new version.")
                components.upload_form(pages, name)
        if found.parse_status == "pending":
            _reload_when_read(pages, name, found.version)


def _reload_when_read(pages: Pages, name: str, version: str) -> None:
    async def look() -> None:
        found = await views.get_simulation(pages.server, name, version)
        if found.parse_status != "pending":
            timer.cancel()
            ui.navigate.reload()

    timer = ui.timer(1.0, look)


def _start_form(pages: Pages, found: schemas.SimulationDetail) -> None:
    """The form that starts a run. A field left empty keeps the model's own value."""
    with ui.row().classes("w-full"):
        until = ui.number(
            "Until, in simulation seconds",
            placeholder="no end" if found.until is None else f"{found.until:g}",
        )
        factor = ui.number(
            "Real seconds for each simulation second",
            placeholder="" if found.factor is None else f"{found.factor:g}",
        )
        seed = ui.number("Seed", placeholder="random", precision=0)
        logical = ui.input("Logical start time", placeholder="now, -1d or a time")
        live = ui.input("Go live at", placeholder="now, 1h or a time")
        reason = ui.input("Reason")
        for box in (until, factor, seed, logical, live, reason):
            box.classes("w-64").props("stack-label")
    ui.label("Parameters").classes("text-lg")
    params = components.ParamInputs(found.registry_paths)

    async def start() -> None:
        with components.told():
            request = schemas.RunRequest(
                simulation=found.name,
                version=found.version,
                params=params.values(),
                until=until.value,
                factor=factor.value,
                seed=None if seed.value is None else int(seed.value),
                logical_start_time=logical.value or None,
                go_live_at=live.value or None,
                actor=pages.actor,
                reason=reason.value or None,
            )
            run, _ = await services.start_run(pages.server, request, "ui")
            ui.navigate.to(f"/runs/{run.run_id}")

    ui.button("Start a run", on_click=start)


async def _files(pages: Pages, found: schemas.SimulationDetail) -> None:
    languages = {"py": "python", "yaml": "yaml"}

    async def show(path: str) -> None:
        with components.told():
            text = await views.read_file(pages.server, found.name, path, found.version)
            shown.clear()
            with shown:
                language = languages.get(path.rpartition(".")[2], "text")
                ui.code(text, language=language).classes("w-full")

    ui.select(
        found.files, value=found.entry_file, on_change=lambda e: show(e.value)
    ).classes("w-96")
    shown = ui.column().classes("w-full")
    await show(found.entry_file)


def _graph(document: Mapping[str, Any]) -> None:
    """The flow graph, with each resource coloured by its queueing estimate."""
    ui.mermaid(mermaid(document)).classes("w-full")
    rows = [
        {
            "name": one["name"],
            "status": one["status"],
            "utilization": _number(one["utilization"]),
            "servers": one["servers"],
            "wait": _number(one["wait"]),
            "reason": one["reason"] or one["wait_reason"],
        }
        for one in document["resources"]
    ]
    if rows:
        columns = {
            "name": "Resource",
            "status": "Estimate",
            "utilization": "Utilisation",
            "servers": "Units",
            "wait": "Mean wait (s)",
            "reason": "",
        }
        components.table(columns, rows, "name")
    if document["bottleneck"]:
        ui.label(f"Bottleneck: {document['bottleneck']}")
    for hint in document["hints"]:
        ui.label(hint["text"])


def _number(value: Optional[float]) -> str:
    return "" if value is None else f"{value:.3g}"


_SHAPES = {
    "arrival": ("([", "])"),
    "resource": ("[(", ")]"),
    "exit": ("((", "))"),
}


def mermaid(document: Mapping[str, Any]) -> str:
    """The graph of an explanation in Mermaid's language.

    Args:
        document: The explanation, as `desflow explain --json` prints it.
    """
    states = {one["name"]: one["status"] for one in document["resources"]}
    ids: Dict[str, str] = {}
    lines: List[str] = ["flowchart LR"]
    for number, node in enumerate(document["graph"]["nodes"]):
        ids[node["id"]] = f"n{number}"
        opening, closing = _SHAPES.get(node["kind"], ("[", "]"))
        label = _quoted(node["label"])
        lines.append(f'  n{number}{opening}"{label}"{closing}')
        state = states.get(node["label"]) if node["kind"] == "resource" else None
        if state in ("OK", "CONGESTED", "UNSTABLE"):
            lines.append(f"  class n{number} {state}")
    for edge in document["graph"]["edges"]:
        if edge["source"] not in ids or edge["target"] not in ids:
            continue
        chance = edge["probability"]
        label = "" if chance in (None, 1.0) else f'|"{chance:.0%}"|'
        arrow = "-.->" if edge["kind"] == "uses" else "-->"
        lines.append(f"  {ids[edge['source']]} {arrow}{label} {ids[edge['target']]}")
    lines += [
        "  classDef OK fill:#c8e6c9,stroke:#2e7d32,color:#000",
        "  classDef CONGESTED fill:#ffe0b2,stroke:#ef6c00,color:#000",
        "  classDef UNSTABLE fill:#ffcdd2,stroke:#c62828,color:#000",
    ]
    return "\n".join(lines)


def _quoted(text: str) -> str:
    """A name as a Mermaid label, in which only letters, digits and a few signs stand
    for themselves."""
    return "".join(c if c.isalnum() or c in " _-." else f"#{ord(c)};" for c in text)
