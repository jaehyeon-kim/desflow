"""The graph of a model on a page, with a panel for the chosen part."""

from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
)

from nicegui import events, ui

from desflow.server import schemas
from desflow.server.readings import UNITS

KINDS = {
    "arrival": "Arrival",
    "task": "Task",
    "resource": "Resource",
    "store": "Store",
    "container": "Container",
    "opaque": "Python code",
    "exit": "Exit",
}

# The word and the tone of a resource's queueing estimate
STATES = {
    "OK": ("OK", "good"),
    "CONGESTED": ("Busy", "warned"),
    "UNSTABLE": ("Overloaded", "failed"),
}


# The word and the tone of a resource's state in a run
_RUN_STATES = {
    "ok": ("OK", "good"),
    "busy": ("Busy", "warned"),
    "overloaded": ("Overloaded", "failed"),
    "queue growing": ("Queue growing", "failed"),
    "down": ("Down", "failed"),
}


class FlowGraph(  # type: ignore[call-arg]
    ui.element,
    component="static/flow_graph.js",
    dependencies=["static/dagre.esm.js", "static/flow_player.js"],
):
    """A model's nodes and edges, laid out from left to right.

    Args:
        graph: The graph of an explanation.
        values: What each node shows, by its id: `line`, `state`, `tone`, `units`,
            `busy` and `queue`, each of which may be left out.
        on_choose: Called with the id of the node that is chosen, or None.
    """

    def __init__(
        self,
        graph: Mapping[str, Any],
        values: Mapping[str, Mapping[str, Any]],
        on_choose: Callable[[Optional[str]], None],
    ):
        super().__init__()
        nodes = [
            {"id": one["id"], "kind": one["kind"], "label": one["label"]}
            for one in graph["nodes"]
        ]
        known = {one["id"] for one in nodes}
        self._props["nodes"] = nodes
        self._props["edges"] = [
            {
                "source": one["source"],
                "target": one["target"],
                "kind": one["kind"],
                "share": _share(one["probability"]),
            }
            for one in graph["edges"]
            if one["source"] in known and one["target"] in known
        ]
        self._props["values"] = dict(values)

        def chosen(event: events.GenericEventArguments) -> None:
            on_choose(event.args if event.args in known else None)

        self.on("choose", chosen)

    def set_values(self, values: Mapping[str, Mapping[str, Any]]) -> None:
        """Changes what the nodes show, and sends only that to the browser.

        Args:
            values: As for the class.
        """
        # Kept as a prop too, for a browser that draws the element again
        with self.props.suspend_updates():
            self._props["values"] = dict(values)
        self.run_method("show", dict(values))

    def let_play(
        self,
        read: Callable[[], Awaitable[Optional[Dict[str, Any]]]],
        on_played: Callable[[bool], None],
    ) -> None:
        """Shows the button that plays the run on the graph.

        Args:
            read: Gives the movements of the run, once the button is used, or None when
                they cannot be read.
            on_played: Called with True as the player opens and False as it closes.
        """

        async def wanted() -> None:
            self.run_method("play", await read())

        self.on("want", wanted, args=[])
        self.on("played", lambda event: on_played(event.args is True))
        self._props["playable"] = True
        self.update()


def _share(probability: Optional[float]) -> str:
    return "" if probability in (None, 1.0) else f"{probability:.0%}"


def show_graph(
    document: Mapping[str, Any], parameters: Sequence[schemas.RegistryPath]
) -> None:
    """A version's graph with its queueing estimates, and the panel.

    Args:
        document: The version's graph, as `views.get_graph` gives it.
        parameters: The version's parameters.
    """
    nodes = {one["id"]: one for one in document["graph"]["nodes"]}
    facts = {node_id: _facts(node, document) for node_id, node in nodes.items()}
    ui.label(document["summary"])

    def choose(node_id: Optional[str]) -> None:
        panel.clear()
        with panel:
            if node_id is None:
                nothing_chosen()
                return
            node = nodes[node_id]
            panel_head(node)
            rows = [
                (entry.label, value_text(entry.value, entry.unit), entry.path)
                for entry in parameters
                if node_id in entry.nodes
            ]
            if rows:
                ui.label("Parameters").classes("df-soft df-small")
                value_rows(rows)
            if facts[node_id]:
                ui.label("Estimate before a run").classes("df-soft df-small")
                value_rows([(name, text, "") for name, text in facts[node_id]])
            for reason in _reasons(node, document):
                ui.label(reason).classes("df-soft df-small")

    with ui.element("div").classes("df-flow"):
        FlowGraph(document["graph"], _estimates(document), choose)
        with ui.element("div").classes("df-flow-panel") as panel:
            nothing_chosen()


def nothing_chosen() -> None:
    """What the panel says before a part is chosen."""
    ui.label("Choose a part of the model").classes("df-heading")
    ui.label(
        "Point at a part to see the way through it. Select it to see its figures here."
    ).classes("df-soft")


def panel_head(node: Mapping[str, Any]) -> None:
    """The kind and the name of a node, at the top of the panel.

    Args:
        node: The node.
    """
    with ui.element("div"):
        ui.label(KINDS[node["kind"]]).classes("df-soft df-small")
        ui.label(node["label"]).classes("df-heading").style("overflow-wrap: anywhere")


def value_rows(rows: Sequence[Any]) -> List[ui.label]:
    """Names with their values; gives the label of each value.

    Args:
        rows: The name, the value and what its tooltip says, or "" for none.
    """
    labels = []
    with ui.element("div").classes("df-values"):
        for name, text, more in rows:
            with ui.element("div"):
                ui.label(name)
                labels.append(ui.label(text))
                if more:
                    ui.tooltip(more)
    return labels


def value_text(value: Any, unit: str) -> str:
    """A value with its unit.

    Args:
        value: The value; None means that there is no limit.
        unit: The unit, or "".
    """
    if value is None:
        return "no limit"
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return str(value)
    if unit == "%":
        return f"{value:.3g}%"
    # A name such as `Busy units` already says that the number counts units
    return number(value) if unit in ("", UNITS) else f"{number(value)} {unit}"


def number(value: float) -> str:
    """A number with at most four digits that count, and every digit of a whole one.

    Args:
        value: The number.
    """
    if value == int(value):
        return f"{int(value):,}"
    return f"{value:,.0f}" if abs(value) >= 1000 else f"{value:.4g}"


def rate_text(rate: float) -> str:
    """A rate in the time unit in which it is at least 1.

    Args:
        rate: The rate for each second.
    """
    units = (("a second", 1), ("a minute", 60), ("an hour", 3600), ("a day", 86400))
    unit, length = next((u for u in units if rate == 0 or rate * u[1] >= 1), units[-1])
    return f"{number(float(f'{rate * length:.3g}'))} {unit}"


def _facts(node: Mapping[str, Any], document: Mapping[str, Any]) -> List[Any]:
    """The estimates for a node, each with its name."""
    one = _result(node, document)
    found: List[Any] = []
    if one is None:
        return found
    if node["kind"] in ("arrival", "task"):
        if one["rate"] is not None:
            found.append(("Rate", rate_text(one["rate"])))
        if one.get("service_mean"):
            found.append(("Mean service time", value_text(one["service_mean"], "s")))
    elif node["kind"] == "resource":
        if one["utilization"] is not None:
            found.append(("Utilisation", f"{one['utilization']:.0%}"))
        if one["wait"] is not None:
            found.append(("Mean wait", value_text(one["wait"], "s")))
        if one["queue_length"] is not None:
            found.append(("Mean waiting", number(one["queue_length"])))
    else:
        for key, name in (("put_rate", "Put into it"), ("get_rate", "Taken from it")):
            if one[key] is not None:
                found.append((name, rate_text(one[key])))
    return found


_RESULTS = {
    "arrival": "arrivals",
    "task": "tasks",
    "resource": "resources",
    "store": "holders",
    "container": "holders",
}


def _result(
    node: Mapping[str, Any], document: Mapping[str, Any]
) -> Optional[Mapping[str, Any]]:
    for one in document[_RESULTS[node["kind"]]] if node["kind"] in _RESULTS else ():
        if one["name"] == node["label"]:
            return one
    return None


def _reasons(node: Mapping[str, Any], document: Mapping[str, Any]) -> List[str]:
    """Why an estimate is missing, and what would help."""
    one = _result(node, document) or {}
    found = [one.get("reason"), one.get("wait_reason")]
    said = [f"No estimate: {reason}" for reason in dict.fromkeys(found) if reason]
    if node["kind"] == "resource":
        said += [h["text"] for h in document["hints"] if h["resource"] == node["label"]]
    if node["opaque"]:
        said.append("This part is Python code, which the graph cannot look into.")
    return said


def _estimates(document: Mapping[str, Any]) -> Dict[str, Dict[str, Any]]:
    """What each node shows before a run."""
    shown: Dict[str, Dict[str, Any]] = {}
    for node in document["graph"]["nodes"]:
        one = _result(node, document) or {}
        value: Dict[str, Any] = {}
        if node["kind"] == "resource":
            units = node["capacity"]
            value["units"] = units or 0
            count = "no limit" if units is None else f"{units:,} units"
            value["line"] = "1 unit" if units == 1 else count
            if one.get("status"):
                value["state"], value["tone"] = STATES[one["status"]]
                value["line"] += f", {one['utilization']:.0%} used"
        elif node["kind"] == "task" and one.get("service_mean"):
            value["line"] = f"{value_text(one['service_mean'], 's')} each"
        elif one.get("rate") is not None:
            value["line"] = rate_text(one["rate"])
        shown[node["id"]] = value
    return shown


def run_values(graph: schemas.RunGraph) -> Dict[str, Dict[str, Any]]:
    """What each node shows in a run: the present values, or the averages of a run that
    has ended.

    Args:
        graph: The run's graph.
    """
    return {node.id: _run_value(node, graph.active) for node in graph.nodes}


def _run_value(node: schemas.RunNode, active: bool) -> Dict[str, Any]:
    now = {one.label: one.value for one in node.readings}
    if not now:
        return {}
    if node.kind == "resource":
        return _resource_value(node, now, active)
    if node.kind in ("store", "container"):
        level = now.get("Level" if active else "Mean level", 0.0)
        room = f" of {number(now['Room'])}" if "Room" in now else ""
        return {"line": f"{number(level)}{room}" + ("" if active else " on average")}
    label = {"arrival": "Started", "task": "In progress" if active else "Finished"}.get(
        node.kind, "Finished"
    )
    return {"line": f"{number(now.get(label, 0.0))} {label.lower()}"}


def _resource_value(
    node: schemas.RunNode, now: Mapping[str, float], active: bool
) -> Dict[str, Any]:
    units, busy = now.get("Units"), now.get("Busy units", 0.0)
    value: Dict[str, Any] = {"units": int(units or 0)}
    if node.state is not None:
        value["state"], value["tone"] = _RUN_STATES[node.state]
    if active:
        queue = now.get("Waiting", 0.0)
        of = "" if units is None else f" of {number(units)}"
        value.update(busy=busy, queue=queue)
        value["line"] = f"{number(busy)}{of} busy, {number(queue)} waiting"
    else:
        used, queue = now.get("Mean utilisation", 0.0), now.get("Mean waiting", 0.0)
        value["line"] = f"{used:.0f}% used, {number(queue)} waiting"
    return value
