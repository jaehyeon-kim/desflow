"""A chart of one reading over simulation time."""

from typing import Any, Dict, List, Sequence

from nicegui import ui


class LineChart(ui.element, component="static/line_chart.js"):  # type: ignore[call-arg]
    """A reading as a line, with a vertical line for each change of a parameter.

    Args:
        title: What the reading is, such as `packers: Waiting`.
        unit: Its unit, or "".
        step: Whether it keeps its value until the next reading, as a count does.
    """

    def __init__(self, title: str, unit: str, step: bool):
        super().__init__()
        self._props.update(title=title, unit=unit, step=step, points=[], marks=[])

    @property
    def points(self) -> List[Any]:
        """The points it shows, each a simulation time and a value."""
        return list(self._props["points"])

    def set_points(self, points: Sequence[Any], marks: List[Dict[str, Any]]) -> None:
        """Changes what the chart shows, and sends only that to the browser.

        Args:
            points: The simulation time and the value of each reading.
            marks: The changes, each with its time as `at` and its `text`.
        """
        shown = [list(point) for point in points]
        if shown == self._props["points"] and marks == self._props["marks"]:
            return
        # Kept as props too, for a browser that draws the element again
        with self.props.suspend_updates():
            self._props["points"] = shown
            self._props["marks"] = marks
        self.run_method("show", shown, marks)
