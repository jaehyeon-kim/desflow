"""The tables `render_terminal` prints: the resources, the units each allows, and
the verify comparison."""

from typing import List, Optional

from rich import box
from rich.table import Table

from desflow.explain.models import (
    Explanation,
    Interval,
    IntervalLoad,
    ResourceResult,
)

# The most rows the table of intervals prints; `--json` has every one
MOST_ROWS = 24


def _number(value: Optional[float]) -> str:
    return "-" if value is None else f"{value:.4g}"


def resources(explanation: Explanation) -> Table:
    """The resources: λ, μ, c, ρ, Wq, L and the status of each.

    Args:
        explanation: The analysis.

    Returns:
        Table: The table.
    """
    table = Table(title="Resources", box=box.SIMPLE_HEAD, title_justify="left")
    for column in ("resource", "λ", "μ", "c", "ρ", "Wq", "L", "status"):
        table.add_column(
            column, justify="left" if column in ("resource", "status") else "right"
        )
    for r in explanation.resources:
        units = "no limit" if r.servers is None else str(r.servers)
        table.add_row(
            r.name,
            _number(r.rate),
            _number(r.service_rate),
            units,
            _number(r.utilization),
            _number(r.wait),
            _number(r.in_system),
            r.status or "-",
        )
    return table


def capacities(resource: ResourceResult) -> Table:
    """ρ and the status at each number of units the resource allows.

    Args:
        resource: The resource's result.

    Returns:
        Table: The table.
    """
    table = Table(
        title=f"{resource.name} by units", box=box.SIMPLE_HEAD, title_justify="left"
    )
    for column in ("c", "ρ", "status"):
        table.add_column(column, justify="right" if column != "status" else "left")
    for row in resource.capacities:
        table.add_row(str(row.capacity), _number(row.utilization), row.status)
    return table


def run_loads(explanation: Explanation) -> Table:
    """Each resource's work and open capacity over the run, in hours, and the load.

    Args:
        explanation: The analysis, with its intervals.

    Returns:
        Table: The table.
    """
    table = Table(title="Load over the run", box=box.SIMPLE_HEAD, title_justify="left")
    for column in ("resource", "work (h)", "capacity (h)", "load"):
        table.add_column(column, justify="left" if column == "resource" else "right")
    for r in explanation.run_loads:
        hours = [None if v is None else v / 3600 for v in (r.work, r.capacity)]
        table.add_row(r.resource, *map(_number, hours), _number(r.load))
    return table


def intervals(explanation: Explanation) -> Table:
    """The work and the units of each resource between scenario steps. With more than
    `MOST_ROWS` rows it keeps those with the most work for their units, in time order.

    Args:
        explanation: The analysis, with its intervals.

    Returns:
        Table: The table.
    """
    rows = [(i, load) for i in explanation.intervals for load in i.loads]
    if len(rows) > MOST_ROWS:
        ranked = sorted(range(len(rows)), key=lambda n: -_share(rows[n][1]))
        rows = [rows[n] for n in sorted(ranked[:MOST_ROWS])]
    table = Table(
        title="Between scenario steps", box=box.SIMPLE_HEAD, title_justify="left"
    )
    for column in ("from", "to", "resource", "λ", "work", "c", "state"):
        table.add_column(
            column, justify="left" if column in ("resource", "state") else "right"
        )
    for interval, load in rows:
        table.add_row(*_interval_row(interval, load))
    return table


def _share(load: IntervalLoad) -> float:
    """The work for each unit, by which the table picks its rows."""
    if not load.work or load.capacity is None:
        return 0.0
    return float("inf") if load.capacity == 0 else load.work / load.capacity


def _interval_row(interval: Interval, load: IntervalLoad) -> List[str]:
    state = "-"
    if load.overloaded:
        state = "overloaded"
    elif load.capacity == 0:
        state = "closed"
    elif load.overloaded is not None:
        state = "OK"
    return [
        f"{interval.start:.10g}",
        "-" if interval.end is None else f"{interval.end:.10g}",
        load.resource,
        _number(load.rate),
        _number(load.work),
        "no limit" if load.capacity is None else str(load.capacity),
        state,
    ]


def comparisons(explanation: Explanation) -> Table:
    """The verify table: each measure's analytical and measured values.

    Args:
        explanation: The analysis, with its verification.

    Returns:
        Table: The table.
    """
    verification = explanation.verification
    assert verification is not None
    runs = verification.replications or 1
    end = f"{verification.until:g} s"
    if verification.stopped:
        end = f"run.stop or {end}"
    table = Table(
        title=f"Verify: {runs} run{'s' if runs > 1 else ''} to {end}, seed {verification.seed}",
        box=box.SIMPLE_HEAD,
        title_justify="left",
    )
    for column in ("node", "measure", "analysis", "measured", "±", "result"):
        table.add_column(
            column,
            justify="left" if column in ("node", "measure", "result") else "right",
        )
    for c in verification.comparisons:
        if c.differs is None:
            result = "no reading" if c.analytical is not None else "not compared"
        else:
            result = "differs" if c.differs else "agrees"
        table.add_row(
            c.node,
            c.measure,
            _number(c.analytical),
            _number(c.measured),
            _number(c.half_width),
            result,
        )
    return table
