"""Writes what was measured on a log as Markdown."""

from collections import Counter, defaultdict
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence

from desflow.mining.compare import Comparison
from desflow.mining.numbers import Arrivals, Times
from desflow.mining.pools import Pools
from desflow.mining.rules import Attributes
from desflow.mining.waits import CAUSES, Priority, Waits
from desflow.mining.week import text_of

if TYPE_CHECKING:
    from desflow.mining.discover import Discovery
    from desflow.mining.measure import Measured


def listed(names: Sequence[str]) -> str:
    """Names as one text, such as `a, b and c`.

    Args:
        names: The names.
    """
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def report(found: "Discovery") -> str:
    """The report of a discovery, as Markdown.

    Args:
        found: What was discovered.
    """
    parts = [
        "# Discovery Report",
        _cases(found),
        "## Order of Activities\n\n" + _order_text(found),
        "## Arrivals\n\n" + _arrivals_text(found.arrivals),
        "## Service Times\n\n" + _services_text(found),
    ]
    if found.pools.pools:
        parts.append("## Pools\n\n" + _pools_text(found.pools))
    if found.waits is not None and found.waits.causes:
        parts.append(
            "## Waits by Cause\n\n" + _waits_text(found.waits, found.simulated_waits)
        )
    known = found.attributes
    if known.shares or known.others or known.unreadable:
        parts.append("## Case Attributes\n\n" + _attributes_text(known))
    parts.append("## Values Copied From the Log\n\n" + _copied_text(found))
    parts += _run_and_notes(found.comparison, found.notes)
    return "\n\n".join(parts) + "\n"


def _copied_text(found: "Discovery") -> str:
    """What of the log itself is in the blueprint, for a reader who shares the file."""
    rows = ["the names of the activities"]
    named = [name for name, pool in found.pools.pools.items() if len(pool.members) == 1]
    if named:
        rows.append(f"the name of the only member of a pool: {listed(named)}")
    if found.attributes.shares:
        rows.append(
            f"every value of {listed(list(found.attributes.shares))}, with its count"
        )
    times = {**found.services.times}
    if found.waits is not None:
        times |= {f"the delay before {k}": v for k, v in found.waits.delays.items()}
    drawn = [
        name for name, each in times.items() if each.settings["dist"] == "empirical"
    ]
    if drawn:
        rows.append(f"the histogram of the times of {listed(drawn)}")
    return "\n".join(f"- {row}" for row in rows)


def _left_out_text(left_out: Mapping[str, int]) -> str:
    parts = [f"{count} {reason}" for reason, count in left_out.items() if count]
    return f" Not used from the log: {listed(parts)}." if parts else ""


def _run_and_notes(comparison: Optional[Comparison], notes: Sequence[str]) -> List[str]:
    parts = []
    if comparison is not None:
        parts.append(
            "## Log Against a Run\n\nThe blueprint was run once. A distance of 0 means "
            "equal. The noise is the distance between the first and the second half of "
            f"the log.\n\n```text\n{comparison.text()}\n```"
        )
    if notes:
        parts.append("## Notes\n\n" + "\n".join(f"- {each}" for each in notes))
    return parts


def measured_report(found: "Measured") -> str:
    """The report of a blueprint that was measured on a log, as Markdown.

    Args:
        found: What was measured.
    """
    share = found.misfits / found.cases
    parts = [
        "# Measurement Report",
        f"{found.cases} cases. {found.misfits} of them ({share:.1%}) go from one task to "
        "another in a way that the blueprint has no route for."
        + _left_out_text(found.left_out),
        "## Numbers\n\n"
        + table(
            ("Place", "Before", "After", "Measured"),
            [
                (each.place, _setting(each.before), _setting(each.after), each.count)
                for each in found.changes
            ],
        ),
    ]
    if found.no_task or found.not_seen:
        rows = [
            (f"activity {name}", f"{count} in the log, and no task has this name")
            for name, count in found.no_task.items()
        ]
        rows += [(f"task {name}", "not in the log") for name in found.not_seen]
        parts.append("## Not Matched\n\n" + table(("Name", "Why"), rows))
    if found.pools.pools:
        parts.append("## Pools\n\n" + _pools_text(found.pools))
    if found.waits.causes:
        parts.append(
            "## Waits by Cause\n\n" + _waits_text(found.waits, found.simulated_waits)
        )
    parts += _run_and_notes(found.comparison, found.notes)
    return "\n\n".join(parts) + "\n"


def _setting(value: Any) -> str:
    if value is None:
        return "not given"
    if isinstance(value, list):
        return f"{len(value)} steps"
    if not isinstance(value, dict):
        return str(value)
    parts = []
    for name, each in value.items():
        if isinstance(each, (list, dict)):
            each = f"{len(each)} values"
        elif isinstance(each, float):
            each = f"{each:.4g}"
        parts.append(f"{name} {each}")
    return ", ".join(parts)


def table(titles: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    """Rows as a Markdown table.

    Args:
        titles: The titles of the columns.
        rows: The values of each row.
    """
    lines = [titles, ["---"] * len(titles), *rows]
    return "\n".join(
        "| " + " | ".join(str(cell).replace("|", "\\|") for cell in line) + " |"
        for line in lines
    )


def _cases(found: "Discovery") -> str:
    order = found.order
    share = order.misfits / order.cases
    text = (
        f"{order.cases} cases. {order.misfits} of them ({share:.1%}) take an order that "
        "the blueprint does not allow."
    )
    if order.lost:
        text += (
            f" {listed(order.lost)} occurred only in such cases, so the blueprint does "
            "not have them."
        )
    return text + _left_out_text(found.left_out)


def _order_text(found: "Discovery") -> str:
    rows = []
    for name, task in found.layout.tasks.items():
        after = task.get("next")
        if not isinstance(after, dict):
            continue
        if "weights" in after:
            total = sum(after["weights"].values())
            for target, count in after["weights"].items():
                rows.append((name, target, count, f"{count / total:.1%}", ""))
        else:
            for rule in after["when"]:
                rows.append((name, rule["task"], "", "", f"`{rule['condition']}`"))
            rows.append((name, after["default"], "", "", "otherwise"))
    text = f"```text\n{found.order.tree}\n```"
    if not rows:
        return text
    titles = ("After", "Next", "Count", "Share", "Condition")
    return f"{text}\n\n{table(titles, rows)}"


def _arrivals_text(arrivals: Arrivals) -> str:
    if arrivals.rates is None:
        if arrivals.times is not None:
            return f"The gaps between cases: {_times_text(arrivals.times)}."
        if arrivals.count == 1:
            return "One case arrived."
        return f"All {arrivals.count} cases arrived at the same moment."
    hours: Dict[float, List[int]] = defaultdict(list)
    for hour, rate in enumerate(arrivals.rates):
        hours[rate].append(hour)
    rows = [
        (text_of(frozenset(found)), f"{rate:.3g}")
        for rate, found in sorted(hours.items(), key=lambda pair: pair[1])
    ]
    return table(("Hours", "Cases an hour"), rows)


def _times_text(times: Times) -> str:
    settings = times.settings
    values = ", ".join(
        f"{key} {value:.4g}" if isinstance(value, (int, float)) else f"{key} {value}"
        for key, value in settings.items()
        if key != "dist" and not isinstance(value, (list, tuple))
    )
    return f"{settings['dist']}{f', {values}' if values else ''}"


def _services_text(found: "Discovery") -> str:
    rows = []
    for name, times in found.services.times.items():
        crossed = found.services.crossed.get(name, 0)
        note = times.note
        if crossed:
            note = "; ".join(
                each for each in (note, f"{crossed} went on after closing time") if each
            )
        rows.append((name, times.count, f"{times.mean:.4g}", _times_text(times), note))
    if found.waits is not None:
        for name, times in found.waits.delays.items():
            rows.append(
                (
                    f"delay before {name}",
                    times.count,
                    f"{times.mean:.4g}",
                    _times_text(times),
                    times.note,
                )
            )
    titles = ("Activity", "Measured", "Mean, seconds", "Distribution", "Note")
    return table(titles, rows) if rows else "No activity takes time."


def _pools_text(pools: Pools) -> str:
    activities: Dict[str, List[str]] = defaultdict(list)
    for activity, pool in pools.of.items():
        activities[pool].append(activity)
    rows = [
        (
            name,
            ", ".join(pool.members) or "not in the log",
            max(pool.capacity),
            ", ".join(activities[name]),
            text_of(pool.open_hours),
        )
        for name, pool in pools.pools.items()
    ]
    return table(("Pool", "Members", "Most units", "Activities", "Hours"), rows)


def _waits_text(waits: Waits, simulated: Optional[Waits]) -> str:
    def shares(of: Optional[Waits], name: str) -> List[str]:
        causes = {} if of is None else of.causes.get(name, {})
        return [f"{causes.get(cause, 0.0) / 3600:.3g}" for cause in CAUSES]

    rows = []
    for name in sorted(waits.causes):
        rows.append((name, "log", *shares(waits, name)))
        if simulated is not None:
            rows.append((name, "run", *shares(simulated, name)))
    text = table(
        ("Activity", "Source", "Closed", "Pool busy", "Priority", "Unexplained"), rows
    )
    intro = "The hours that cases waited before each activity, in total."
    first = [
        f"`{pool}` does not serve in the order of arrival. First: {_served(each)}."
        for pool, each in waits.priorities.items()
    ]
    return "\n\n".join([intro, text, *first])


def _served(priority: Priority) -> str:
    levels: Dict[int, List[str]] = defaultdict(list)
    for (activity, value), level in priority.levels.items():
        parts = [] if activity is None else [activity]
        parts += [] if priority.key is None else [f"{priority.key} {value}"]
        levels[level].append(" with ".join(parts))
    return "; then ".join(listed(sorted(levels[level])) for level in sorted(levels))


def _attributes_text(attributes: Attributes) -> str:
    rows = [
        (
            name,
            ", ".join(
                f"{value} {count / sum(counts.values()):.1%}"
                for value, count in Counter(counts).most_common()
            ),
        )
        for name, counts in attributes.shares.items()
    ]
    rows += [(name, "not in the blueprint") for name in attributes.others]
    rows += [
        (name, "not in the blueprint, because an expression cannot read this name")
        for name in attributes.unreadable
    ]
    return table(("Attribute", "Values"), rows)
