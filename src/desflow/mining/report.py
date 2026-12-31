"""Writes what was measured on a log as Markdown."""

from collections import Counter, defaultdict
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence, Tuple

from desflow.mining.batches import ABOUT, FREE, SIZE, TIMEOUT, Batch
from desflow.mining.compare import Comparison
from desflow.mining.generators import Row
from desflow.mining.miner import Order
from desflow.mining.numbers import Arrivals, Times
from desflow.mining.open_cases import OpenCases, open_tasks
from desflow.mining.parts import ITEM, of_item
from desflow.mining.pools import Pools
from desflow.mining.rules import Attributes
from desflow.mining.settings import value_text
from desflow.mining.waits import CAUSES, Priority, Waits
from desflow.mining.week import moment_at, text_of
from desflow.mining.workers import Workers

if TYPE_CHECKING:
    from desflow.mining.discover import Discovery
    from desflow.mining.measure import Measured
    from desflow.mining.step import FittedStep
    from desflow.mining.tune import Score, Tuned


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
        parts.append("## Pools\n\n" + _pools_text(found.pools, found.payloads is None))
    if found.batches:
        parts.append("## Batches\n\n" + _batches_text(found.batches))
    if found.workers is not None:
        parts.append("## Workers\n\n" + _workers_text(found.workers))
    if found.waits is not None and found.waits.causes:
        parts.append(
            "## Waits by Cause\n\n" + _waits_text(found.waits, found.simulated_waits)
        )
    if found.opened is not None:
        parts.append("## Open Cases\n\n" + _open_text(found.opened, found.names))
    if rows := _field_rows(found):
        parts.append("## Fields\n\n" + fields_text(rows))
    if found.payloads is None:
        for title, known in (
            ("Case Attributes", found.attributes),
            *(
                (f"Attributes of Each {part.kind.title()}", part.attributes)
                for part in found.parts
            ),
        ):
            if known.shares or known.others or known.unreadable:
                parts.append(f"## {title}\n\n" + _attributes_text(known))
    parts.append("## Values Copied From the Log\n\n" + _copied_text(found))
    parts += _run_and_notes(found.comparison, found.notes)
    return "\n\n".join(parts) + "\n"


def step_report(found: "FittedStep") -> str:
    """The report of a fitted step, as Markdown.

    Args:
        found: What was fitted.
    """
    service = found.service
    kind = service.settings["dist"]
    chosen = "a histogram of the times" if kind == "empirical" else _times_text(service)
    chosen = f"The blueprint has {chosen}"
    chosen += f": {service.note}." if service.note else "."
    parts = [
        f"# Fit Report: {found.activity}",
        f"{service.count} times, with a mean of {service.mean:.4g} seconds."
        + _left_out_text(found.left_out),
        f"## Service Time\n\n```text\n{found.result.text()}\n```\n\n{chosen}",
        "## Arrivals\n\n" + _arrivals_text(found.arrivals),
    ]
    if found.pools.pools:
        parts.append("## Resource\n\n" + _pools_text(found.pools, named=False))
    parts += _run_and_notes(found.comparison, found.notes)
    return "\n\n".join(parts) + "\n"


def _open_text(opened: OpenCases, names: Mapping[str, str]) -> str:
    """The cases that the run starts with, and when they end in some runs."""
    count = len(opened.entities)
    text = [f"The run starts with {count} open case{'' if count == 1 else 's'}."]
    if opened.quiet:
        text.append(
            f"{opened.quiet} of them have no activity under way in the log. They are open "
            "because other cases went on after the same activity."
        )
    if opened.misfits:
        text.append(
            f"{opened.misfits} of them took an order that the blueprint does not allow. "
            "Each is at the task that matches its last activities best."
        )
    text += [
        f"{number} activities were put back in their queue: {reason}."
        for reason, number in opened.requeued.items()
    ]
    if not any(opened.ends.values()):
        return " ".join(text)
    runs = max(len(each) for each in opened.ends.values())
    text.append(f"The expected ends are from {runs} runs.")
    late = sum(len(each) < runs for each in opened.ends.values())
    if late:
        text.append(
            f"{late} of them had not ended when a run did, so "
            + ("its end is" if late == 1 else "their ends are")
            + " too early or missing."
        )
    activity_of = {task: name for name, task in names.items()}
    zone = opened.zone

    def moment(seconds: float) -> str:
        there = moment_at(seconds, zone)
        return there.strftime("%Y-%m-%d %H:%M")

    rows = [
        (
            each["key"],
            listed([activity_of.get(task, task) for task in open_tasks(each)]),
            moment(sum(ends) / len(ends)),
            moment(min(ends)),
            moment(max(ends)),
        )
        for each in opened.entities
        if (ends := opened.ends[each["key"]])
    ]
    titles = ("Case", "At", "Expected End", "Earliest", "Latest")
    return " ".join(text) + "\n\n" + table(titles, rows)


def _field_rows(found: "Discovery") -> List[Row]:
    """How each field was written, for the cases and then for each kind of item."""
    rows = [] if found.payloads is None else list(found.payloads.rows)
    for part in found.parts:
        if part.payloads is not None:
            rows += [
                replace(row, place=row.place or f"every {part.kind}")
                for row in part.payloads.rows
            ]
    return rows


def _copied_text(found: "Discovery") -> str:
    """What of the log itself is in the blueprint, for a reader who shares the file."""
    rows = ["the names of the activities"]
    named = [name for name, pool in found.pools.pools.items() if len(pool.members) == 1]
    if named:
        rows.append(f"the name of the only member of a pool: {listed(named)}")
    if found.workers is not None and found.workers.pools:
        pools = [f"`{name}`" for name in found.workers.pools]
        # Without the other columns, the workers have the names of the log
        what = (
            "speed, the hours and the activities"
            if found.payloads
            else "name, speed, hours and activities"
        )
        rows.append(f"the {what} of each worker of {listed(pools)}")
    if found.payloads is not None:
        fields = _field_rows(found)
        if copied := [_field_name(each) for each in fields if each.copied]:
            rows.append(
                f"the values of {listed(copied)}, each of which 5 or more cases have, "
                "with their counts"
            )
        if people := [_field_name(each) for each in fields if each.labels]:
            rows.append(
                f"the shares of the people in {listed(people)}, with labels in the place "
                "of their names"
            )
        if fixed := [_field_name(each) for each in fields if each.fixed]:
            rows.append(f"the fixed part of the identifiers in {listed(fixed)}")
        if shapes := [_field_name(each) for each in fields if each.histogram]:
            rows.append(f"the histogram of {listed(shapes)}")
    elif shared := [
        name
        for flow in (found, *found.parts)
        for name in flow.attributes.shares  # type: ignore[attr-defined]
    ]:
        rows.append(f"every value of {listed(shared)}, with its count")
    rows += [f"how many {p.kind} objects the cases have" for p in found.parts]
    if found.opened is not None and found.opened.entities:
        rows.append("the names and the values of the open cases")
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


_LOOK_AT = {
    "order": "the routes",
    "arrival_gaps": "the arrivals",
    "arrivals_by_hour": "the arrivals",
    "resource_use": "the pools and their hours",
    "batch_size": "the batches",
    "cycle_time": "the delays, and the workers",
}


def tuned_report(found: "Tuned") -> str:
    """The report of a tuning, after the report of its model, as Markdown.

    Args:
        found: The model and its settings.
    """
    from desflow.mining.measure import Measured

    model = found.model
    text = measured_report(model) if isinstance(model, Measured) else report(model)
    training, validation, test = found.cases
    settings = [
        (name, value_text(getattr(found.start, name)), value_text(value))
        for name, value in vars(found.settings).items()
    ]
    stages = [
        (each.name, each.measure, *map(_number, (each.before, each.after, each.noise)))
        + (each.note,)
        for each in found.stages
    ]
    parts = [
        text.rstrip(),
        "## Tuning\n\n"
        f"The settings were tried on models of {training} cases and chosen on the next "
        f"{validation}, with {found.runs} runs. The model above is made from both parts.",
        table(("Setting", "At first", "Chosen"), settings),
        "Each stage makes one distance smaller. For the hours, each pool counts as a "
        "share of its own first distance, and the row shows the mean of the shares.",
        table(("Stage", "Distance", "Before", "After", "Noise", "Result"), stages),
    ]
    if found.since is not None:
        parts.append(f"The arrivals are those from {found.since:%Y-%m-%d} on.")
    parts += [
        "## Score\n\n"
        f"The last {test} cases were not used before. Each number is the mean distance "
        f"of {found.score_runs} runs from them, with its 95% interval. The last model has exponential "
        "times with the measured means, and shows what the fitted times are worth.",
        *([_scores_text(found.scores)] if found.scores else []),
        *(
            f"The model of the column {column} has no score: {why}."
            for column, why in found.no_score
        ),
        "A model that is close to the past does not prove its answer to a question "
        "about a change. Check such an answer with the people who do the work, or with "
        "a small trial.",
    ]
    return "\n\n".join(parts) + "\n"


def _scores_text(scores: Sequence["Score"]) -> str:
    return table(
        ("Measure", "Unit", "At first", "Tuned", "Exponential", "Noise", "Verdict"),
        [
            (
                each.measure,
                each.unit or "0 to 1",
                *map(_mean_text, (each.default, each.tuned, each.simple)),
                _number(each.noise),
                _verdict(each),
            )
            for each in scores
        ],
    )


def _number(value: Optional[float]) -> str:
    return "" if value is None else f"{value:.3g}"


def _mean_text(value: Optional[Tuple[float, float]]) -> str:
    return "" if value is None else f"{value[0]:.3g} ± {value[1]:.2g}"


def _verdict(score: "Score") -> str:
    if score.tuned is None:
        return "not measured"
    if not score.noise:
        return "no noise to compare with"
    times = score.tuned[0] / score.noise
    if times <= 1:
        return "within the noise"
    if times <= 3:
        return f"{times:.1f} times the noise"
    look = _LOOK_AT.get(score.measure.split(" ")[0], "the model")
    return f"{times:.1f} times the noise: look at {look}"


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
        "| " + " | ".join(_cell(cell) for cell in line) + " |" for line in lines
    )


def _cell(value: Any) -> str:
    return " ".join(str(value).splitlines()).replace("|", "\\|")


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
    of_parts = {name for part in found.parts for name in part.layout.tasks}
    layouts = (found.layout, *(part.layout for part in found.parts))
    tasks = {name: task for each in layouts for name, task in each.tasks.items()}
    for name, task in tasks.items():
        after = task.get("next")
        if not isinstance(after, dict):
            continue
        if "weights" in after:
            total = sum(after["weights"].values())
            for target, count in after["weights"].items():
                rows.append((name, target, count, f"{count / total:.1%}", ""))
        else:
            for rule in after["when"]:
                test = rule["condition"]
                test = of_item(test) if name in of_parts else test
                rows.append((name, rule["task"], "", "", f"`{test}`"))
            rows.append((name, after["default"], "", "", "otherwise"))
    parts = [f"```text\n{found.order.tree}\n```"]
    for part in found.parts:
        cases = sum(part.counts.values())
        mean = sum(size * count for size, count in part.counts.items()) / cases
        parts.append(
            f"`{part.group}` stands for a flow of its own for each {part.kind} of a "
            f"case. {cases} cases have {mean:.3g} on average, from {min(part.counts)} to "
            f"{max(part.counts)}.{_misfits_text(part.order)}"
        )
        parts.append(f"```text\n{part.order.tree}\n```")
    if rows:
        titles = ("After", "Next", "Count", "Share", "Condition")
        parts.append(table(titles, rows))
    return "\n\n".join(parts)


def _misfits_text(order: Order) -> str:
    if not order.misfits:
        return ""
    share = order.misfits / order.cases
    text = (
        f" {order.misfits} of {order.cases} ({share:.1%}) take another order than this."
    )
    if order.lost:
        text += f" {listed(order.lost)} occurred only in those."
    return text


def _arrivals_text(arrivals: Arrivals) -> str:
    if arrivals.rates is None:
        if arrivals.times is not None:
            return f"The gaps between cases: {_times_text(arrivals.times)}."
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


def _pools_text(pools: Pools, named: bool = True) -> str:
    """The pools, with the names of their members, or only how many there are."""
    activities: Dict[str, List[str]] = defaultdict(list)
    for activity, pool in pools.of.items():
        activities[pool].append(activity)
    rows = [
        (
            name,
            (", ".join(pool.members) if named else len(pool.members))
            or "not in the log",
            max(pool.capacity),
            ", ".join(activities[name]),
            _hours_text(pool.capacity),
        )
        for name, pool in pools.pools.items()
    ]
    return table(("Pool", "Members", "Most units", "Activities", "Hours"), rows)


def _hours_text(capacity: Sequence[int]) -> str:
    """The open hours, and those in which fewer units than the most are there."""
    parts = [text_of(frozenset(h for h, units in enumerate(capacity) if units > 0))]
    for fewer in sorted(set(capacity) - {0, max(capacity)}):
        hours = frozenset(h for h, units in enumerate(capacity) if units == fewer)
        parts.append(f"only {fewer} on {text_of(hours)}")
    return "; ".join(parts)


_RULES = {
    FREE: "a unit of its resource is free, for all who wait",
    TIMEOUT: "it is full, or the first case has waited {wait}",
    SIZE: "it is full",
    ABOUT: "it is full, or the first case has waited {wait}. No rule fits the log, so "
    "this is an approximation",
}


def _batches_text(batches: Mapping[str, Batch]) -> str:
    rows = [
        (
            name,
            each.count,
            f"{each.mean:.3g}",
            "all" if each.rule == FREE else each.size,
            _RULES[each.rule].format(wait=f"{each.timeout or 0:.4g} seconds"),
        )
        for name, each in batches.items()
    ]
    return "One service of a resource serves all cases of a batch.\n\n" + table(
        ("Activity", "Batches", "Mean size", "Full at", "A batch starts when"), rows
    )


def _workers_text(workers: Workers) -> str:
    rows = [
        (
            each.name,
            pool,
            f"{each.speed:.3g}",
            "" if each.error is None else f"{each.error:.2g}",
            each.count,
            text_of(each.hours),
            ", ".join(each.skills) or "all",
        )
        for pool, group in workers.pools.items()
        for each in group
    ]
    parts = []
    if rows:
        titles = ("Worker", "Pool", "Speed", "Standard error", "Measured", "Hours")
        parts += [
            table((*titles, "Activities"), rows),
            "A speed of 1 is the mean of the workers who can be compared. A worker has "
            "another speed only when it is more than 2 standard errors from 1. The "
            "service times above are those of a worker with the speed 1.",
            "A worker is left out of an activity after fewer than 5 of them in the log, "
            "when so few are not chance for one who works like the others.",
            "A worker who gets the harder cases looks slow here. Do not use a speed to "
            "judge a person.",
        ]
    parts += [
        f"`{pool}` keeps a number of units, because {why}."
        for pool, why in workers.kept.items()
    ]
    return "\n\n".join(parts) or "The log has no pool."


_CAUSES = {"busy": "Pool busy"}


def _waits_text(waits: Waits, simulated: Optional[Waits]) -> str:
    # A log without batches has no such cause
    shown = [
        cause
        for cause in CAUSES
        if cause != "batching" or any(each[cause] for each in waits.causes.values())
    ]

    def shares(of: Optional[Waits], name: str) -> List[str]:
        causes = {} if of is None else of.causes.get(name, {})
        return [f"{causes.get(cause, 0.0) / 3600:.3g}" for cause in shown]

    rows = []
    for name in sorted(waits.causes):
        rows.append((name, "log", *shares(waits, name)))
        if simulated is not None:
            rows.append((name, "run", *shares(simulated, name)))
    text = table(
        ("Activity", "Source", *(_CAUSES.get(each, each.title()) for each in shown)),
        rows,
    )
    intro = "The hours that cases waited before each activity, in total."
    first = [
        f"`{pool}` does not serve in the order of arrival. First: {_served(each)}."
        for pool, each in waits.priorities.items()
    ]
    return "\n\n".join([intro, text, *first])


def _served(priority: Priority) -> str:
    key = None if priority.key is None else priority.key.removeprefix(ITEM)
    levels: Dict[int, List[str]] = defaultdict(list)
    for (activity, value), level in priority.levels.items():
        parts = [] if activity is None else [activity]
        parts += [] if key is None else [f"{key} {value}"]
        levels[level].append(" with ".join(parts))
    return "; then ".join(listed(sorted(levels[level])) for level in sorted(levels))


def _field_name(row: Row) -> str:
    return f"{row.name} of {row.place}" if row.place else row.name


def fields_text(fields: Sequence[Row]) -> str:
    """A table of fields.

    Args:
        fields: How each one was written.
    """
    rows = []
    for each in fields:
        note = "; ".join(
            [*([f"follows {each.follows}"] if each.follows else []), *each.notes]
        )
        rows.append(
            (each.place or "every case", each.name, each.kind, each.written, note)
        )
    return table(("Record", "Field", "Kind", "Written as", "Note"), rows)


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
