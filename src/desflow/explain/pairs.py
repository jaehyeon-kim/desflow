"""What `--verify` compares: each measure with its analytical value, or the reason
it is not compared.

The analysis gives a value only where the formulas cover it (`support.py`), so a
measure is compared where the analysis has a value, except a wait from Kingman's
formula with gaps that are not exponential, which is an approximation. Everywhere
else the row says "not compared", with the analysis's own reason, and an unstable
resource, which has no steady state, is not compared either. With scenario steps the
utilisation and the throughput are compared with the mean of the intervals, where no
work left in one interval moves the measure (`intervals.py`).
"""

from typing import Any, Dict, FrozenSet, List, NamedTuple, Optional

from desflow.explain import features
from desflow.explain.intervals import average_rate, average_utilization
from desflow.explain.models import VERIFY_HINT, Explanation, Graph
from desflow.explain.support import after

_UNSTABLE = "unstable: it has no steady state to compare with"
_STOPPED = (
    "run.stop can end a run before until, so a run has no fixed time to divide by"
)
_APPROX = "Kingman's formula approximates the wait when the gaps are not exponential"
_OPENING = (
    "it also starts entities at the start of the run (initial), which its rate does "
    "not count. Set a warm-up to compare the rest"
)


class Pair(NamedTuple):
    """One measure to compare.

    Attributes:
        node: The resource, task or arrival.
        measure: `utilization`, `queue_length`, `wait` or `throughput`.
        statistic: The statistic's name after `<sim_id>.stats.`.
        analytical: The analysis's value; None when it is not compared.
        scale: The factor that puts the statistic in the analysis's units.
        reason: Why it is not compared, where `analytical` is None; or, where it
            has a value, why a run has no reading for it.
        by_time: Whether the statistic is an average over time.
    """

    node: str
    measure: str
    statistic: str
    analytical: Optional[float]
    scale: float
    reason: Optional[str]
    by_time: bool = False


def pairs(
    explanation: Explanation,
    end: float,
    stopped: bool = False,
    start: float = 0.0,
    drain: Any = None,
    opening: FrozenSet[str] = frozenset(),
) -> List[Pair]:
    """Each measure to compare, per resource, per task and per arrival.

    Args:
        explanation: The analysis.
        end: The clock's reading at the end of the measured time.
        stopped: True when the model's `run.stop` can end a run before the end of
            the measured time, so no throughput has a time to be divided by.
        start: The clock's reading at the start of the measured time.
        drain: The model's `run.drain`.
        opening: The arrivals that start entities at the start of the measured time.

    Returns:
        List[Pair]: The measures.
    """
    graph = explanation.graph
    window = end - start
    held = _held(graph)
    families = {
        node.label
        for node in graph.nodes
        if node.kind == "resource" and features.RESOURCE_FAMILY in node.features
    }
    found: List[Pair] = []
    for r in explanation.resources:
        # A family publishes each member as `name[index]`; the first always exists
        base = f"resources.{r.name}" + ("[0]" if r.name in families else "")
        unstable = _UNSTABLE if r.status == "UNSTABLE" else None
        approx = _APPROX if r.method == "kingman_approx" else None
        busy, why = r.utilization, unstable or r.reason
        if explanation.intervals:
            busy, why = average_utilization(explanation, r.name, start, end, drain)
        found.append(
            _pair(
                r.name,
                "utilization",
                f"{base}.utilization_avg",
                busy,
                0.01,
                why,
            )
        )
        found.append(
            _pair(
                r.name,
                "queue_length",
                f"{base}.queue_length_avg",
                r.queue_length,
                1.0,
                unstable or approx or r.wait_reason,
            )
        )
    resources = {r.name: r for r in explanation.resources}
    for task, using in held.items():
        r = resources[using[0]]
        reason = "it holds several resources" if len(using) > 1 else r.wait_reason
        if r.method == "kingman_approx":
            reason = reason or _APPROX
        found.append(
            _pair(task, "wait", f"tasks.{task}.wait_mean", r.wait, 1.0, reason)
        )
    tasks = {t.name: t for t in explanation.tasks}
    for a in explanation.arrivals:
        rate, reason = a.rate, a.reason
        flow = after(graph, [f"arrival:{a.name}"])
        if explanation.intervals:
            names = [node.split(":", 1)[1] for node in flow]
            rate, reason = average_rate(explanation, a.name, names, start, end, drain)
        if stopped:
            reason = _STOPPED if explanation.intervals else reason or _STOPPED
        if a.name in opening:
            reason = reason or _OPENING
        if not flow:
            reason = reason or "it starts no task the graph shows"
        for node in [] if explanation.intervals else sorted(flow):
            task = node.split(":", 1)[1]
            if tasks[task].reason:
                reason = reason or f"task {task}: {tasks[task].reason}"
            for name in held.get(task, []):
                if resources[name].status == "UNSTABLE":
                    reason = reason or f"its flow passes unstable {name}"
        found.append(
            _pair(
                a.name,
                "throughput",
                f"flows.{a.name}.finished",
                rate,
                1.0 / window,
                reason,
            )
        )
    return found


def _pair(
    node: str,
    measure: str,
    statistic: str,
    value: Optional[float],
    scale: float,
    reason: Optional[str],
) -> Pair:
    if value is None and reason is None:
        reason = "the analysis has no value for it"
    analytical = None if reason else value
    plain = reason.removesuffix(VERIFY_HINT) if reason else None
    by_time = measure in ("utilization", "queue_length")
    return Pair(node, measure, statistic, analytical, scale, plain, by_time)


def _held(graph: Graph) -> Dict[str, List[str]]:
    """The resources each task holds, by task name."""
    held: Dict[str, List[str]] = {}
    for edge in graph.edges:
        if edge.kind == "uses":
            name = edge.source.split(":", 1)[1]
            held.setdefault(name, []).append(edge.target.split(":", 1)[1])
    return held
