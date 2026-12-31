"""What a plain flow needs for a task with more keys than a queue and a service: a `wait`,
a `batch`, several resources, named units, a patience, a `get`, a `put`, `vars` and a
service time that is worked out.

`plain.py` holds the flow, which does the work of an instance. `MoreSteps` holds what it
needs for these keys, worked out once for a run. `asker` makes the generator that takes an
instance through all that it waits for before it starts, when that is more than units or
one event. The steps and their order are those of `TaskRun`. As in `plain.py`, an
interrupt or an error is not dealt with here: a `Handover` says how far the instance is,
and a `TaskRun` goes on with it.
"""

from __future__ import annotations

import numbers
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from simpy import Interrupt, Process
from simpy.events import Condition

from desflow.builder.flow import Transfer, WaitNode, as_given
from desflow.builder.task import (
    _UNSET,
    Handover,
    TaskRun,
    TaskSpec,
    _branch_value,
    _CycleLimit,
    checked_place,
)
from desflow.core.expressions import Expression
from desflow.core.families import Reference
from desflow.resources.base import RankedQueue
from desflow.resources.resource import DynamicResource
from desflow.resources.units import UnitResource
from desflow.utils import is_finite
from desflow.values.models import Gen, has_generator
from desflow.values.runtime import RunStopped

if TYPE_CHECKING:
    from desflow.builder.plain import PlainFlow, PlainFlows, PlainTask
    from desflow.builder.runs import Parts
    from desflow.models.flow import Entity

_NOTHING: Dict[str, Any] = {}


# What a scope reads of an instance and of its run without a `TaskRun`
_READ_HERE: Dict[str, Callable[[Any], Any]] = {
    "now": lambda flow: flow.flows.env._now,
    "registry": lambda flow: flow.flows.env.registry,
    "resources": lambda flow: flow.flows.parts.run.holders.resources,
    "unit": lambda flow: None if flow.extras is None else flow.extras.unit,
    "item": lambda flow: None if flow.extras is None else flow.extras.item,
}


class TaskScope:
    """What the expressions of a plain task read. The attributes, the payload and the
    vars, which most of them read alone, are here, a few more names are read from the
    flow, and the first read of any other name makes the whole `Scope`."""

    __slots__ = ("_flow", "_whole", "attributes", "loops", "payload")

    def __init__(self, flow: "PlainFlow", attributes: Dict[str, Any], payload: Any):
        self._flow = flow
        self._whole: Any = None
        self.attributes = attributes
        self.payload = payload
        self.loops = _NOTHING

    def __getattr__(self, name: str) -> Any:
        read = _READ_HERE.get(name)
        if read is not None:
            return read(self._flow)
        if self._whole is None:
            self._whole = self._flow.scope()
        return getattr(self._whole, name)


# A name of its own is read in less time than an attribute of `object`
_new = object.__new__


class NamedScope(TaskScope):
    """A `TaskScope` of a task that may have `vars`."""

    __slots__ = ("names",)

    names: Dict[str, Any]


class Extras:
    """What an instance has that few plain instances have, which the expressions of its
    task can read or a `TaskRun` that takes over needs. An attribute is read from the
    class until it is set, so an instance pays for what it has alone.

    Attributes:
        item: The item the flow took from a store, which it keeps to its end.
        unit: The name and the speed of the unit that serves the instance.
        waits: What its `wait` gave.
        waiting: The requests and the child flows of a `wait` that was interrupted, by
            the name of the branch.
        won: The requests that its `wait` won, whose units it holds to its end.
        lost: The requests granted after its `wait` had ended, given back at its end.
        patience: The patience that is left, None without one.
        waits_since: When the present wait against the patience began.
        signalled: Whether its signal has fired.
    """

    item: Any = None
    unit: Optional[Dict[str, Any]] = None
    waits: Optional[Dict[str, Any]] = None
    waiting: Optional[Dict[str, Any]] = None
    won: Sequence[Any] = ()
    lost: Sequence[Any] = ()
    patience: Any = None
    waits_since: Optional[float] = None
    signalled = False

    def give(self, run: TaskRun) -> None:
        """Gives a `TaskRun` of the instance what it has.

        Args:
            run: The `TaskRun`.
        """
        run.flow.item = self.item
        run.unit = self.unit
        if self.waits is not None:
            run.waits = self.waits
        if self.waiting is not None:
            for name, event in self.waiting.items():
                if isinstance(event, Process):
                    run._children[name] = event
                else:
                    run._wait_events[name] = event
        if self.won or self.lost:
            run._wait_held, run._lost_requests = list(self.won), list(self.lost)
        run._patience_left, run._patience_since = self.patience, self.waits_since
        run._signalled = self.signalled

    def track(self, run: TaskRun) -> None:
        """Lists the requests of the `wait` as made by the `TaskRun` that takes over.

        Args:
            run: The `TaskRun`.
        """
        if run.spec.wait is None:
            return
        for request in (*self.won, *self.lost, *run._wait_events.values()):
            run._track(request)

    def end_wait(self) -> None:
        """Gives back the units of the `wait`, as `TaskRun._end_wait` does."""
        won, lost, self.won, self.lost = self.won, self.lost, (), ()
        for request in (*won, *lost):
            if request in request.resource.users:
                request.resource.release(request)


def extras_of(flow: "PlainFlow") -> Extras:
    """The `Extras` of an instance, made at the first call.

    Args:
        flow: The flow that runs it.
    """
    extras = flow.extras
    if extras is None:
        extras = flow.extras = Extras()
    return extras


# A time of a task: the function that gives it for an instance
_Time = Callable[["PlainFlow", NamedScope], Any]


def _never(transfer: Optional[Transfer], holders: Any) -> bool:
    """Whether a `get` or a `put` needs a `TaskRun`."""
    return transfer is not None and bool(
        not transfer.wait
        or isinstance(transfer.target, Reference)
        or transfer.filter is not None
        or holders.store_priority.get(transfer.store)
    )


def _knows(root: WaitNode, spec: TaskSpec, holders: Any) -> bool:
    """Whether a wait is for a time, a signal, a unit or a child flow, or for any or all
    of several."""
    if root.is_each or (
        root.is_group and (root.kind not in ("any", "all") or root.name is not None)
    ):
        return False
    if root.is_group and not root.children:
        return False  # an empty group ends at once, after the other events of that time
    for leaf in root.children if root.is_group else [root]:
        if leaf.is_group or leaf.is_each or isinstance(leaf.target, Reference):
            return False
        if leaf.kind == "timeout":
            if has_generator(leaf.target[1]):
                return False
        elif leaf.kind == "request":
            options = leaf.options
            if (
                spec.rank_of is not None
                or not _is_usual(holders.resources.get(leaf.target))
                or (
                    options is not None
                    and not (
                        (options.priority is None or type(options.priority) is int)
                        and (options.preempt is None or type(options.preempt) is bool)
                    )
                )
            ):
                return False
        elif leaf.kind == "task":
            if leaf.share_args or leaf.args is not None:
                return False
        elif leaf.kind != "signal":
            return False
    return True


def _knows_batch(spec: TaskSpec) -> bool:
    """Whether the `batch` of a task has numbers alone, and nothing else of the task waits
    before the start but for one unit."""
    batch = spec.batch
    assert batch is not None  # as `takes` has looked at
    return (
        type(batch.size) in (int, float)
        and is_finite(batch.size)
        and (batch.timeout is None or fixed_time(batch.timeout) is not None)
        and batch.close_when is None
        and spec.wait is None
        and spec.patience is None
        and spec.get is None
        and spec.rank_of is None
        and len(spec.resources) < 2
        # A member that another serves reads no service time, which gives them a value
        and not spec.service_reads
    )


def _is_usual(resource: Any) -> bool:
    """Whether the requests of a resource need no more than a rank."""
    return (
        type(resource) in (DynamicResource, UnitResource)
        and getattr(resource, "rank_of", None) is None
        and type(resource.put_queue) is RankedQueue
    )


def takes(spec: TaskSpec, parts: "Parts") -> bool:
    """Whether the keys that a task has beyond a queue and a service are known here.

    Args:
        spec: The task.
        parts: The run's parts.
    """
    if any(
        part is not None for part in (spec.open, spec.listen, spec.cancel, spec.seize)
    ):
        return False
    if spec.batch is not None and not _knows_batch(spec):
        return False
    if spec.vars_once or spec.on_start or spec.preempt_of is not None:
        return False
    if spec.wait is not None and (
        spec.patience is not None or not _knows(spec.wait.root, spec, parts.run.holders)
    ):
        return False
    if _never(spec.get, parts.holders) or _never(spec.put, parts.holders):
        return False
    run = parts.run.holders
    for direction, transfer in (("get", spec.get), ("put", spec.put)):
        if transfer is not None:
            held = run.stores if transfer.store is not None else run.containers
            holder = held.get(transfer.target)
            if (
                holder is None
                or getattr(holder, f"{direction}_rank_of", None) is not None
            ):
                return False
    for name in spec.resources:
        if isinstance(name, Reference) or not _is_usual(run.resources.get(name)):
            return False
    return True


# What a branch of a wait waits for
_FIXED, _TIME, _SIGNAL, _REQUEST, _TASK = range(5)
# A branch of a wait: its name, one of the kinds above, what makes its event, and the
# value of a time or the rank and the flag of a request
_Branch = Tuple[Optional[str], int, Any, Any]


def _event_of(branch: _Branch, flows: "PlainFlows") -> Callable[["PlainFlow"], Any]:
    """The function that makes the event of a branch that waits for a time that is a
    number, for a signal or for a unit.

    Args:
        branch: The branch.
        flows: The plain flows of the run.
    """
    _, kind, what, given = branch
    if kind == _FIXED:
        timeout = flows.env.timeout
        return lambda _flow: timeout(what, given)
    if kind == _REQUEST:
        return partial(_asked, what, given)
    signals = flows.parts.run.signals.made
    return lambda _flow: signals[what].wait()


def _joined(
    branches: List[_Branch], joins: Any, limited: List[Any], flows: "PlainFlows"
) -> Callable[["PlainFlow"], Any]:
    """The function that makes the event of a wait with several branches. It gives None
    when a line it would wait in has a limit, which a `TaskRun` asks for.

    Args:
        branches: The branches.
        joins: Whether any or all of them end the wait, as SimPy asks for it.
        limited: The resources whose line can have a limit.
        flows: The plain flows of the run.
    """
    env, events = flows.env, [_event_of(branch, flows) for branch in branches]

    def join(flow: "PlainFlow") -> Any:
        for resource in limited:
            if resource._line_limit() is not None:
                return None
        return Condition(env, joins, [make(flow) for make in events])

    return join


def _asked(request_of: Any, given: Tuple[Any, bool], flow: "PlainFlow") -> Any:
    """A request of a wait.

    Args:
        request_of: The function that makes it.
        given: Its rank, and whether it may preempt.
        flow: The flow that waits.
    """
    request, entity = request_of(*given), flow.entity
    request.asked, request.entity_key = given, entity.key
    request.attributes = entity.attributes
    return request


class MoreSteps:
    """What the instances of a task need for these steps, worked out once for a run.

    Args:
        task: The task.
        flows: The plain flows of the run.
    """

    __slots__ = (
        "asks",
        "asks_units",
        "resources",
        "has_units",
        "ranks",
        "wait",
        "is_alone",
        "first",
        "pause",
        "joins",
        "holds",
        "limited",
        "wait_label",
        "left",
        "patience",
        "get",
        "takes_store",
        "get_label",
        "put",
        "put_label",
        "time",
        "reads_vars",
        "vars",
        "finish_vars",
        "takes_item",
        "takes_wait",
        "has_vars",
        "batch",
        "batch_name",
        "open_batches",
    )

    def __init__(self, task: "PlainTask", flows: "PlainFlows"):
        spec, values = task.spec, flows.values
        holders = flows.parts.run.holders
        # Each resource, with the functions of its requests and its releases, which SimPy
        # makes again at every read, and whether the next task keeps its unit
        self.resources = [
            (
                resource,
                f"resource.{name}",
                resource.request,
                resource.release,
                name in spec.keep,
            )  # type: ignore[union-attr]
            for name, resource in (
                (name, holders.resources[name])  # type: ignore[index]
                for name in spec.resources
            )
        ]
        self.ranks = spec.rank_of is not None and bool(spec.resources)
        asked = [resource for resource, *_ in self.resources]
        self.wait: List[_Branch] = []
        # Whether the wait has one branch, and else how the branches are joined
        self.is_alone, self.joins = False, Condition.any_events
        self.wait_label: Optional[str] = None
        if spec.wait is not None:
            root = spec.wait.root
            if root.is_group:
                if root.kind == "all":
                    self.joins = Condition.all_events
            else:
                self.is_alone = True
                self.wait_label = {
                    "timeout": "timeout",
                    "request": f"resource.{root.target}",
                }.get(root.kind, f"{root.kind}.{root.target}")
            for leaf in root.children if root.is_group else [root]:
                self.wait.append(self._branch(leaf, task, flows))
                if leaf.kind == "request":
                    asked.append(holders.resources[leaf.target])
        # The resources whose units the wait asks for
        self.holds = asked[len(self.resources) :]
        # Those of them whose line can have a limit, which can change during the run
        self.limited = [
            resource
            for resource in self.holds
            if getattr(resource, "_limit_val", None) is not None
            or resource.put_queue.maxlen is not None
        ]
        self.has_units = any(isinstance(resource, UnitResource) for resource in asked)
        # The patience, when it is a number, and else the function that gives it
        self.left: Any = None
        self.patience: Optional[Callable[["PlainFlow"], Any]] = None
        if isinstance(spec.patience, numbers.Real):
            self.left = as_given(spec.patience)
        elif spec.patience is not None:
            self.patience = lambda flow: flow.whole()._patience()
        self.get = self.put = None  # type: Optional[Callable[..., Any]]
        self.get_label = self.put_label = ""
        self.takes_store = spec.get is not None and spec.get.store is not None
        if spec.get is not None:
            self.get = _transfer(spec.get, True, holders)
            self.get_label = f"get.{spec.get.target}"
        if spec.put is not None:
            self.put = _transfer(spec.put, False, holders)
            self.put_label = f"put.{spec.put.target}"
        self.time: Optional[_Time] = None
        if spec.service_id is None and spec.service_time is not None:
            given = spec.service_time_of or spec.service_time
            self.time = _time_of(given, spec, "service_time", values)
        self.reads_vars = self.time is not None and bool(spec.service_reads)
        self.vars = [(name, values.reader(value)) for name, value in spec.vars.items()]
        self.finish_vars = [
            (name, values.reader(value)) for name, value in spec.finish_vars.items()
        ]
        self.takes_item = "item" in spec.declared and spec.get is not None
        self.takes_wait = "wait" in spec.declared and spec.wait is not None
        self.has_vars = bool(spec.vars or spec.finish_vars)
        # The batch it joins, and the batches open in the run
        self.batch = spec.batch
        self.batch_name = (
            spec.name if spec.batch is None else spec.batch.name or spec.name
        )
        self.open_batches = flows.parts.run.open_batches
        # Whether an instance waits for more, before it starts, than one thing, one unit
        # and one `get`, one after another
        self.asks = (
            self.ranks
            # `plain.py` looks for the speed of a unit in one request alone
            or bool(self.wait and self.holds and self.has_units)
            or not all(
                self.is_alone or kind in (_FIXED, _SIGNAL, _REQUEST)
                for _, kind, _, _ in self.wait
            )
            or len(self.resources) > 1
            or spec.patience is not None
            # A line that can be full is looked at when the wait has ended
            or (bool(self.wait) and task.has_limit)
        )
        # Whether it waits for several units alone, one after another, with a fixed rank
        self.asks_units = len(self.resources) > 1 and not (
            self.ranks or self.wait or spec.patience is not None or spec.get is not None
        )
        # The function that makes the event of a wait for one thing, or for times that
        # are numbers, signals and units, for `plain.py`, and the time when it waits for one
        # such time alone
        self.first: Optional[Callable[["PlainFlow"], Any]] = None
        self.pause: Any = None
        if self.wait and not self.asks and not self.is_alone:
            self.first = _joined(self.wait, self.joins, self.limited, flows)
        elif self.wait and not self.asks:
            _, kind, what, given = self.wait[0]
            timeout = flows.env.timeout
            if kind == _FIXED:
                self.pause = what
                self.first = lambda _flow: timeout(what, given)
            elif kind == _SIGNAL:
                signals = flows.parts.run.signals.made
                self.first = lambda _flow: signals[what].wait()
            elif kind == _TASK:
                self.first = lambda flow: flows.start_child(what, flow)
            else:
                self.asks = True

    @staticmethod
    def _branch(leaf: WaitNode, task: "PlainTask", flows: "PlainFlows") -> _Branch:
        """What the steps need of one branch of the wait."""
        spec, holders = task.spec, flows.parts.run.holders
        if leaf.kind == "timeout":
            given, value = leaf.target
            seconds = fixed_time(given)
            if seconds is not None:
                return leaf.name, _FIXED, seconds, value
            return (
                leaf.name,
                _TIME,
                _time_of(given, spec, "timeout", flows.values),
                value,
            )
        if leaf.kind == "signal":
            return leaf.name, _SIGNAL, leaf.target, None
        if leaf.kind == "task":
            return leaf.name, _TASK, leaf.target, None
        rank, preempt = task.priority, task.preempt
        options = leaf.options
        if options is not None:
            # As `TaskRun._rank_on` and `_preempt` read them
            if options.priority is not None or options.mapping:
                rank = options.priority or 0
            if options.preempt is not None or options.mapping:
                preempt = options.preempt is not False
        return (
            leaf.name,
            _REQUEST,
            holders.resources[leaf.target].request,
            (rank, preempt),
        )  # type: ignore[union-attr]

    @staticmethod
    def needed(spec: TaskSpec, parts: "Parts") -> bool:
        """Whether a task has one of the keys that only these steps know.

        Args:
            spec: The task.
            parts: The run's parts.
        """
        resources = parts.run.holders.resources
        return bool(
            spec.wait is not None
            or spec.batch is not None
            or spec.patience is not None
            or spec.get is not None
            or spec.put is not None
            or spec.vars
            or spec.finish_vars
            or spec.rank_of is not None
            or len(spec.resources) > 1
            or (
                spec.service_time is not None
                and spec.service_id is None
                and fixed_time(spec.service_time) is None
            )
            or any(type(resources[name]) is UnitResource for name in spec.resources)  # type: ignore[index]
        )


def fixed_time(value: Any) -> Union[int, float, None]:
    """A time that is the same for every instance, or None for any other.

    Args:
        value: What a key of the task gives.
    """
    return value if type(value) in (int, float) and value >= 0 else None


def _time_of(value: Any, spec: TaskSpec, key: str, values: Any) -> _Time:
    """The function that gives a time of a task, as `TaskRun._place` does.

    Args:
        value: A number, an `Expression`, a generator or a function of the entity.
        spec: The task.
        key: The key the value was written under, for the message.
        values: The run's values.
    """
    name = spec.name
    if isinstance(value, Expression):
        return lambda _flow, scope: checked_place(value.evaluate(scope), name, key)  # type: ignore[arg-type]
    if isinstance(value, Gen):
        read = values.reader(value)
        return lambda _flow, scope: checked_place(read(scope), name, key)
    if callable(value):
        return lambda flow, _scope: checked_place(value(flow.entity), name, key)
    return lambda _flow, _scope: checked_place(value, name, key)


def branches_of(more: MoreSteps, events: Sequence[Any], joined: Any) -> Dict[str, Any]:
    """What a wait that has ended gave, as `TaskRun._record_branches` does.

    Args:
        more: What the task needs for its steps.
        events: The event of each branch.
        joined: The event that the instance waited on.
    """
    waits: Dict[str, Any] = {}
    for (name, kind, _, _), event in zip(more.wait, events):
        if name is None:
            continue
        if event is joined or not joined.ok:
            done = event.processed
        elif kind == _REQUEST:
            done = event.processed and event.ok
        else:
            done = event in joined.value
        waits[name] = {
            "done": done,
            "ok": event.ok if done else None,
            "value": _branch_value(event) if done else None,
        }
    return waits


def _settle(
    flow: "PlainFlow", more: MoreSteps, events: Sequence[Any], joined: Any
) -> None:
    """Notes what a wait with requests, or one that has failed, gave: the instance holds
    the units it won, and the other requests leave their lines, as
    `TaskRun._resolve_branch` does.

    Args:
        flow: The flow.
        more: What the task needs for its steps.
        events: The event of each branch.
        joined: The event that the instance waited on.
    """
    extras = extras_of(flow)
    if joined.ok and more.joins is Condition.all_events and not more.is_alone:
        # Every branch has ended, which is read from them when something asks
        flow.waited = events, joined
        won = [
            event for branch, event in zip(more.wait, events) if branch[1] == _REQUEST
        ]
        for request in won:
            request.asked = request.priority, request.preempt
        extras.won = won
        return
    extras.waits = branches_of(more, events, joined)
    won, lost = [], []
    for (_, kind, _, asked), event in zip(more.wait, events):
        if kind != _REQUEST:
            continue
        event.asked = asked
        if event.processed and event.ok:
            won.append(event)
            continue
        event.cancel()
        if event.triggered and event in event.resource.users:
            lost.append(event)
    extras.won, extras.lost = won, lost


def _transfer(transfer: Transfer, is_get: bool, holders: Any) -> Callable[..., Any]:
    """The function that makes the event of a `get` or a `put`, as
    `TaskRun._transfer_event` does.

    Args:
        transfer: The `get` or the `put`.
        is_get: Whether it is the `get`.
        holders: The holders of the run.
    """
    name, amount, item = transfer.target, transfer.amount, transfer.item
    in_store = transfer.store is not None
    holder = holders.stores[name] if in_store else holders.containers[name]
    act = holder.get if is_get else holder.put
    is_fixed = in_store or type(amount) in (int, float)
    given = None if in_store else amount

    def make(flow: "PlainFlow", payload: Any) -> Any:
        if is_fixed:
            asked = given
            if in_store and not is_get:
                asked = payload if item is None else flow.whole()._generated(item)
        else:
            run = flow.whole()
            asked = transfer.amount_for(flow.task_id, run.upstream, run.scope())
        event = act(asked)
        event.entity_key = flow.entity.key
        event.holder_name = name
        return event

    return make


def _payload_before(flow: "PlainFlow") -> Any:
    """What `payload.<field>` reads: the payload of the task before."""
    if flow.before is None:
        return _NOTHING
    payload = flow.before[1]
    return payload if payload is None or isinstance(payload, dict) else {}


def give_back(flow: "PlainFlow", own: bool) -> None:
    """Gives back the units that the task before kept.

    Args:
        flow: The flow whose entity holds them.
        own: Whether only the units that this flow has asked for go back, because the
            child flows of an entity share what it holds.
    """
    entity = flow.entity
    held, entity.held = entity.held, {}
    for name, request in held.items():
        if own and request.proc is not flow.process:
            entity.held[name] = request
        else:
            request.resource.release(request)


def events_of(joined: Any, more: MoreSteps) -> Sequence[Any]:
    """The events of the wait that `MoreSteps.first` began, one for each branch.

    Args:
        joined: The event that `first` made.
        more: What the task needs for its steps.
    """
    return (joined,) if more.is_alone else joined._events  # type: ignore[no-any-return]


def note_wait(flow: "PlainFlow", more: MoreSteps, joined: Any) -> None:
    """Notes how the wait that `MoreSteps.first` began has ended.

    Args:
        flow: The flow that runs the instance.
        more: What the task needs for its steps.
        joined: The event that `first` made.
    """
    if more.holds:
        _settle(flow, more, joined._events, joined)
    else:
        flow.waited = events_of(joined, more), joined


def wait_ended(
    flow: "PlainFlow",
    more: MoreSteps,
    state: Handover,
    events: Sequence[Any],
    joined: Any,
) -> None:
    """Notes how the `wait` of an instance ended when something was raised in it, as
    `TaskRun._wait` does: with the failure of a branch, or else as it was, for a wait
    that begins again.

    Args:
        flow: The flow that runs the instance.
        more: What the task needs for its steps.
        state: What a `TaskRun` that goes on with it needs, which holds the error.
        events: The events made so far, one for each branch.
        joined: The event that it waited on, None when the error came before that.
    """
    state.waiting = True
    if not more.is_alone:
        state.begun = None  # what is left counts for a wait on a time alone
    error = state.thrown
    if joined is not None:
        if isinstance(error, Interrupt):
            if not more.is_alone and not joined.triggered:
                joined._remove_check_callbacks()
        elif isinstance(error, Exception) and not isinstance(error, _CycleLimit):
            _settle(flow, more, events, joined)
            state.failed = True
            return
    extras_of(flow).waiting = {
        str(branch[0]): event
        for branch, event in zip(more.wait, events)
        if branch[1] in (_REQUEST, _TASK)
    }


class _Stop(Exception):
    """A `TaskRun` goes on with the instance, and nothing has been raised in it."""


def named_scope(flow: "PlainFlow", entity: "Entity") -> NamedScope:
    """What the expressions of an instance read, with no vars yet. A class with an
    `__init__` takes longer to call than this.

    Args:
        flow: The flow that runs the instance.
        entity: Its entity.
    """
    scope = _new(NamedScope)
    scope._flow, scope._whole = flow, None
    scope.attributes, scope.payload = entity.attributes, _payload_before(flow)
    scope.loops, scope.names = _NOTHING, {}
    return scope


def draw_vars(
    flow: "PlainFlow", fields: List[Tuple[str, Any]], scope: NamedScope
) -> None:
    """Draws the `vars` or the `finish_vars` in order, each seeing the ones before it.

    Args:
        flow: The flow that runs the instance.
        fields: The name and the function of each.
        scope: What they read, and where their values go.
    """
    names = flow.names = scope.names
    for name, read in fields:
        names[name] = read(scope)
        # Made again at the next read, with this name in it
        scope._whole = None


def keep_whole(flow: "PlainFlow", more: MoreSteps) -> None:
    """Leaves the values of an instance whose payload could not be made as a `TaskRun`
    has them then: the `vars` when all of them are drawn, and no other.

    Args:
        flow: The flow that runs the instance.
        more: What the task needs for its steps.
    """
    names = flow.names
    if names is not None:
        has_all = all(each in names for each, _ in more.vars)
        flow.names = {each: names[each] for each, _ in more.vars if has_all}


def arguments_of(
    flow: "PlainFlow", task: "PlainTask", more: Optional[MoreSteps]
) -> Dict[str, Any]:
    """The arguments that the function of a task declares, besides those by place.

    Args:
        flow: The flow that runs the instance.
        task: The task.
        more: What the task needs for its steps, or None.
    """
    given: Dict[str, Any] = {}
    if task.takes_entity:
        given["entity"] = flow.entity
    if task.takes_upstream:
        given["upstream"] = flow.upstream()
    if more is not None:
        if more.takes_item:
            given["item"] = extras_of(flow).item
        if more.takes_wait:
            given["wait"] = flow.waits()
    return given


def unit_of(
    flow: "PlainFlow", request: Any, requests: Optional[List[Any]]
) -> Union[int, float]:
    """Notes the named unit that serves an instance, the slowest of those it holds, as
    `TaskRun._note_unit` does, and gives its speed.

    Args:
        flow: The flow that runs the instance.
        request: Its request, when it has one resource and nothing else.
        requests: The requests of any other.
    """
    extras = extras_of(flow)
    if requests is None:
        if request is None:  # served by another member of its batch, which has noted it
            return 1
        unit = request.unit
    else:
        unit = None
        for each in (*requests, *extras.won) if extras.won else requests:
            held = each.unit
            if (
                held is not None
                and not each.freed
                and (unit is None or held.speed < unit.speed)
            ):
                unit = held
    if unit is None:
        return 1
    extras.unit = {"name": unit.name, "speed": unit.speed}
    return unit.speed  # type: ignore[no-any-return]


def release_all(entity: "Entity", more: MoreSteps, requests: List[Any]) -> None:
    """Gives back the units of an instance, the last first, but not those it keeps.

    Args:
        entity: Its entity.
        more: What the task needs for its steps.
        requests: Its requests, in the order of its resources.
    """
    for at in range(len(requests) - 1, -1, -1):
        resource, _, _, release, is_kept = more.resources[at]
        request = requests[at]
        if is_kept and request in resource.users:
            entity.held[resource.obj_id] = request
        else:
            release(request)


def leave_lines(flow: "PlainFlow", more: MoreSteps, requests: List[Any]) -> None:
    """Takes an instance whose patience has run out from the lines it waits in, and gives
    back what it holds, as `TaskRun._release` and `_renege` do.

    Args:
        flow: The flow that runs the instance.
        more: What the task needs for its steps.
        requests: The requests it has made, in the order of its resources.
    """
    for at in range(len(requests) - 1, -1, -1):
        resource, _, _, release, is_kept = more.resources[at]
        request = requests[at]
        request.cancel()
        if is_kept and request.triggered and request in resource.users:
            flow.entity.held[resource.obj_id] = request
        else:
            release(request)
    if flow.entity.held:
        give_back(flow, True)


def asker(flows: "PlainFlows") -> Callable[..., Any]:
    """The generator function that waits for all that an instance needs before it starts,
    for one run.

    Args:
        flows: The plain flows of the run.
    """
    env, timeout, run = flows.env, flows.env.timeout, flows.parts.run

    def ask(
        flow: "PlainFlow",
        task: "PlainTask",
        more: MoreSteps,
        requests: List[Any],
        # What an instance starts with, which costs no step of Python as a default
        got: bool = False,
        waiting: bool = False,
        is_reneged: bool = False,
        begun: Any = None,
        length: Any = None,
        pending: Any = None,
        left: Any = None,
        since: Any = None,
        thrown: Any = None,
        joined: Any = None,
        events: Sequence[Any] = (),
    ) -> Generator[Any, Any, Tuple[Optional[Handover], Any]]:
        """Takes an instance through its `wait`, its resources and its `get`, and adds
        its requests to `requests`.

        Returns None, or a `Handover` when a `TaskRun` goes on with it, and its rank.
        """
        entity, rank = flow.entity, task.priority
        try:
            left = more.left
            if more.patience is not None:
                left = more.patience(flow)
            if more.wait:
                flow.target, waiting, events = more.wait_label, True, []
                for resource in more.limited:
                    if resource._line_limit() is not None:
                        raise _Stop  # a line that can be full
                for _, kind, what, given in more.wait:
                    event: Any
                    if kind == _FIXED:
                        length, event = what, timeout(what, given)
                    elif kind == _SIGNAL:
                        event = run.signals.made[what].wait()
                    elif kind == _REQUEST:
                        event = _asked(what, given, flow)
                    elif kind == _TASK:
                        event = flows.start_child(what, flow)
                    else:
                        length = what(flow, named_scope(flow, entity))
                        event = timeout(length, given)
                    events.append(event)
                if more.is_alone:
                    # What is left counts for a wait on a time alone
                    joined, begun = event, env._now
                else:
                    joined = Condition(env, more.joins, events)
                yield joined
                if more.holds:
                    _settle(flow, more, events, joined)
                else:
                    flow.waited = events, joined
                waiting, joined, begun, length = False, None, None, None
            if more.ranks:
                try:
                    rank = flow.whole()._rank()
                except Exception:  # the task's failure, which a `TaskRun` finds again
                    rank = _UNSET
                    raise _Stop from None
            for resource, label, request_of, _, _ in more.resources:
                flow.target = label
                if resource._line_limit() is not None and resource.is_full():
                    raise _Stop  # it balks
                request = request_of(rank, task.preempt)
                request.entity_key = entity.key
                request.attributes = entity.attributes
                requests.append(request)
                if left is None:
                    yield request
                    continue
                since = env._now
                yield request | timeout(left)
                # As `TaskRun._waited` does
                left, since = max(0, left - (env._now - since)), None
                if not request.processed:
                    is_reneged = True
                    raise _Stop
            if more.get is not None:
                flow.target = more.get_label
                pending = more.get(flow, None)
                if left is None:
                    yield pending
                else:
                    since = env._now
                    yield pending | timeout(left)
                    left, since = max(0, left - (env._now - since)), None
                    if not pending.processed:
                        pending.cancel()
                        pending, is_reneged = None, True
                        raise _Stop
                if more.takes_store:
                    extras_of(flow).item = pending.value
                elif flow.extras is not None:
                    flow.extras.item = None
                got, pending = True, None
            if left is not None:
                extras_of(flow).patience = left
            return None, rank
        except _Stop:
            pass
        except (Exception, RunStopped) as error:  # an interrupt too
            thrown = error
        handed = Handover(
            None, thrown=thrown, begun=begun, work=length, reneged=is_reneged
        )
        handed.requests, handed.rank, handed.got = requests, rank, got
        handed.pending, handed.waiting = pending, waiting
        if waiting and thrown is not None:
            wait_ended(flow, more, handed, events, joined)
        if left is not None:
            extras = extras_of(flow)
            extras.patience, extras.waits_since = left, since
        return handed, rank

    return ask
