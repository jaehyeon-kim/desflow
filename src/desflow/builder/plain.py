"""Flows through plain tasks, run in one compact generator.

A plain task asks for its units, works for a time, writes a payload and routes.
`TaskRun` runs a task with any keys, and what it keeps for the keys that a plain task has
not costs more than the work of the task. `PlainFlow` keeps what the same process written
by hand keeps, and gives the same records, draws and counts as `TaskRun`, in the same
order. The flow of an arrival begins in the step of the arrival (`PlainFlows.at_once`),
where SimPy would make an event for its start.

An instance does its work here. What it waits for before it starts, when that is more
than units or one event, such as a patience or a `wait` with branches, is in `steps.py`.

An instance that is interrupted in its service goes on here in the usual case
(`_served_on`). At any other interrupt, an error or a task that is not plain, a `TaskRun`
takes the flow over at the point it has reached (`Handover`).
"""

from __future__ import annotations

import collections
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import simpy
from simpy.events import URGENT
from simpy.exceptions import Interrupt
from simpy.resources.resource import Preempted

from desflow.builder.batches import BatchSeat, OpenBatch
from desflow.builder.flow import next_task
from desflow.builder.steps import (
    Extras,
    MoreSteps,
    NamedScope,
    TaskScope,
    arguments_of,
    asker,
    branches_of,
    draw_vars,
    events_of,
    extras_of,
    fixed_time,
    give_back,
    keep_whole,
    leave_lines,
    named_scope,
    note_wait,
    release_all,
    takes,
    unit_of,
    wait_ended,
)
from desflow.builder.task import (
    _NO_TIME_LEFT,
    _UNSET,
    NO_RECORD,
    Handover,
    TaskRun,
    TaskSpec,
    _InstantCycles,
    defuse,
)
from desflow.builder.task_checks import generator_expressions
from desflow.builder.tasks import constant_of, reads_arguments_alone
from desflow.core.environment import _jsonable
from desflow.core.expressions import ANY_NAME, Expression
from desflow.core.families import Reference
from desflow.core.statistics import _TYPICAL
from desflow.models.flow import Entity, Upstream
from desflow.values.check import generators_in
from desflow.values.models import Gen
from desflow.values.runtime import RunStopped
from desflow.values.template import BoundPayload, Template

if TYPE_CHECKING:
    from desflow.builder.context import SimulationContext
    from desflow.builder.runs import Parts
    from desflow.builder.tasks import Tasks
    from desflow.core.environment import DynamicRealtimeEnvironment

# How many tasks a flow runs at one instant before a `TaskRun`, which counts them and
# names a loop that never ends, takes it over
_MOST_AT_ONE_INSTANT = 100
# How many templates are kept as known; a function that makes one at each call would add
# to them for ever
_MOST_TEMPLATES = 1_000
# How many tasks of a flow run before it has a process
_MOST_WITHOUT_A_PROCESS = 10
_NOTHING: Dict[str, Any] = {}
# A name of its own is read in less time than an attribute of `object`
_new = object.__new__
# How far an instance in `brief` is: it waits, it has started, its payload is there, and
# the payload is final
_ASKS, _STARTED, _CALLED, _MADE = range(4)
# The arguments a task's function may declare that a plain flow can give it
_GIVEN = frozenset(("entity", "upstream"))


# What `PlainFlows.draw_of` gives
_Draw = Tuple[Callable[..., Any], bool, bool, Optional[Tuple[str, ...]]]


class PlainTask:
    """What the flows of a run need of one plain task, worked out once.

    Args:
        spec: The task.
        context: The context, for the arguments of the task's function.
        parts: The run's parts.
    """

    __slots__ = (
        "spec",
        "name",
        "numbers",
        "running",
        "resource",
        "request",
        "release",
        "limit",
        "has_limit",
        "waits_on",
        "priority",
        "preempt",
        "service",
        "seconds",
        "serves",
        "queues",
        "timed",
        "keep",
        "queued",
        "started",
        "resumed",
        "resumes",
        "of_service",
        "gone",
        "template",
        "draw",
        "last_template",
        "last_draw",
        "constant",
        "is_known",
        "function",
        "args",
        "takes_entity",
        "takes_upstream",
        "takes_more",
        "router",
        "routes",
        "rules",
        "always",
        "ends",
        "is_alone",
        "is_instant",
        "keeps",
        "rng",
        "acts",
        "sets",
        "spawns",
        "more",
        "runner",
        "tries_brief",
        "extra",
    )

    # The generator function of a flow that begins with the task, which `PlainFlows` sets
    runner: Callable[..., Any]
    # Whether `brief` runs the task once its function has given a mapping
    tries_brief: bool

    def __init__(self, spec: TaskSpec, context: "SimulationContext", parts: "Parts"):
        run, sim_id = parts.run, context.sim_id
        self.spec = spec
        self.name = name = spec.name
        self.numbers = run.instances_of(name)
        self.running: Dict[Any, None] = run.listed.setdefault(name, {})
        self.resource = (
            run.holders.resources[spec.resources[0]] if spec.resources else None  # type: ignore[index]
        )
        # SimPy makes each of these again at every read, in a call of its own
        self.request: Any = None if self.resource is None else self.resource.request
        self.release: Any = None if self.resource is None else self.resource.release
        self.waits_on = f"resource.{spec.resources[0]}" if spec.resources else None
        # The longest line that the resource takes, which can change while the run goes on
        self.limit = getattr(self.resource, "_limit_val", None)
        self.has_limit = self.limit is not None or (
            self.resource is not None and self.resource.put_queue.maxlen is not None
        )
        self.priority = 0 if spec.priority is None else spec.priority
        self.preempt = bool(spec.preempt)
        self.service: Optional[str] = None
        # Its service time when that is a number
        self.seconds = None if spec.service_id else fixed_time(spec.service_time)
        self.serves, self.timed = spec.has_service, spec.timed
        self.queues = spec.queues
        # The resource whose unit the next task keeps
        self.keep = spec.resources[0] if spec.resources and spec.keep else None
        of_service: Dict[str, Any] = {}
        if spec.service_id is not None:
            self.service = f"{sim_id}.service.{spec.service_id}"
            of_service = {
                "path_id": self.service,
                "sim_id": sim_id,
                "service": spec.service_id,
            }
        self.queued = {**of_service, "status": "queued"}
        self.started = {**of_service, "status": "started"}
        self.resumed = {**of_service, "status": "resumed"}
        self.of_service = of_service
        # Whether an instance that is interrupted in its service goes on in `_served_on`
        self.resumes = spec.on_interrupt == "resume" and spec.on_interrupt_run is None
        # The record of one whose patience ran out, when the flow ends with it
        self.gone = None if spec.on_renege else {**of_service, "status": "reneged"}
        # A function that returns a name is called each time, as the name can change
        self.template = getattr(spec.user_func, "only_template", None)
        # The function that makes its payload (`PlainFlows.draw_of`)
        self.draw: Optional[_Draw] = None
        # The template that its function gave last, which is mostly the same one, and the
        # function that makes the payload of that
        self.last_template: Optional[Template] = None
        self.last_draw: Optional[_Draw] = None
        self.constant: Optional[Dict[str, Any]] = getattr(
            spec.user_func, "only_constant", None
        )
        if self.constant is None and self.template is None:
            self.constant = constant_of(spec.user_func)
        # Whether the same payload can be written each time without a look at it
        self.is_known = self.constant is not None and all(
            type(name) is str
            and name.isascii()
            and (type(value) in (str, int, bool) or value is None)
            for name, value in self.constant.items()
        )
        self.function = spec.user_func
        self.args = parts.tasks.args_for(context)
        self.takes_entity = "entity" in spec.declared
        self.takes_upstream = "upstream" in spec.declared
        # Whether it takes more than the entity
        self.takes_more = (
            self.takes_upstream
            or ("item" in spec.declared and spec.get is not None)
            or ("wait" in spec.declared and spec.wait is not None)
        )
        self.router = router = spec.router
        self.routes = router._function
        # Each condition that reads the entity alone, with its function and its task
        self.rules: Optional[List[Tuple[Expression, Callable[..., Any], str]]] = None
        compared = [rule.compared() for rule, _ in router._when]
        if compared and None not in compared:
            self.rules = [
                (rule, holds, then)
                for (rule, then), holds in zip(router._when, compared)
                if holds is not None
            ]
        # The one task that follows, when the rules are its name alone
        self.always = (
            router._default
            if router._function is None and not router._when and not router.weighted
            else None
        )
        # Whether the flow ends here, with nothing left to do
        self.ends = spec.only_ends
        # Whether nothing but its record holds a payload that was made for it
        self.is_alone = self.ends and spec.put is None
        self.acts = any(
            (
                spec.signal is not None,
                spec.interrupt is not None,
                spec.spawn is not None,
                spec.resume is not None,
                spec.attribute_changes,
                spec.activate,
                spec.deactivate,
            )
        )
        # The attributes it sets, when that is all it does and each has one value
        self.sets: Optional[Dict[str, Any]] = None
        if spec.attribute_changes and not spec.set_generated:
            if not any(
                (
                    spec.signal,
                    spec.interrupt,
                    spec.spawn,
                    spec.resume,
                    spec.activate,
                    spec.deactivate,
                )
            ):
                self.sets = spec.attribute_changes
        # Whether `PlainFlow.act` knows all that it does once it has finished
        spawn = spec.spawn
        self.spawns = not (
            spec.interrupt
            or spec.resume
            or spec.set_generated
            or isinstance(spec.signal, Reference)
            or (
                spawn is not None
                and (type(spawn["count"]) is not int or spawn.get("args") is not None)
            )
        )
        # What its instances need when they do their work in `steps.py`
        self.more: Optional[MoreSteps] = None
        # Whether that is more than a wait, a batch, several resources and a time
        self.extra = False
        # Whether an instance does all its work in one step, with no code of the user that
        # could tell that no process runs it. A task that starts other work can only be
        # the last one, because that work comes after the rest of the flow
        self.is_instant = (
            spec.at_once
            and (
                self.template is not None
                or self.constant is not None
                or (not self.takes_more and reads_arguments_alone(spec.user_func))
            )
            and (
                router.ends
                or (
                    (not self.acts or self.sets is not None)
                    and (self.routes is None or reads_arguments_alone(self.routes))
                )
            )
            # `running` counts the instance itself, which only a process has listed
            and not _counts_instances(spec, self.template)
        )
        # Whether a generator reads the payloads of the task
        self.keeps = context.values.keeps(name)
        self.rng = run.routes.get(name)


def _is_plain(spec: TaskSpec, parts: "Parts") -> bool:
    """Whether a task has only the keys that a plain flow knows, in a run that needs no
    more of it."""
    ends, name = parts.ends, spec.name
    if (
        spec.on
        or spec.set_args
        or callable(spec.priority)
        or any(
            part is not None
            for part in (
                spec.subscribe,
                spec.balk,
                spec.decide,
                spec.key,
                spec.key_field,
                spec.fail,
                spec.release,
                spec.skill,
            )
        )
        or not takes(spec, parts)
    ):
        return False
    if (
        parts.tasks.gates.get(name)
        or name in ends.ended
        or name in ends.tracked
        or name in ends.whole_flow
        or ends.flow_waiters.get(name)
        or name in parts.run.held
    ):
        return False
    given = set(spec.declared)
    known = getattr(spec.user_func, "only_template", None) is not None or hasattr(
        spec.user_func, "only_constant"
    )
    if not known and not parts.tasks.takes_context:
        # The first argument is the task's id
        given = set(list(spec.declared)[1:])
        if given - _GIVEN - {"item", "wait"}:
            return False
    return known or not (
        ("item" in given and spec.get is None)
        or ("wait" in given and spec.wait is None)
    )


def _counts_instances(spec: TaskSpec, template: Optional[Template]) -> bool:
    """Whether an expression of a task reads `running(...)`.

    Args:
        spec: The task.
        template: The template of its payload, or None.
    """
    read = [each.expression for each in spec.expressions]
    if any(expression.references["running"] for expression in read):
        return True
    payload = None if template is None else template.payload
    return any(
        Expression(text, names=ANY_NAME).references["running"]
        for _, generator in generators_in(payload, (Gen,))
        for text in generator_expressions(generator)
    )


def _is_brief(task: PlainTask) -> bool:
    """Whether `brief` knows all that an instance of a task does: it waits at most for a
    time, a signal, another flow, a `get` and a `put`, and the flow ends with it."""
    more = task.more
    return (
        task.ends
        and not task.acts
        and not task.serves
        and task.resource is None
        and (
            more is None
            or not (
                more.resources
                or more.holds
                or more.has_vars
                or more.batch is not None
                or more.left is not None
                or more.patience is not None
            )
        )
    )


class PlainFlow:
    """One flow while its tasks are plain. It stands in the lists of running instances
    as the instance it runs now, as a `TaskRun` does. Made with `starting`. Most of what
    it holds is read from the class until it is set, so that a flow costs little to make.
    """

    flows: "PlainFlows"
    task: PlainTask
    entity: Entity
    task_id: Any
    first: str
    # The id and the payload of the task before
    before: Optional[Tuple[Any, Any]] = None
    # What the task that spawned the entity handed on, for the first task alone
    handed: Optional[Upstream] = None
    # What the instance waits on now, read as `process.target`
    target: Optional[str]
    # The instance that has taken the flow over
    run: Optional[TaskRun] = None
    process: Any
    # Whether one instance has stopped and the next has not started
    is_between = False
    # Whether the instance is a plain flow's, for `OpenBatch`
    is_plain = True
    # Whether another flow of the entity waits for this one, which ends with its last
    # payload and does not end the entity
    is_child: bool
    # The events of the `wait` that the instance has ended, and the one it waited on
    waited: Optional[Tuple[Sequence[Any], Any]] = None
    # Its place in a batch, until it has finished
    seat: Optional[BatchSeat] = None
    # The values of its `vars` and `finish_vars`, None before they are drawn
    names: Optional[Dict[str, Any]] = None
    # What the instance has beyond this, when its work is done in `steps.py`
    extras: Optional[Extras] = None

    @classmethod
    def starting(
        cls, flows: "PlainFlows", task: PlainTask, entity: Entity
    ) -> "PlainFlow":
        """A new flow. A class with an `__init__` takes longer to call than this.

        Args:
            flows: The plain flows of the run.
            task: The first task.
            entity: The entity that goes through the tasks.
        """
        flow = _new(cls)
        flow.flows = flows
        flow.task = task
        flow.entity = entity
        flow.task_id = next(task.numbers)
        flow.first = task.name
        # Python sets and reads these, which each flow needs, in half the time when the
        # class has no value of the same name
        flow.target = flow.process = None
        flow.is_child = False
        return flow

    @property
    def flow(self) -> "PlainFlow":
        """What holds the process, as `TaskRun.flow` does."""
        return self

    @property
    def spec(self) -> TaskSpec:
        """The task that runs now."""
        return self.task.spec

    @property
    def parts(self) -> "Parts":
        """The parts of the run, for `BatchSeat`."""
        return self.flows.parts

    @property
    def env(self) -> "DynamicRealtimeEnvironment":
        """The environment, for `BatchSeat`."""
        return self.flows.env

    @property
    def unit(self) -> Optional[Dict[str, Any]]:
        """The name and the speed of the unit that serves the instance, which a batch
        gives its other members."""
        return None if self.extras is None else self.extras.unit

    @unit.setter
    def unit(self, unit: Optional[Dict[str, Any]]) -> None:
        """Keeps what serves the instance.

        Args:
            unit: The name and the speed of the unit, or None for no unit.
        """
        if unit is not None:
            extras_of(self).unit = unit

    def tell_started(self) -> None:
        """Publishes and counts that the instance has started, for its batch."""
        task, env, seat = self.task, self.flows.env, self.seat
        env.publish_known(self.entity.key, task.started, task.name, self.task_id, True)
        stats = env.stats
        if stats._rank and seat is not None and seat.queued_at is not None:
            seat.started_at = env._now
            if stats._rank >= _TYPICAL:
                seat.waited = stats._flow_waited(task.name, env._now - seat.queued_at)

    @property
    def is_unlisted(self) -> bool:
        """Whether an instance runs that no list of its task has yet."""
        return self.run is None and not self.is_between

    def upstream(self) -> Optional[Upstream]:
        """What the task before handed on."""
        if self.before is None or self.handed is not None:
            return self.handed
        entity = self.entity
        return Upstream(self.before[0], entity.key, entity.attributes, self.before[1])

    def waits(self) -> Any:
        """What the `wait` of the instance gave, by the name of the branch."""
        if self.waited is not None:
            assert self.task.more is not None  # it has a `wait`
            extras_of(self).waits = branches_of(self.task.more, *self.waited)
            self.waited = None
        return None if self.extras is None else self.extras.waits

    def whole(self, spec: Optional[TaskSpec] = None, task_id: Any = None) -> TaskRun:
        """A `TaskRun` of the instance that runs now, or of the next one.

        Args:
            spec: The task of the next one.
            task_id: Its instance id.
        """
        flows, now = self.flows, spec is None
        run = TaskRun(
            flows.context,
            flows.parts,
            self.task.spec if spec is None else spec,
            self.task_id if now else task_id,
            self.entity,
            self.upstream(),
            self.task.args,
            {},
            self.is_child,
        )
        run.flow.name = self.first
        run.flow.process = self.process
        if now and self.waited is not None:
            self.waits()
        extras = self.extras
        if now:
            run._target = self.target
            if extras is not None:
                extras.give(run)
            if self.names is not None:
                run.take_vars(self.names)
        elif extras is not None:
            run.flow.item = extras.item
        return run

    def act(self, payload: Any) -> None:
        """What the task that has finished does before the flow goes on, such as its
        `set` and its `spawn`.

        Args:
            payload: Its payload.
        """
        sets = self.task.sets
        if sets is not None:
            self.entity.attributes.update(sets)
            return
        # The instance does not run any more, as in `TaskRun`
        running_in: Dict[Any, Any] = self.flows.parts.run.running_in  # type: ignore[assignment]
        del running_in[self.process]
        try:
            if self.task.spawns:
                self._act_here(payload)
                return
            self._act_whole(payload)
        finally:
            running_in[self.process] = self

    def _act_whole(self, payload: Any) -> None:
        """Has a `TaskRun` do it, and notes whether the signal fired when it fails."""
        run = self.whole()
        try:
            run.act(payload)
        except BaseException:
            extras_of(self).signalled = run._signalled
            raise

    def _act_here(self, payload: Any) -> None:
        """What `TaskRun.act` does, for a task whose keys need no scope."""
        spec, entity, flows = self.task.spec, self.entity, self.flows
        if spec.signal is not None:
            flows.parts.run.signals.fire(spec.signal, True, payload, entity)
            extras_of(self).signalled = True
        if spec.spawn is not None:
            handed = Upstream(self.task_id, entity.key, entity.attributes, payload)
            flows.spawn(spec.spawn, entity, handed)
        if spec.attribute_changes:
            entity.attributes.update(spec.attribute_changes)
        if spec.activate:
            flows.parts.run.arrivals.set_arrivals(spec.activate, True)
        if spec.deactivate:
            flows.parts.run.arrivals.set_arrivals(spec.deactivate, False)

    def scope(self) -> Any:
        """What the expressions of the instance read now."""
        run = self.run if self.run is not None else self.whole()
        return run.scope()

    def _hand_over(self, state: Handover, hops: int, recent: List[str]) -> Any:
        """Has a `TaskRun` go on with the instance that runs now, and then with the rest
        of the flow, in this process.

        Args:
            state: How far the instance is.
            hops: How many tasks the flow has handed on to at this instant.
            recent: The last of them.
        """
        if state.after is None and state.unknown is None:
            self.task.running[self] = None  # the `TaskRun` takes it out
        run = self.run = self.whole()
        run.take_over(state, self)
        if self.seat is not None:
            run._seat, self.seat.run = self.seat, run
        if self.extras is not None:
            self.extras.track(run)
        run._cycles = _InstantCycles(self.flows.env, hops, recent)
        return run.run()

    def do(self, payload: Any) -> None:
        """What a task that has finished does before the flow goes on, in a flow that no
        process runs yet.

        Args:
            payload: Its payload.
        """
        if self.task.sets is not None:
            self.entity.attributes.update(self.task.sets)
        elif self.task.spawns:
            self._act_here(payload)
        else:
            self._act_whole(payload)

    def following(self, payload: Any) -> Optional[str]:
        """The task that follows, from the rules of the task that has finished.

        Args:
            payload: Its payload.
        """
        task, entity = self.task, self.entity
        router = task.router
        if task.rules is not None:
            fields = payload if type(payload) is dict else _fields(payload)
            for rule, compared, then in task.rules:
                try:
                    holds = compared(entity.attributes, fields)
                except Exception:
                    # Which looks further, and names the condition
                    scope = TaskScope(self, entity.attributes, fields)
                    holds = rule.evaluate(scope)  # type: ignore[arg-type]
                if holds:
                    return then
            return router._default
        handed = _new(Upstream)
        # `Upstream(...)` in less time, as the class has no other fields
        handed.task_id, handed.key = self.task_id, entity.key
        handed.attributes, handed.payload = entity.attributes, payload
        self.is_between = True
        if task.routes is not None:
            found = task.routes(handed)
        else:
            found = next_task(
                router,
                handed,
                task.rng,
                self.flows.env,
                scope=self.whole().scope(handed) if router.reads_scope else None,
            )
        self.is_between = False
        return found


def _taken(flow: PlainFlow, state: Handover, hops: int) -> Iterator[Any]:
    """The process of a flow that a `TaskRun` goes on with from its first step."""
    return (yield from flow._hand_over(state, hops, []))


def _goes_on(flow: PlainFlow, name: str, hops: int) -> Any:
    """The generator of a flow that goes on with a task that is not plain, or not a
    task, which a `TaskRun` refuses."""
    flows = flow.flows
    if name not in flows.parts.tasks.specs:
        return _taken(flow, Handover(None, started=True, unknown=name), hops)
    run = flow.whole(flows.parts.tasks.specs[name], flows._run.next_instance(name))
    run._cycles = _InstantCycles(flows.env, hops, [name])
    return run.run()


def _served_on(
    flow: PlainFlow, request: Any, begun: Any, work: Any, interrupt: Interrupt
) -> Generator[Any, Any, Tuple[Any, Any, Any, Optional[BaseException]]]:
    """Goes on with an instance that was interrupted in its service, to the end of the
    service: it asks again for the unit that it has lost, and is served for the time that
    is left, as `TaskRun` does under `on_interrupt: resume`.

    Args:
        flow: The flow that runs the instance.
        request: Its request, or None for a task with no resource.
        begun: When its service began.
        work: The time that the service takes.
        interrupt: The interrupt.

    Returns:
        Tuple[Any, Any, Any, Optional[BaseException]]: The request that it holds now, when
            its service began, the time that is left, and an error with which a `TaskRun`
            goes on from there.
    """
    task, entity, env = flow.task, flow.entity, flow.flows.env
    resource, name, number = task.resource, task.name, flow.task_id
    error: Optional[BaseException] = interrupt
    try:
        while True:
            assert error is not None
            if resource is not None and resource._line_limit() is not None:
                return request, begun, work, error  # it may balk
            cause = error.cause  # type: ignore[attr-defined]
            if type(cause) is Preempted:
                value = {
                    **task.of_service,
                    "status": "preempted",
                    "resource": cause.resource.obj_id,
                    "preempted_by": flow.flows._run.entity_key_of(cause.by),
                    "usage_since": cause.usage_since,
                }
            elif cause is None or type(cause) is str:
                value = {**task.of_service, "status": "interrupted", "cause": cause}
            else:
                return request, begun, work, error
            if request is not None and not (
                request.triggered
                and (
                    request.freed or (request in resource.users and not resource.down)  # type: ignore[union-attr]
                )
            ):
                request.cancel()
                task.release(request)
                request = None
            is_done = False
            if begun is not None:
                work -= env._now - begun
                begun, is_done = None, work <= _NO_TIME_LEFT
            env.publish_event(entity.key, value, name, number, None, False, True)
            if is_done:
                # The work ended at this instant, so it asks for no unit again
                return request, None, 0.0, None
            try:
                if request is None and resource is not None:
                    flow.target = task.waits_on
                    request = task.request(task.priority, task.preempt)
                    request.entity_key = entity.key
                    request.attributes = entity.attributes
                    yield request
                env.publish_known(entity.key, task.resumed, name, number)
                begun, flow.target = env._now, "service"
                yield env.timeout(work)
                return request, None, 0.0, None
            except Interrupt as another:
                error = another
    except (Exception, RunStopped) as failure:
        return request, begun, work, failure


def _fields(payload: Any) -> Any:
    """What `payload.<field>` reads of the payload of the task before."""
    return payload if payload is None or type(payload) is dict else _of(payload)


def _of(payload: Any) -> Dict[str, Any]:
    return payload if isinstance(payload, dict) else {}


def _runners(flows: "PlainFlows") -> Tuple[Callable[..., Any], Callable[..., Any]]:
    """The generator functions of the flows of a run, which read the parts of the run
    once for all of them: `go` for any flow, and `brief` for one instance of a task that
    `is_brief`. Python takes much longer to make a generator with as many variables as
    `go` has, which a short task pays for each of its instances.

    Args:
        flows: The plain flows of the run.
    """
    env, values, sample = flows.env, flows.values, flows.sample
    stats, publish, notify = env.stats, env.publish_event, env.notify_change
    publish_known, known_tasks = env.publish_known, flows._tasks
    drawn = flows._draws
    watchers = env.change_watchers
    # The registry keeps this mapping for the whole run
    configs = env.registry._configs
    state_of_run, stamp_of = flows.parts.run, env._get_iso_timestamp
    running_in: Dict[Any, Any] = state_of_run.running_in  # type: ignore[assignment]

    timeout, ask = env.timeout, asker(flows)

    def go(
        flow: PlainFlow,
        task: PlainTask,
        entity: Entity,
        hops: int = 0,
        # What an instance starts with. A default costs no step of Python, and most flows
        # have few tasks, so it is set again only before the next task
        request: Any = None,
        # The requests of a task that asks in `steps.py`, and the rank it asks with
        requests: Optional[List[Any]] = None,
        priority: Any = _UNSET,
        state: Optional[Handover] = None,
        # What the instance has done, for a `Handover`
        started: bool = False,
        called: bool = False,
        served: bool = False,
        is_final: bool = False,
        got: bool = False,
        # The event of a wait for one thing, while the instance waits for it
        joined: Any = None,
        # Its place in a batch, and whether it waits there
        seat: Optional[BatchSeat] = None,
        in_batch: bool = False,
        begun: Any = None,
        work: Any = None,
        pending: Any = None,
        speed: Any = 1,
        named: Optional[NamedScope] = None,
        payload: Any = None,
        made: bool = False,
        # The fields of the payload to look at before it is written, None for all
        unsure: Optional[Tuple[str, ...]] = None,
        # What `Statistics` would keep of the instance, which this flow alone needs: when
        # it queued and started, and its wait among the others
        queued_at: Any = None,
        started_at: Any = None,
        waited: Any = None,
        # What the flow keeps from one task to the next
        seen: Optional[TaskScope] = None,
        first: Any = None,
        is_first: bool = True,
    ) -> Iterator[Any]:
        """Takes an entity through its tasks and makes their records."""
        process, key = flow.process, entity.key
        generator, is_text = process._generator, type(key) is str
        instant = env._now
        # The last tasks of a flow that stays at one instant
        recent: List[str] = []
        if not entity.entered:  # as a spawned entity has when it is made
            entity.entered = True
            # As `entity_entered` does; a run that takes visits has no plain flow
            state_of_run.in_system += 1
            if stats._rank:
                stats.flow_started(entity.arrival)
        while True:
            name, number, resource = task.name, flow.task_id, task.resource
            more, extra, rank = task.more, task.extra, stats._rank
            if resource is not None and (
                resource.put_queue.maxlen is not None
                or (task.limit is not None and task.limit._value is not None)
            ):
                # A task that waits first asks when it has waited
                if (
                    task.spec.wait is None
                    and task.spec.batch is None
                    and resource.is_full()
                ):
                    # It balks, before it is queued
                    task.running[flow] = None
                    run = flow.run = flow.whole()
                    run.take_over(None, flow)
                    value = yield from run.run()
                    return value if is_first else first
            try:
                if task.queues:
                    only = env._only
                    if only is None or not is_text:
                        publish_known(key, task.queued, name, number, True)
                    else:
                        # What `publish_known` does, for the usual run with one sink
                        now = env._now
                        last = env._last_timestamp
                        buffer = only[0].buffer
                        buffer.append(
                            {
                                "stream_type": "event",
                                "sim_ts": now if type(now) is float else float(now),
                                "timestamp": (
                                    last[2]
                                    if last is not None
                                    and last[0] == now
                                    and last[1] is env.start_datetime
                                    else stamp_of(env.start_datetime, now)
                                ),
                                "key": key,
                                "task": name,
                                "instance": number,
                                "value": task.queued.copy(),
                            }
                        )
                        if len(buffer) >= only[2]:
                            env._flush_buffer(only[1])
                    if rank:
                        stats._flow_queued(name)
                        queued_at = env._now
                if more is not None and more.asks:
                    requests, priority = [], task.priority
                    if more.asks_units:
                        for each, label, request_of, _, _ in more.resources:
                            flow.target = label
                            if each._line_limit() is not None and each.is_full():
                                state = Handover(None)  # it balks
                                break
                            asked = request_of(priority, task.preempt)
                            asked.entity_key = key
                            asked.attributes = entity.attributes
                            requests.append(asked)
                            yield asked
                    else:
                        state, priority = yield from ask(flow, task, more, requests)
                        got = state is None
                else:
                    if more is None:
                        pass
                    elif more.first is not None:
                        flow.target, begun, work = more.wait_label, env._now, more.pause
                        joined = more.first(flow)
                        if joined is None:
                            state = Handover(None)  # a line that can be full
                            state.waiting = True
                        else:
                            yield joined
                            note_wait(flow, more, joined)
                        joined = begun = work = None
                    elif more.batch is not None:
                        flow.target = "batch"
                        # `BatchSeat(flow, queued_at)` in less time
                        seat = flow.seat = _new(BatchSeat)
                        seat.run, seat.queued_at = flow, queued_at
                        seat.started = seat.owes_resume = seat.served = False
                        seat.event = seat.started_at = seat.waited = None
                        batch = more.open_batches.get(more.batch_name)
                        if batch is None:
                            if more.batch.timeout is None:
                                # What `seat.open` does for a batch with no timer
                                batch = more.open_batches[more.batch_name] = OpenBatch(
                                    more.batch_name,
                                    more.batch.size,
                                    env._now,
                                    more.open_batches,
                                )
                            else:
                                batch = seat.open(more.batch.size, more.batch.timeout)
                        # `join`, `ready` and `wait_event` of the seat, for a batch that
                        # its size and its timeout alone close
                        seat.batch, members = batch, batch.members
                        members.append(seat)
                        in_batch = True
                        if len(members) >= batch.size:
                            batch.close()
                        while not batch.finished and (
                            not batch.closed or batch.leader is not seat
                        ):
                            seat.event = env.event()
                            yield seat.event
                        in_batch, served = False, batch.finished
                        seat.served = served
                        if (
                            task.has_limit
                            and resource is not None
                            and not served
                            and resource._line_limit() is not None
                            and resource.is_full()
                        ):
                            state = Handover(None)  # it balks
                    if resource is not None and not served and state is None:
                        flow.target = task.waits_on
                        request = task.request(task.priority, task.preempt)
                        request.entity_key = key
                        request.attributes = entity.attributes
                        yield request
                if extra and state is None and more.get is not None and not got:  # type: ignore[union-attr]
                    assert more is not None  # as `extra` says
                    flow.target = more.get_label
                    pending = more.get(flow, None)
                    yield pending
                    if more.takes_store:
                        extras_of(flow).item = pending.value
                    elif flow.extras is not None:
                        flow.extras.item = None
                    got, pending = True, None
                if state is None:
                    if extra and more.has_units:  # type: ignore[union-attr]
                        speed = unit_of(flow, request, requests)
                    started = True
                    if seat is not None:
                        if not seat.started:
                            assert seat.batch is not None  # which it leaves at its end
                            seat.batch.announce()
                        started_at, waited = seat.started_at, seat.waited
                    elif task.timed:
                        only = env._only
                        if only is None or not is_text:
                            publish_known(key, task.started, name, number, True)
                        else:
                            # What `publish_known` does, for the usual run with one sink
                            now = env._now
                            last = env._last_timestamp
                            buffer = only[0].buffer
                            buffer.append(
                                {
                                    "stream_type": "event",
                                    "sim_ts": now if type(now) is float else float(now),
                                    "timestamp": (
                                        last[2]
                                        if last is not None
                                        and last[0] == now
                                        and last[1] is env.start_datetime
                                        else stamp_of(env.start_datetime, now)
                                    ),
                                    "key": key,
                                    "task": name,
                                    "instance": number,
                                    "value": task.started.copy(),
                                }
                            )
                            if len(buffer) >= only[2]:
                                env._flush_buffer(only[1])
                        if rank:
                            started_at = env._now
                            if queued_at is None:
                                stats._flow_queued(name)
                                queued_at = started_at
                            if rank >= _TYPICAL:
                                waited = stats._flow_waited(
                                    name, started_at - queued_at
                                )
                    if entity.held:
                        give_back(flow, flow.is_child)
                    template, bound = task.template, None  # type: Any, Any
                    if template is not None:
                        draw, payload = task.draw, template
                    elif task.constant is not None:
                        draw, payload = None, task.constant.copy()
                        made = task.is_alone and not flow.is_child
                        if task.is_known:
                            unsure = ()
                    else:
                        draw = None
                        args = task.args
                        try:
                            if task.takes_more:
                                payload = task.function(
                                    number, *args, **arguments_of(flow, task, more)
                                )
                            elif args:
                                if task.takes_entity:
                                    payload = task.function(
                                        number, *args, entity=entity
                                    )
                                else:
                                    payload = task.function(number, *args)
                            # The usual function, in a call that makes no tuple and no mapping
                            elif task.takes_entity:
                                payload = task.function(number, entity=entity)
                            else:
                                payload = task.function(number)
                        except Exception as error:  # the task's failure
                            state = Handover(request, started=True, unmade=error)
                        kind = type(payload)
                        if kind is dict and task.tries_brief:
                            task.runner, task.tries_brief = flows._brief, False
                        if kind is Template or (
                            kind is not dict
                            and isinstance(payload, (Template, BoundPayload))
                        ):
                            if kind is not Template and isinstance(
                                payload, BoundPayload
                            ):
                                bound, template = payload, payload.template
                            else:
                                template = payload
                            if template is task.last_template:
                                draw = task.last_draw
                            else:
                                known = drawn.get(id(template))
                                draw = task.last_draw = (
                                    flows.draw_of(template)
                                    if known is None
                                    else known[1]
                                )
                                task.last_template = template
                        if payload is NO_RECORD or (
                            template is not None and draw is None
                        ):
                            state = Handover(request, started=True, result=payload)
                            # The template may read the payload before, from now on
                            task.keeps = True
                    called = True
                if state is None and task.serves and not served:
                    work = task.seconds
                    if work is None:
                        if task.service is not None:
                            work = sample(configs[task.service])
                        else:
                            named = named_scope(flow, entity)
                            if more.reads_vars:  # type: ignore[union-attr]
                                draw_vars(flow, more.vars, named)  # type: ignore[union-attr]
                            work = more.time(flow, named)  # type: ignore[union-attr,misc]
                    begun, flow.target = env._now, "service"
                    broken: Optional[Interrupt] = None
                    try:
                        yield timeout(work if speed == 1 else work / speed)
                    except Interrupt as interrupt:
                        if more is not None or rank or not task.resumes or entity.held:
                            raise
                        broken = interrupt
                    if broken is not None:
                        request, begun, work, thrown = yield from _served_on(
                            flow, request, begun, work, broken
                        )
                        if thrown is not None:
                            raise thrown
                    begun, work, served = None, 0.0, True
                if seat is not None and state is None and not seat.served:
                    joint = seat.wake_all()  # which serves the other members too
                    if joint is not None:
                        yield joint
                        seat.event = None
                if state is None and (
                    draw is not None or (extra and more.has_vars)  # type: ignore[union-attr]
                ):
                    try:
                        scope: Any = None
                        if more is not None and more.has_vars:
                            if named is None:
                                named = named_scope(flow, entity)
                            else:
                                named._whole = None
                            if more.vars and not more.reads_vars:
                                draw_vars(flow, more.vars, named)
                            if more.finish_vars:
                                draw_vars(flow, more.finish_vars, named)
                            scope = named
                        elif draw[2] and bound is None:  # type: ignore[index]
                            # The entity has all that it reads
                            scope = entity
                        elif not draw[1]:  # type: ignore[index]
                            if seen is None:
                                before = flow.before
                                scope = seen = TaskScope(
                                    flow,
                                    entity.attributes,
                                    _NOTHING if before is None else _fields(before[1]),
                                )
                            else:
                                scope = seen
                                seen._whole = None
                                seen.attributes = entity.attributes
                        if draw is None:
                            pass  # a payload that reads nothing
                        elif bound is None:
                            payload, unsure = draw[0](scope), draw[3]
                            made = task.is_alone and not flow.is_child
                        else:
                            payload = values.render(
                                template,
                                bound.entity or entity,
                                scope,
                                bound.fields,
                                bound.attributes,
                            )
                            made = task.is_alone and not flow.is_child
                    except (Exception, RunStopped) as error:
                        if more is not None:
                            keep_whole(flow, more)
                        state = Handover(request, started=True, served=True, late=error)
                if state is None:
                    if extra and more.put is not None:  # type: ignore[union-attr]
                        assert more is not None  # as `extra` says
                        is_final, flow.target = True, more.put_label
                        pending = more.put(flow, payload)
                        yield pending
                        pending = None
                    only = env._only
                    if task.keeps:
                        publish(key, payload, name, number)
                        values.record(name, payload, entity)
                    elif only is None or not is_text:
                        publish(key, payload, name, number, None, False, made)
                    else:
                        # What `publish_event` does, for the usual run with one sink
                        if unsure is None:
                            written = _jsonable(payload, made)
                        else:
                            for field in unsure:
                                part = payload[field]
                                kind = type(part)
                                if (
                                    kind is not str
                                    and kind is not int
                                    and (kind is not float or part - part != 0.0)
                                ):
                                    written = _jsonable(payload, made)
                                    break
                            else:
                                written = payload if made else payload.copy()
                        now = env._now
                        last = env._last_timestamp
                        buffer = only[0].buffer
                        buffer.append(
                            {
                                "stream_type": "event",
                                "sim_ts": now if type(now) is float else float(now),
                                "timestamp": (
                                    last[2]
                                    if last is not None
                                    and last[0] == now
                                    and last[1] is env.start_datetime
                                    else stamp_of(env.start_datetime, now)
                                ),
                                "key": key,
                                "task": name,
                                "instance": number,
                                "value": written,
                            }
                        )
                        if len(buffer) >= only[2]:
                            env._flush_buffer(only[1])
                    if rank:
                        stats._flow_served(
                            name,
                            queued_at is not None,
                            None if started_at is None else env._now - started_at,
                        )
                        queued_at = None
                    if watchers:
                        notify()
                    if requests is not None:
                        release_all(entity, more, requests)  # type: ignore[arg-type]
                    elif resource is not None and request is not None:
                        if task.keep is not None and request in resource.users:
                            entity.held[task.keep] = request
                        else:
                            task.release(request)
            except (Exception, RunStopped) as error:  # an interrupt too
                state = Handover(
                    request,
                    started=started,
                    thrown=error,
                    begun=begun,
                    work=work,
                    served=served,
                    result=payload if called else _UNSET,
                )
                state.made, state.pending, state.got = is_final, pending, got
                state.in_batch = in_batch
                if joined is not None:
                    wait_ended(flow, more, state, events_of(joined, more), joined)  # type: ignore[arg-type]
            if state is not None:
                if requests is not None:
                    state.requests, state.rank = requests, priority
                state.got = state.got or got
                if seat is not None:
                    state.served = served
                    started_at, waited = seat.started_at, seat.waited
                if queued_at is not None:
                    stats._flow_handed(name, number, queued_at, started_at, waited)
                if state.reneged and task.gone is not None and not flow.is_child:
                    # It leaves, which ends the flow
                    leave_lines(flow, more, state.requests)  # type: ignore[arg-type]
                    flow.target = None
                    publish(key, task.gone, name, number)
                    if rank:
                        stats.task_reneged(name, number)
                        stats.flow_ended(entity.arrival)
                    entity.ending = True
                    if entity.ends_pending == 0:
                        state_of_run.entity_left(entity)
                    if state_of_run.lists_all:
                        del task.running[flow]
                    del running_in[process]
                    if watchers:
                        flow.is_between = True
                        notify()
                    return None if is_first else first  # type: ignore[return-value]
                value = yield from flow._hand_over(
                    state, hops if env._now == instant else 0, recent
                )
                return value if is_first else first

            flow.target = None
            if seat is not None:
                # Which leaves no circle of references for the garbage collector
                flow.seat = seat.batch = None
            if state_of_run.lists_all:
                del task.running[flow]
            if watchers:
                flow.is_between = True
                notify()
                flow.is_between = False
            if is_first:
                # The process of a child flow ends with the last payload
                is_first, first = flow.is_child, payload
            if flow.extras is not None and (flow.extras.won or flow.extras.lost):
                flow.extras.end_wait()
            if task.ends:
                del running_in[process]
                break
            try:
                if task.acts:
                    flow.act(payload)
                following = task.always
                if following is None and not task.router.ends:
                    following = flow.following(payload)
            except (Exception, RunStopped) as error:
                del running_in[process]
                state = Handover(None, started=True, after=error)
                value = yield from flow._hand_over(
                    state, hops if env._now == instant else 0, recent
                )
                return value if is_first else first
            if following is None:
                del running_in[process]
                break
            flow.before, flow.handed, flow.waited = (number, payload), None, None
            if more is not None:
                flow.names = None
            if flow.extras is not None:
                # The item stays with the flow, and the rest was of the instance
                item = flow.extras.item
                flow.extras = None
                if item is not None:
                    extras_of(flow).item = item
            if seen is not None:
                seen.payload, seen._whole = (
                    (payload if type(payload) is dict else _fields(payload)),
                    None,
                )
            if env._now != instant:
                instant, hops = env._now, 1
                if recent:
                    recent = []
            else:
                hops += 1
            plain = known_tasks.get(following)
            if plain is None:
                plain = flows.task(following)
            if hops > _MOST_AT_ONE_INSTANT - 50:
                recent.append(following)
                if hops >= _MOST_AT_ONE_INSTANT:
                    plain = None
            if plain is None:
                specs = flows.parts.tasks.specs
                del running_in[process]
                if following not in specs:
                    state = Handover(None, started=True, unknown=following)
                    yield from flow._hand_over(
                        state, hops if env._now == instant else 0, recent
                    )
                    return first
                run = flow.whole(
                    specs[following], state_of_run.next_instance(following)
                )
                run._cycles = _InstantCycles(env, hops, recent)
                generator.__name__ = following
                value = yield from run.run()
                return value if is_first else first
            flow.task = task = plain
            flow.task_id = next(task.numbers)
            generator.__name__ = task.name
            # The next instance starts as the first one did
            request = requests = joined = seat = begun = work = pending = None
            named = payload = unsure = queued_at = started_at = waited = None
            started = called = served = is_final = got = in_batch = made = False
            priority, speed = _UNSET, 1
            if state_of_run.lists_all:
                task.running[flow] = None

        if entity.held:
            give_back(flow, True)
        if flow.is_child:
            return first
        if stats._rank:
            stats.flow_finished(entity.arrival)
        entity.ending = True
        if entity.ends_pending == 0:
            if (
                state_of_run.draining
                or values._once
                or entity.loop is not None
                or entity.instances is not None
                or entity.last_ended is not None
            ):
                state_of_run.entity_left(entity)
            else:
                # What is left of `entity_left` for the usual entity
                state_of_run.in_system -= 1
                if entity.spawned_by is not None:
                    entity.spawned_by = None
        return first

    def brief(
        flow: PlainFlow,
        task: PlainTask,
        entity: Entity,
        hops: int = 0,
        # What the instance has done, for a `Handover`: one of the numbers above
        done: int = _ASKS,
        payload: Any = None,
        # Whether nothing but the record holds the payload
        made: bool = False,
        state: Optional[Handover] = None,
        # The event of its wait, and when the wait began
        joined: Any = None,
        begun: Any = None,
        # Its `get` or `put` while it waits for it
        pending: Any = None,
        requests: Optional[List[Any]] = None,
        priority: Any = _UNSET,
        queued_at: Any = None,
        started_at: Any = None,
        waited: Any = None,
    ) -> Iterator[Any]:
        """Runs a flow as `go` does, when it is one instance of a task that `is_brief`."""
        key, more, rank, instant = entity.key, task.more, stats._rank, env._now
        if not entity.entered:
            entity.entered = True
            state_of_run.in_system += 1
            if rank:
                stats.flow_started(entity.arrival)
        try:
            if task.queues:
                only = env._only
                if only is None or type(key) is not str:
                    env.publish_known(key, task.queued, task.name, flow.task_id, True)
                else:
                    # What `publish_known` does, for the usual run with one sink
                    now, last, buffer = env._now, env._last_timestamp, only[0].buffer
                    buffer.append(
                        {
                            "stream_type": "event",
                            "sim_ts": now if type(now) is float else float(now),
                            "timestamp": (
                                last[2]
                                if last is not None
                                and last[0] == now
                                and last[1] is env.start_datetime
                                else stamp_of(env.start_datetime, now)
                            ),
                            "key": key,
                            "task": task.name,
                            "instance": flow.task_id,
                            "value": task.queued.copy(),
                        }
                    )
                    if len(buffer) >= only[2]:
                        env._flush_buffer(only[1])
                if rank:
                    stats._flow_queued(task.name)
                    queued_at = env._now
            if more is not None:
                if more.asks:
                    requests = []
                    state, priority = yield from ask(flow, task, more, requests)
                else:
                    if more.first is not None:
                        flow.target, begun = more.wait_label, env._now
                        joined = more.first(flow)
                        yield joined
                        note_wait(flow, more, joined)
                        joined = begun = None
                    if more.get is not None:
                        flow.target = more.get_label
                        pending = more.get(flow, None)
                        yield pending
                        if more.takes_store:
                            extras_of(flow).item = pending.value
                        pending = None
            if state is None:
                done = _STARTED
                if task.timed:
                    only = env._only
                    if only is None or type(key) is not str:
                        env.publish_known(
                            key, task.started, task.name, flow.task_id, True
                        )
                    else:
                        # What `publish_known` does, for the usual run with one sink
                        now, last, buffer = (
                            env._now,
                            env._last_timestamp,
                            only[0].buffer,
                        )
                        buffer.append(
                            {
                                "stream_type": "event",
                                "sim_ts": now if type(now) is float else float(now),
                                "timestamp": (
                                    last[2]
                                    if last is not None
                                    and last[0] == now
                                    and last[1] is env.start_datetime
                                    else stamp_of(env.start_datetime, now)
                                ),
                                "key": key,
                                "task": task.name,
                                "instance": flow.task_id,
                                "value": task.started.copy(),
                            }
                        )
                        if len(buffer) >= only[2]:
                            env._flush_buffer(only[1])
                    if rank:
                        started_at = env._now
                        if queued_at is None:
                            stats._flow_queued(task.name)
                            queued_at = started_at
                        if rank >= _TYPICAL:
                            waited = stats._flow_waited(
                                task.name, started_at - queued_at
                            )
                if entity.held:
                    give_back(flow, flow.is_child)
                if task.constant is not None:
                    payload, done = task.constant.copy(), _CALLED
                    made = task.is_alone and not flow.is_child
                elif task.template is None:
                    try:
                        payload, done = task.function(flow.task_id), _CALLED
                    except Exception as error:  # the task's failure
                        state = Handover(None, started=True, unmade=error)
                    else:
                        if type(payload) is not dict:
                            task.runner = flows._go  # which knows the other kinds
                            if payload is NO_RECORD or isinstance(
                                payload, (Template, BoundPayload)
                            ):
                                state = Handover(None, started=True, result=payload)
                                # The template may read the payload before
                                task.keeps = True
                else:
                    payload, done = task.template, _CALLED
                    made = task.is_alone and not flow.is_child
                    try:
                        payload = task.draw[0](  # type: ignore[index]
                            entity
                            if task.draw[2]  # type: ignore[index]
                            else TaskScope(
                                flow,
                                entity.attributes,
                                _NOTHING
                                if flow.before is None
                                else _fields(flow.before[1]),
                            )
                        )
                    except (Exception, RunStopped) as error:
                        if more is not None:
                            keep_whole(flow, more)
                        state = Handover(None, started=True, served=True, late=error)
            if state is None:
                if more is not None and more.put is not None:
                    done, flow.target = _MADE, more.put_label
                    pending = more.put(flow, payload)
                    yield pending
                    pending = None
                if task.keeps:
                    env.publish_event(key, payload, task.name, flow.task_id)
                    values.record(task.name, payload, entity)
                else:
                    only = env._only
                    if only is None or type(key) is not str:
                        env.publish_event(
                            key,
                            payload,
                            task.name,
                            flow.task_id,
                            None,
                            False,
                            made,
                        )
                    else:
                        # What `publish_event` does, for the usual run with one sink
                        if task.is_known:
                            written = payload if made else payload.copy()
                        else:
                            written = _jsonable(payload, made)
                        now, last, buffer = (
                            env._now,
                            env._last_timestamp,
                            only[0].buffer,
                        )
                        buffer.append(
                            {
                                "stream_type": "event",
                                "sim_ts": now if type(now) is float else float(now),
                                "timestamp": (
                                    last[2]
                                    if last is not None
                                    and last[0] == now
                                    and last[1] is env.start_datetime
                                    else stamp_of(env.start_datetime, now)
                                ),
                                "key": key,
                                "task": task.name,
                                "instance": flow.task_id,
                                "value": written,
                            }
                        )
                        if len(buffer) >= only[2]:
                            env._flush_buffer(only[1])
                if rank:
                    stats._flow_served(
                        task.name,
                        queued_at is not None,
                        None if started_at is None else env._now - started_at,
                    )
                    queued_at = None
                if watchers:
                    env.notify_change()
        except (Exception, RunStopped) as error:  # an interrupt too
            state = Handover(
                None,
                started=done >= _STARTED,
                thrown=error,
                begun=begun,
                work=None if begun is None else more.pause,  # type: ignore[union-attr]
                result=payload if done >= _CALLED else _UNSET,
            )
            state.made, state.pending = done == _MADE, pending
            if joined is not None:
                wait_ended(flow, more, state, events_of(joined, more), joined)  # type: ignore[arg-type]
        if state is not None:
            if requests is not None:
                state.requests, state.rank = requests, priority
            # A `get` that has not ended is `pending`, and `ask` says so of its own
            if done >= _STARTED and more is not None:
                state.got = True
            if queued_at is not None:
                stats._flow_handed(
                    task.name, flow.task_id, queued_at, started_at, waited
                )
            return (
                yield from flow._hand_over(
                    state, hops if env._now == instant else 0, []
                )
            )

        flow.target = None
        if state_of_run.lists_all:
            del task.running[flow]
        if watchers:
            flow.is_between = True
            env.notify_change()
            flow.is_between = False
        del running_in[flow.process]
        if entity.held:
            give_back(flow, True)
        if flow.is_child:
            return payload
        if stats._rank:
            stats.flow_finished(entity.arrival)
        entity.ending = True
        if entity.ends_pending == 0:
            if (
                state_of_run.draining
                or values._once
                or entity.loop is not None
                or entity.instances is not None
                or entity.last_ended is not None
            ):
                state_of_run.entity_left(entity)
            else:
                state_of_run.in_system -= 1
                if entity.spawned_by is not None:
                    entity.spawned_by = None
        return payload

    return go, brief


class PlainFlows:
    """The plain flows of one run.

    Args:
        tasks: The model's tasks.
        context: The context.
        parts: The run's parts.
    """

    def __init__(self, tasks: "Tasks", context: "SimulationContext", parts: "Parts"):
        self.context = context
        self.parts = parts
        self.env = context.env
        self._process = context.env.process
        self.values = context.values
        sampler = context.sampler
        assert sampler is not None  # a run is under way
        self.sample: Callable[[Any], Any] = sampler.sample
        self._tasks: Dict[str, Optional[PlainTask]] = {}
        self._run = parts.run
        self._running_in: Dict[Any, Any] = parts.run.running_in  # type: ignore[assignment]
        self._draws: "collections.OrderedDict[int, Any]" = collections.OrderedDict()
        self._go, self._brief = _runners(self)
        # What a process that begins is resumed with: an event that has happened
        self._now = simpy.Event(context.env)
        self._now._ok, self._now._value = True, None
        # The flows that the step of an arrival has spawned, which begin when it ends; None
        # when no such step is under way
        self._spawned: Optional[List[Tuple[PlainFlow, Any]]] = None

    def task(self, name: str) -> Optional[PlainTask]:
        """A task, or None when it is not plain or not a task.

        Args:
            name: The task's name.
        """
        try:
            return self._tasks[name]
        except KeyError:
            spec = self.parts.tasks.specs.get(name)
            if spec is None:
                return None
        found = (
            PlainTask(spec, self.context, self.parts)
            if _is_plain(spec, self.parts)
            else None
        )
        if found is not None and MoreSteps.needed(spec, self.parts):
            found.more = more = MoreSteps(found, self)
            found.extra = (
                more.has_units
                or more.has_vars
                or more.get is not None
                or more.put is not None
            )
            found.is_instant = False  # it draws its vars in the flow
        if found is not None and found.template is not None:
            found.draw = self.draw_of(found.template)
            if found.draw is None:
                found = None
        if found is not None:
            found.runner, found.tries_brief = self._go, False
            if _is_brief(found):
                if found.template is not None or found.is_known:
                    found.runner = self._brief
                else:
                    # What a function gives is known once it is called
                    found.tries_brief = not (
                        found.takes_more or found.args or found.takes_entity
                    )
        self._tasks[name] = found
        return found

    def draw_of(self, template: Template) -> Optional[_Draw]:
        """The function that makes a template's payload, whether it reads no scope,
        whether it reads no more than the attributes of one, and the fields whose value
        has to be looked at before it is written, None for all of the payload. None for a
        template that needs more than one call.

        Args:
            template: The template.
        """
        known = self._draws.get(id(template))
        if known is None:
            found = None
            if (
                type(template.payload) is dict
                and not template.vars
                and not template.vars_once
                and not template.uses_previous
                and not template.looks_up
            ):
                ready = self.values.template(template)
                if not ready.has_unique:
                    found = (
                        ready.value,
                        ready.scopeless,
                        ready.reads_attributes_only,
                        ready.unsure,
                    )
            if len(self._draws) >= _MOST_TEMPLATES:
                self._draws.popitem(last=False)
            # The template is kept, so no other object takes its id
            known = self._draws[id(template)] = template, found
        return known[1]  # type: ignore[no-any-return]

    def at_once(self, name: str) -> Optional[Callable[[Entity], None]]:
        """The function that begins the flow of an entity in the step it is called in, for
        an arrival. SimPy begins a process with an event of its own, right after that
        step. A flow needs no such event, and no process before its first task that takes
        time, and each costs more than a record.

        The records, the draws and the counts are those of a process that SimPy begins.
        It is None when the first task is not plain, or when something in the run could
        tell the difference.

        Args:
            name: The first task.
        """
        task, run, env = self.task(name), self._run, self.env
        if (
            task is None
            or run.steps
            or run.on_unhandled_failure != "stop"
            or not env.steps_are_unseen
        ):
            return None
        first, stats, watchers, begin = (
            task,
            env.stats,
            env.change_watchers,
            self._begin,
        )

        running_in, now = self._running_in, self._now

        def run_flow(entity: Entity) -> None:
            """Starts the flow of an entity."""
            if watchers or run.lists_all or run.draining:
                self.start(name, entity, None)
                return
            flow = PlainFlow.starting(self, first, entity)
            if not first.is_instant:
                # As `_begin` does, in a call less for each arrival
                generator = first.runner(flow, first, entity)
                generator.__name__ = name
                process: Any = _new(simpy.Process)
                process.env, process.callbacks = env, []
                process._generator, process._target = generator, None
                flow.process = process
                running_in[process] = flow
                caller = env._active_proc
                process._resume(now)
                env._active_proc = caller
                return
            spawned = self._spawned = []
            try:
                run_tasks(flow, entity)
            finally:
                self._spawned = None
            for each, generator in spawned:
                begin(each, generator)

        def run_tasks(flow: PlainFlow, entity: Entity) -> None:
            entity.entered = True
            run.in_system += 1
            if stats._rank:
                stats.flow_started(entity.arrival)
            for hops in range(1, _MOST_WITHOUT_A_PROCESS + 1):
                following = self._write(flow)
                if following is None:
                    break
                if type(following) is Handover:
                    ended = following.after is None
                    begin(flow, _taken(flow, following, hops - 1), ended)
                    return
                now = self.task(following)
                if now is None:
                    begin(flow, _goes_on(flow, following, hops), False, following)
                    return
                flow.task, flow.task_id = now, next(now.numbers)
                if not now.is_instant or hops == _MOST_WITHOUT_A_PROCESS:
                    begin(flow, now.runner(flow, now, entity, hops))
                    return
            if stats._rank:
                stats.flow_finished(entity.arrival)
            entity.ending = True
            if entity.ends_pending == 0:
                run.entity_left(entity)

        return run_flow

    def _write(self, flow: PlainFlow) -> Any:
        """Runs an instance of a task that does all its work in one step, as the flow
        does in a process.

        Returns:
            Any: The task that follows, None at the end of the flow, or the `Handover` of
                an instance that a `TaskRun` finishes.
        """
        task, entity, number = flow.task, flow.entity, flow.task_id
        name, env = task.name, self.env
        try:
            if task.constant is not None:
                payload: Any = task.constant.copy()
            elif task.takes_entity and task.template is None:
                payload = task.function(number, *task.args, entity=entity)
            elif task.template is None:
                payload = task.function(number, *task.args)
        except Exception as error:  # the task's failure
            return Handover(None, started=True, unmade=error)
        if task.template is None and type(payload) is not dict:
            return Handover(None, started=True, result=payload)
        if task.draw is not None:
            draw, _, of_entity, _ = task.draw
            before = flow.before
            try:
                payload = draw(
                    entity
                    if of_entity
                    else TaskScope(
                        flow,
                        entity.attributes,
                        _NOTHING if before is None else _fields(before[1]),
                    )
                )
            except (Exception, RunStopped) as error:
                return Handover(None, started=True, served=True, late=error)
        try:
            if task.is_known and not task.keeps:
                env.publish_known(entity.key, payload, name, number)
            else:
                env.publish_event(entity.key, payload, name, number)
            if task.keeps:
                self.values.record(name, payload, entity)
            if env.stats._rank:
                env.stats._flow_served(name, False, None)
        except (Exception, RunStopped) as error:  # a value that no record can hold
            return Handover(None, started=True, thrown=error, result=payload)
        if task.ends:
            return None
        try:
            if task.acts:
                flow.do(payload)
            following = task.always
            if following is None and not task.router.ends:
                following = flow.following(payload)
        except (Exception, RunStopped) as error:
            return Handover(None, started=True, after=error)
        flow.before = number, payload
        return following

    def _begin(
        self,
        flow: PlainFlow,
        generator: Any,
        is_listed: bool = True,
        name: Optional[str] = None,
    ) -> None:
        """Runs the first step of the process of a flow now, in the step of another
        process. SimPy would do so in the next one, for an event that it makes for this.

        Args:
            flow: The flow, which has no process yet.
            generator: The generator of the process.
            is_listed: Whether the flow runs an instance that it goes on with.
            name: The task that the process runs, when it is not the flow's.
        """
        env = self.env
        generator.__name__ = flow.task.name if name is None else name
        # `simpy.Process(env, generator)` without its `Initialize` event
        process: Any = _new(simpy.Process)
        process.env, process.callbacks = env, []
        process._generator, process._target = generator, None
        flow.process = process
        if is_listed:
            self._running_in[process] = flow
            if self._run.lists_all:  # since the flow was made
                flow.task.running[flow] = None
        caller = env._active_proc
        process._resume(self._now)
        env._active_proc = caller

    def start(
        self, name: str, entity: Entity, upstream: Any, spawned: bool = False
    ) -> "simpy.Process":
        """Starts the flow of an entity, as `Tasks.start` does when its first task is not
        plain.

        Args:
            name: The first task.
            entity: The entity.
            upstream: What `Tasks.start` takes, None for an arrival.
            spawned: Whether a task or an action has made the entity, which is counted
                in already.
        """
        task = self._tasks.get(name) or self.task(name)
        if (
            task is None
            or self.env.visits is not None
            or (not spawned and (upstream is not None or entity.entered))
        ):
            return self.parts.tasks.start(
                self.context, self.parts, name, entity, upstream
            )
        flow = PlainFlow.starting(self, task, entity)
        if upstream is not None:
            flow.before, flow.handed = (upstream.task_id, upstream.payload), upstream
        generator = task.runner(flow, task, entity)
        generator.__name__ = task.name
        process = flow.process = self._process(generator)
        if self._run.lists_all:
            task.running[flow] = None
        self._running_in[process] = flow
        return process

    def start_child(self, name: str, parent: PlainFlow) -> "simpy.Process":
        """Starts the flow of a `wait` for a task, which ends with its last payload.

        Args:
            name: The first task.
            parent: The flow that waits for it, for the same entity.
        """
        task = self._tasks.get(name) or self.task(name)
        if task is None:
            return self.parts.tasks.start(
                self.context,
                self.parts,
                name,
                parent.entity,
                parent.upstream(),
                child=True,
                args=parent.task.args,
            )
        flow = PlainFlow.starting(self, task, parent.entity)
        flow.before, flow.handed, flow.is_child = parent.before, parent.handed, True
        generator = task.runner(flow, task, parent.entity)
        generator.__name__ = task.name
        process = flow.process = self._process(generator)
        if self._run.lists_all:
            task.running[flow] = None
        self._running_in[process] = flow
        if self._run.on_unhandled_failure == "continue":
            process.callbacks.append(defuse)
        return process

    def spawn(self, spec: Mapping[str, Any], parent: Entity, upstream: Any) -> None:
        """Starts the entities of a `spawn` whose count is a number, without `args`, as
        `Tasks.spawn_children` does.

        Args:
            spec: The `spawn`.
            parent: The entity that spawns them.
            upstream: What the task that spawns them hands on.
        """
        name, after, copies = spec["task"], spec["after"], spec.get("copy_attributes")
        run, env = self._run, self.env
        task = None
        if after is None and not copies and env.visits is None:
            task = self._tasks.get(name) or self.task(name)
        if task is None:
            for _ in range(spec["count"]):
                self.parts.tasks.spawn_entity(
                    self.context,
                    self.parts,
                    name,
                    parent,
                    upstream,
                    after,
                    bool(copies),
                )
            return
        before = upstream.task_id, upstream.payload
        for _ in range(spec["count"]):
            entity = run.arrivals.spawned_entity(name, parent)
            entity.entered = True
            # As `entity_entered` and `start` do, in one call for each entity less
            run.in_system += 1
            if env.stats._rank:
                env.stats.flow_started(entity.arrival)
            flow = PlainFlow.starting(self, task, entity)
            flow.before, flow.handed = before, upstream
            generator = task.runner(flow, task, entity)
            if self._spawned is not None:
                # SimPy would begin it right after this step, as long as nothing else that
                # is urgent waits for its turn before it
                due = env._queue[0] if env._queue else None
                if due is None or due[0] > env._now or due[1] != URGENT:
                    self._spawned.append((flow, generator))
                    continue
            generator.__name__ = name
            process = flow.process = self._process(generator)
            if run.lists_all:
                task.running[flow] = None
            self._running_in[process] = flow
