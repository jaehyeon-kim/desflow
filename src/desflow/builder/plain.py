"""Flows through plain tasks, run in one compact generator.

A plain task asks for at most one unit of an ordinary resource, works for a time from
its service, writes a payload and routes. `TaskRun` runs a task with any keys, and what
it keeps for the keys that a plain task has not costs more than the work of the task.
`PlainFlow` keeps what the same process written by hand keeps, and gives the same
records, draws, counts and SimPy events as `TaskRun`.

A plain flow has no code for anything unusual. At an interrupt, an error or a task that
is not plain, a `TaskRun` takes the flow over at the point it has reached (`Handover`).
"""

from __future__ import annotations

import collections
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from desflow.builder.flow import next_task
from desflow.builder.task import (
    _UNSET,
    NO_RECORD,
    Handover,
    TaskRun,
    TaskSpec,
    _InstantCycles,
)
from desflow.core.expressions import Expression
from desflow.core.families import Reference
from desflow.models.flow import Entity, Upstream
from desflow.resources.base import RankedQueue
from desflow.resources.resource import DynamicResource
from desflow.values.runtime import RunStopped
from desflow.values.template import BoundPayload, Template

if TYPE_CHECKING:
    import simpy

    from desflow.builder.context import SimulationContext
    from desflow.builder.runs import Parts
    from desflow.builder.tasks import Tasks

# How many tasks a flow runs at one instant before a `TaskRun`, which counts them and
# names a loop that never ends, takes it over
_MOST_AT_ONE_INSTANT = 100
# How many templates are kept as known; a function that makes one at each call would add
# to them for ever
_MOST_TEMPLATES = 1_000
_NOTHING: Dict[str, Any] = {}
# The arguments a task's function may declare that a plain flow can give it
_GIVEN = frozenset(("entity", "upstream"))


class TaskScope:
    """What the expressions of a plain task read. The attributes and the payload, which
    most of them read alone, are here, and the first read of any other name makes the
    whole `Scope`."""

    __slots__ = ("_flow", "_whole", "attributes", "loops", "payload")

    def __init__(self, flow: "PlainFlow", attributes: Dict[str, Any], payload: Any):
        self._flow = flow
        self._whole: Any = None
        self.attributes = attributes
        self.payload = payload
        self.loops = _NOTHING

    def __getattr__(self, name: str) -> Any:
        if self._whole is None:
            self._whole = self._flow.scope()
        return getattr(self._whole, name)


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
        "limit",
        "waits_on",
        "priority",
        "preempt",
        "service",
        "queued",
        "started",
        "template",
        "draw",
        "constant",
        "is_known",
        "function",
        "args",
        "takes_entity",
        "takes_upstream",
        "router",
        "routes",
        "rules",
        "always",
        "ends",
        "keeps",
        "rng",
    )

    def __init__(self, spec: TaskSpec, context: "SimulationContext", parts: "Parts"):
        run, sim_id = parts.run, context.sim_id
        self.spec = spec
        self.name = name = spec.name
        self.numbers = run.instances_of(name)
        self.running: Dict[Any, None] = run.listed.setdefault(name, {})
        self.resource = (
            run.holders.resources[spec.resources[0]] if spec.resources else None  # type: ignore[index]
        )
        self.waits_on = f"resource.{spec.resources[0]}" if spec.resources else None
        # The longest line that the resource takes, which can change while the run goes on
        self.limit = getattr(self.resource, "_limit_val", None)
        self.priority = 0 if spec.priority is None else spec.priority
        self.preempt = bool(spec.preempt)
        self.service: Optional[str] = None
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
        # A function that returns a name is called each time, as the name can change
        self.template = getattr(spec.user_func, "only_template", None)
        # The function that makes its payload (`PlainFlows.draw_of`)
        self.draw: Optional[Tuple[Callable[..., Any], bool, bool]] = None
        self.constant: Optional[Dict[str, Any]] = getattr(
            spec.user_func, "only_constant", None
        )
        # Whether the same payload can be written each time without a look at it
        self.is_known = self.constant is not None and all(
            type(value) in (str, int, bool) or value is None
            for part in self.constant.items()
            for value in part
        )
        self.function = spec.user_func
        self.args = parts.tasks.args_for(context)
        self.takes_entity = "entity" in spec.declared
        self.takes_upstream = "upstream" in spec.declared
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
        self.ends = router.ends
        # Whether a generator reads the payloads of the task
        self.keeps = context.values.keeps(name)
        self.rng = run.routes.get(name)


def _is_plain(spec: TaskSpec, parts: "Parts") -> bool:
    """Whether a task has only the keys that a plain flow knows, in a run that needs no
    more of it."""
    ends, name = parts.ends, spec.name
    if (
        spec.waits_first
        or spec.has_values
        or spec.on
        or spec.attribute_changes
        or spec.set_args
        or spec.activate
        or spec.deactivate
        or spec.keep
        or len(spec.resources) > 1
        or (spec.service_time is not None and spec.service_id is None)
        or any(
            part is not None
            for part in (
                spec.get,
                spec.put,
                spec.subscribe,
                spec.balk,
                spec.patience,
                spec.decide,
                spec.key,
                spec.key_field,
                spec.fail,
                spec.signal,
                spec.interrupt,
                spec.spawn,
                spec.release,
                spec.resume,
                spec.skill,
                spec.preempt_of,
                spec.rank_of,
            )
        )
        or callable(spec.priority)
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
        if set(list(spec.declared)[1:]) - _GIVEN:
            return False
    elif not known and given & {"item", "wait"}:
        return False
    if spec.resources:
        resource_id = spec.resources[0]
        if isinstance(resource_id, Reference):
            return False
        resource = parts.run.holders.resources.get(resource_id)
        if (
            type(resource) is not DynamicResource
            or getattr(resource, "rank_of", None) is not None
            or type(resource.put_queue) is not RankedQueue
        ):
            return False
    return True


class PlainFlow:
    """One flow while its tasks are plain. It stands in the lists of running instances
    as the instance it runs now, as a `TaskRun` does.

    Args:
        flows: The plain flows of the run.
        task: The first task.
        entity: The entity that goes through the tasks.
    """

    __slots__ = (
        "flows",
        "task",
        "entity",
        "task_id",
        "first",
        "before",
        "target",
        "run",
        "process",
        "is_between",
    )

    def __init__(self, flows: "PlainFlows", task: PlainTask, entity: Entity):
        self.flows = flows
        self.task = task
        self.entity = entity
        self.task_id: Any = next(task.numbers)
        self.first = task.name
        # The id and the payload of the task before
        self.before: Optional[Tuple[Any, Any]] = None
        # What the instance waits on now, read as `process.target`
        self.target: Optional[str] = None
        # The instance that has taken the flow over
        self.run: Optional[TaskRun] = None
        self.process: Any = None
        # Whether one instance has stopped and the next has not started
        self.is_between = False

    @property
    def flow(self) -> "PlainFlow":
        """What holds the process, as `TaskRun.flow` does."""
        return self

    @property
    def spec(self) -> TaskSpec:
        """The task that runs now."""
        return self.task.spec

    @property
    def is_unlisted(self) -> bool:
        """Whether an instance runs that no list of its task has yet."""
        return self.run is None and not self.is_between

    def upstream(self) -> Optional[Upstream]:
        """What the task before handed on."""
        if self.before is None:
            return None
        entity = self.entity
        return Upstream(self.before[0], entity.key, entity.attributes, self.before[1])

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
        )
        run.flow.name = self.first
        run.flow.process = self.process
        if now:
            run._target = self.target
        return run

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
        run._cycles = _InstantCycles(self.flows.env, hops, recent)
        return run.run()

    def next(self, payload: Any) -> Optional[str]:
        """The task that follows, from the rules of the task that has finished.

        Args:
            payload: Its payload.
        """
        task, entity = self.task, self.entity
        router = task.router
        handed = Upstream(self.task_id, entity.key, entity.attributes, payload)
        return next_task(
            router,
            handed,
            task.rng,
            self.flows.env,
            scope=self.whole().scope(handed) if router.reads_scope else None,
        )


def _fields(payload: Any) -> Any:
    """What `payload.<field>` reads of the payload of the task before."""
    return payload if payload is None or type(payload) is dict else _of(payload)


def _of(payload: Any) -> Dict[str, Any]:
    return payload if isinstance(payload, dict) else {}


def _runner(flows: "PlainFlows") -> Callable[[PlainFlow, PlainTask, Entity], Any]:
    """The generator function of the flows of a run, which reads the parts of the run
    once for all of them.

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

    def go(flow: PlainFlow, task: PlainTask, entity: Entity) -> Iterator[Any]:
        process, key = flow.process, entity.key
        generator, is_text = process._generator, type(key) is str
        seen: Optional[TaskScope] = None
        first: Any = None
        is_first, instant, hops = True, env._now, 0
        # The last tasks of a flow that stays at one instant
        recent: List[str] = []
        entity.entered = True
        # As `entity_entered` does; a run that takes visits has no plain flow
        state_of_run.in_system += 1
        if stats._rank:
            stats.flow_started(entity.arrival)
        while True:
            name, number, resource = task.name, flow.task_id, task.resource
            request: Any = None
            state: Optional[Handover] = None
            started, begun, work, served = False, None, None, False
            payload: Any = None
            made = False
            if resource is not None and (
                resource.put_queue.maxlen is not None
                or (task.limit is not None and task.limit._value is not None)
            ):
                if resource.is_full():
                    # It balks, before it is queued
                    task.running[flow] = None
                    run = flow.run = flow.whole()
                    run.take_over(None, flow)
                    value = yield from run.run()
                    return value if is_first else first
            try:
                if resource is not None:
                    direct = env._direct
                    if direct is None or len(direct) != 1 or not is_text:
                        publish_known(key, task.queued, name, number, True)
                    else:
                        # What `publish_known` does, for the usual run with one sink
                        now = env._now
                        last = env._last_timestamp
                        buffer = direct[0][0].buffer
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
                        if len(buffer) >= direct[0][2]:
                            env._flush_buffer(direct[0][1])
                    if stats._rank:
                        stats.task_queued(name, number)
                    flow.target = task.waits_on
                    request = resource.request(task.priority, preempt=task.preempt)
                    request.entity_key = key
                    request.attributes = entity.attributes
                    yield request
                if resource is not None or task.service is not None:
                    started = True
                    direct = env._direct
                    if direct is None or len(direct) != 1 or not is_text:
                        publish_known(key, task.started, name, number, True)
                    else:
                        # What `publish_known` does, for the usual run with one sink
                        now = env._now
                        last = env._last_timestamp
                        buffer = direct[0][0].buffer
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
                        if len(buffer) >= direct[0][2]:
                            env._flush_buffer(direct[0][1])
                    if stats._rank:
                        stats.task_started(name, number)
                started = True
                template, bound = task.template, None  # type: Any, Any
                if template is not None:
                    draw, payload = task.draw, template
                elif task.constant is not None:
                    draw, payload = None, task.constant.copy()
                    made = task.ends
                else:
                    draw = None
                    try:
                        if task.takes_upstream:
                            given = {"upstream": flow.upstream()}
                            if task.takes_entity:
                                given["entity"] = entity  # type: ignore[assignment]
                            payload = task.function(number, *task.args, **given)
                        elif task.takes_entity:
                            payload = task.function(number, *task.args, entity=entity)
                        else:
                            payload = task.function(number, *task.args)
                    except Exception as error:  # the task's failure
                        state = Handover(request, started=True, unmade=error)
                    if type(payload) is not dict and isinstance(
                        payload, (Template, BoundPayload)
                    ):
                        bound = payload if isinstance(payload, BoundPayload) else None
                        template = payload if bound is None else bound.template
                        known = drawn.get(id(template))
                        draw = flows.draw_of(template) if known is None else known[1]
                    if payload is NO_RECORD or (template is not None and draw is None):
                        state = Handover(request, started=True, result=payload)
                        # The template may read the payload before, from now on
                        task.keeps = True
                if state is None and task.service is not None:
                    work = sample(configs[task.service])
                    begun, flow.target = env._now, "service"
                    yield env.timeout(work)
                    begun, work, served = None, 0.0, True
                if state is None and draw is not None:
                    try:
                        scope: Any = None
                        if draw[2] and bound is None:
                            # The entity has all that it reads
                            scope = entity
                        elif not draw[1]:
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
                        if bound is None:
                            payload = draw[0](scope)
                        else:
                            payload = values.render(
                                template,
                                bound.entity or entity,
                                scope,  # type: ignore[arg-type]
                                bound.fields,
                                bound.attributes,
                            )
                        made = task.ends
                    except (Exception, RunStopped) as error:
                        state = Handover(request, started=True, served=True, late=error)
                if state is None:
                    if task.keeps:
                        publish(key, payload, name, number)
                        values.record(name, payload, entity)
                    elif task.is_known:
                        publish_known(key, payload, name, number)
                    else:
                        publish(key, payload, name, number, None, False, made)
                    if stats._rank:
                        stats.task_finished(name, number)
                    if watchers:
                        notify()
                    if resource is not None:
                        resource.release(request)
            except (Exception, RunStopped) as error:  # an interrupt too
                state = Handover(
                    request,
                    started=started,
                    thrown=error,
                    begun=begun,
                    work=work,
                    served=served,
                    # Before its service the function has not been called
                    result=_UNSET if begun is None and not served else payload,
                )
            if state is not None:
                value = yield from flow._hand_over(
                    state, hops if env._now == instant else 0, recent
                )
                return value if is_first else first

            flow.target = None
            if state_of_run.lists_all:
                del task.running[flow]
            if watchers:
                flow.is_between = True
                notify()
                flow.is_between = False
            if is_first:
                is_first, first = False, payload
            if task.ends:
                del running_in[process]
                break
            try:
                following = task.always
                rules = task.rules
                if rules is not None:
                    fields = payload if type(payload) is dict else _fields(payload)
                    following = task.router._default
                    for rule, compared, then in rules:
                        try:
                            holds = compared(entity.attributes, fields)
                        except Exception:
                            # Which looks further, and names the condition
                            scope = TaskScope(flow, entity.attributes, fields)
                            holds = rule.evaluate(scope)  # type: ignore[arg-type]
                        if holds:
                            following = then
                            break
                elif following is None:
                    flow.is_between = True
                    if task.routes is not None:
                        following = task.routes(
                            Upstream(number, entity.key, entity.attributes, payload)
                        )
                    else:
                        following = flow.next(payload)
                    flow.is_between = False
            except (Exception, RunStopped) as error:
                del running_in[process]
                state = Handover(None, started=True, after=error)
                value = yield from flow._hand_over(
                    state, hops if env._now == instant else 0, recent
                )
                return first
            if following is None:
                del running_in[process]
                break
            flow.before = number, payload
            if seen is not None:
                seen.payload, seen._whole = (
                    (payload if type(payload) is dict else _fields(payload)),
                    None,
                )
            if env._now != instant:
                instant, hops = env._now, 0
                recent = []
            hops += 1
            if hops > _MOST_AT_ONE_INSTANT - 50:
                recent.append(following)
            plain = known_tasks.get(following)
            if plain is None:
                plain = flows.task(following)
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
                yield from run.run()
                return first
            flow.task = task = plain
            flow.task_id = next(task.numbers)
            generator.__name__ = task.name
            if state_of_run.lists_all:
                task.running[flow] = None

        if stats._rank:
            stats.flow_finished(entity.arrival)
        entity.ending = True
        if entity.ends_pending == 0:
            state_of_run.entity_left(entity)
        return first

    return go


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
        self.values = context.values
        sampler = context.sampler
        assert sampler is not None  # a run is under way
        self.sample: Callable[[Any], Any] = sampler.sample
        self._tasks: Dict[str, Optional[PlainTask]] = {}
        self._run = parts.run
        self._running_in: Dict[Any, Any] = parts.run.running_in  # type: ignore[assignment]
        self._draws: "collections.OrderedDict[int, Any]" = collections.OrderedDict()
        self._go = _runner(self)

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
        if found is not None and found.template is not None:
            found.draw = self.draw_of(found.template)
            if found.draw is None:
                found = None
        self._tasks[name] = found
        return found

    def draw_of(
        self, template: Template
    ) -> Optional[Tuple[Callable[..., Any], bool, bool]]:
        """The function that makes a template's payload, whether it reads no scope, and
        whether it reads no more than the attributes of one. None for a template that
        needs more than one call.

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
                    found = ready.value, ready.scopeless, ready.reads_attributes_only
            if len(self._draws) >= _MOST_TEMPLATES:
                self._draws.popitem(last=False)
            # The template is kept, so no other object takes its id
            known = self._draws[id(template)] = template, found
        return known[1]  # type: ignore[no-any-return]

    def start(self, name: str, entity: Entity, upstream: Any) -> "simpy.Process":
        """Starts the flow of an entity, as `Tasks.start` does when its first task is not
        plain.

        Args:
            name: The first task.
            entity: The entity.
            upstream: What `Tasks.start` takes, None for an arrival.
        """
        task = self._tasks.get(name) or self.task(name)
        if (
            task is None
            or upstream is not None
            or self.env.visits is not None
            or entity.entered
        ):
            return self.parts.tasks.start(
                self.context, self.parts, name, entity, upstream
            )
        flow = PlainFlow(self, task, entity)
        generator = self._go(flow, task, entity)
        generator.__name__ = name
        process = flow.process = self.env.process(generator)
        if self._run.lists_all:
            task.running[flow] = None
        self._running_in[process] = flow
        return process
