"""The tasks of a model, and the start of their instances in a run.

`Tasks` holds what a model declares for its tasks: the `TaskSpec` of each task, the
gates of the lookups, the tasks whose rows a `row` generator reads and the tasks a
`previous` reads. Its methods make and start the instances of a task in a run. It
also runs the `on:` actions of tasks and signals, because a `spawn` action starts a
task. The methods take the context, for its public reads, and the run's `Parts`, as
their first two arguments, so `Tasks` holds nothing of a run and no reference to the
context.
"""

import contextlib
import dis
import inspect
import logging
import operator
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    Mapping,
    Optional,
    Set,
    Tuple,
)

import simpy

from desflow.core.expressions import Expression, Scope
from desflow.core.families import Reference
from desflow.builder.scenario import apply_step
from desflow.builder.task import TaskRun, TaskSpec
from desflow.models.flow import Entity, Upstream
from desflow.values.models import Gen, has_generator
from desflow.values.template import Template

if TYPE_CHECKING:
    from desflow.builder.arrivals import Writer
    from desflow.builder.context import SimulationContext
    from desflow.builder.runs import Parts

logger = logging.getLogger("desflow.builder.context")

# The default of `Tasks.new_run`'s `task_id`: the task's next instance id
_NEXT: Any = object()


def task_generator(run: TaskRun) -> Any:
    """The generator of an instance, named after its task, not `run`: SimPy names a
    process after its generator's `__name__`, so `active_process.name` and the records
    read the task (P6).

    Args:
        run: The task instance.
    """
    generator = run.run()
    generator.__name__ = run.spec.name  # type: ignore[attr-defined]
    return generator


def _only_returns(function: Callable[..., Any]) -> bool:
    """Whether a task's function takes the task id alone and its whole body returns one
    name, such as `return ORDER`, so that a call of it has no effect."""
    code = getattr(function, "__code__", None)
    if code is None or code.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS):
        return False
    if code.co_argcount != 1 or code.co_kwonlyargcount:
        return False
    steps = [
        step.opname
        for step in dis.get_instructions(code)
        if step.opname not in ("RESUME", "NOP", "CACHE", "COPY_FREE_VARS")
    ]
    return steps in (["LOAD_GLOBAL", "RETURN_VALUE"], ["LOAD_DEREF", "RETURN_VALUE"])


def _defuse(event: Any) -> None:
    """Marks a failed child flow as handled, so a failure nobody waits for ends that
    flow and not the run, as the builder and YAML treat every task failure."""
    if not event.ok:
        event.defused = True


class Tasks:
    """What a model declares for its tasks. It also runs the `on:` actions of tasks
    and signals, because a `spawn` action starts a task.

    Attributes:
        specs: The `TaskSpec` of each task, by name.
        gates: For each task, the tasks whose `lookup` gates its start.
        row_targets: The tasks whose rows a `row` generator reads.
        rows_deferred: Whether the `row` files are read later, while a blueprint
            builds the model.
        previous_users: The tasks a `previous` generator reads.
        takes_context: Whether a task's function takes the context after its id, as
            the function of a YAML task does.
    """

    def __init__(self) -> None:
        self.specs: Dict[str, TaskSpec] = {}
        self.gates: Dict[str, Set[str]] = {}
        self.row_targets: Set[str] = set()
        self.rows_deferred = False
        self.previous_users: Set[str] = set()
        self.takes_context = False

    def args_for(self, context: "SimulationContext") -> Tuple[Any, ...]:
        """The positional arguments a task's function takes after the task id: the
        context for a YAML task, and none for a builder task.

        Args:
            context: The context, which a YAML task's function takes.
        """
        return (context,) if self.takes_context else ()

    @contextlib.contextmanager
    def deferred_rows(self) -> Iterator[None]:
        """Leaves the `row` files unread while a blueprint builds the model."""
        self.rows_deferred = True
        try:
            yield
        finally:
            self.rows_deferred = False

    def new_run(
        self,
        context: "SimulationContext",
        parts: "Parts",
        task: str,
        entity: Entity,
        upstream: Optional[Upstream],
        *,
        child: bool = False,
        args: Optional[Tuple[Any, ...]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        arg_values: Optional[Dict[str, Any]] = None,
        handles: Any = None,
        task_id: Any = _NEXT,
    ) -> TaskRun:
        """Makes one instance of `task`, with the task's spec and its next instance id.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            task: The task's name.
            entity: The entity the instance runs for.
            upstream: What the previous task handed on.
            child: Whether the instance is the first of a child flow.
            args: The positional arguments after the task id; None gives the ones a
                task's function takes (`args_for`).
            kwargs: The keyword arguments of the task's function; None gives none.
            arg_values: The names the flow reads as `arg.<name>`.
            handles: The table of the flow that starts it, read as `handle.<name>`.
            task_id: The instance id; the task's next instance id when not given.
        """
        spec = self.specs[task]
        if task_id is not _NEXT:
            parts.run.list_all()  # which reads the order of the start from the ids
        return TaskRun(
            context,
            parts,
            spec,
            context.next_instance(task) if task_id is _NEXT else task_id,
            entity,
            upstream,
            self.args_for(context) if args is None else args,
            {} if kwargs is None else kwargs,
            child=child,
            arg_values=arg_values,
            handles=handles,
        )

    def start(
        self,
        context: "SimulationContext",
        parts: "Parts",
        task: str,
        entity: Entity,
        upstream: Optional[Upstream],
        child: bool = False,
        args: Optional[Tuple[Any, ...]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        arg_values: Optional[Dict[str, Any]] = None,
        handles: Any = None,
    ) -> simpy.Process:
        """Starts one instance of a task as a process, with its next instance id.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            task: The task's name.
            entity: The entity the instance runs for.
            upstream: What the previous task handed on.
            child: Whether the instance is the first of a child flow.
            args: The positional arguments after the task id; None gives the ones a task's
                function takes (`args_for`).
            kwargs: The keyword arguments of the task's function; None gives none.
            arg_values: The names the flow reads as `arg.<name>`.
            handles: The table of the flow that starts it, read as `handle.<name>`.
        """
        run = TaskRun(
            context,
            parts,
            self.specs[task],
            parts.run.next_instance(task),
            entity,
            upstream,
            self.args_for(context) if args is None else args,
            kwargs or {},
            child,
            arg_values,
            handles,
        )
        return self.start_run(context, parts, run)

    def template_of(self, task: str) -> Optional[Template]:
        """The template that makes every payload of a task that only writes it, or None
        for any other task. No code of the user sees such a payload.

        Args:
            task: The task's name.
        """
        return self.payload_template(task) if self.specs[task].only_writes else None

    def payload_template(self, task: str) -> Optional[Template]:
        """The template that a task's function gives each time it is called, without any
        other effect, or None for any other function.

        Args:
            task: The task's name.
        """
        function = self.specs[task].user_func
        payload = getattr(function, "only_template", None)
        if payload is None and _only_returns(function):
            try:
                payload = function(None)
            except NameError:
                return None  # the task's failure, when it runs
        return payload if isinstance(payload, Template) else None

    def starter(
        self, context: "SimulationContext", parts: "Parts"
    ) -> Callable[[str, Entity, Any], Any]:
        """The function that starts the task of an arrival, for one run: as a plain flow
        when its tasks are plain (`PlainFlows`), and as `start` does otherwise.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
        """
        from desflow.builder.plain import PlainFlows

        def begin(task: str, entity: Entity, upstream: Any) -> Any:
            # At the first arrival, when the resources of the run are made
            start = PlainFlows(self, context, parts).start
            if parts.run.arrival_run is not None:
                parts.run.arrival_run.start_task = start
            return start(task, entity, upstream)

        return begin

    def writer(
        self, context: "SimulationContext", parts: "Parts", task: str
    ) -> "Optional[Writer]":
        """The functions that do all the work of an instance of `task` in one call, for
        a task that only writes its payload (`TaskSpec.only_writes`). Such an instance
        needs no process, and a process costs more than the record.

        They give the records and the counts that `start` gives. A start that a missing
        row holds back, and one whose payload cannot be drawn, goes through `start`.

        The first function takes the entity. The second takes the arrival and the key,
        for a run in which nothing reads the entity: no statistics, nothing that waits
        for a change and no drain. It returns False, with nothing done, in any other.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            task: The task's name.

        Returns:
            Optional[Writer]: The two functions, or None when the task or the run
                needs a process for each instance.
        """
        env, ends, run = context.env, parts.ends, parts.run
        payload = self.template_of(task)
        if (
            payload is None
            or type(payload.payload) is not dict
            or payload.vars
            or payload.vars_once
            or payload.uses_previous
            or run.steps
            or run.on_unhandled_failure != "stop"
            or not env.steps_are_unseen
            or task in ends.ended
            or task in ends.tracked
            or task in ends.whole_flow
            or ends.flow_waiters.get(task)
        ):
            return None
        values, stats = context.values, env.stats
        ready = values.template(payload)
        if not ready.scopeless or ready.has_unique:
            return None
        draw = ready.value
        looked_up = {*(self.gates.get(task) or ()), *(payload.looks_up or ())}
        keeps, publish, record_of = values.keeps(task), env.publish_event, values.record
        # Whether every task looked up has a row. A task that has one never has none
        has_rows = not looked_up
        counted = stats.enabled
        # A function that returns a name, which can come to mean another template
        function = self.specs[task].user_func
        given = None if hasattr(function, "only_template") else function

        def is_changed() -> bool:
            try:
                return given(None) is not payload  # type: ignore[misc]
            except NameError:
                return True

        watchers, refused = env.change_watchers, values.refused
        numbers = run.instances_of(task)

        def fail(entity: Entity, number: int, error: Exception) -> None:
            # The task's failure, as in a process
            failed = self.new_run(context, parts, task, entity, None, task_id=number)
            failed.drawn_error = error
            self.start_run(context, parts, failed)

        def write_key(arrival: str, key: str) -> bool:
            nonlocal has_rows
            if counted or run.draining or watchers or refused:
                return False
            if given is not None and is_changed():
                return False
            if not has_rows:
                has_rows = values.ready(looked_up)
                if not has_rows:
                    return False
            number = next(numbers)
            try:
                record = draw(None)
            except Exception as error:
                fail(Entity(key=key, arrival=arrival, attributes={}), number, error)
                return True
            publish(key, record, task, number, None, False, not keeps)
            if keeps:
                record_of(task, record, Entity(key=key, arrival=arrival, attributes={}))
            return True

        def write(entity: Entity) -> None:
            if (
                refused
                or (given is not None and is_changed())
                or not values.ready(looked_up)
            ):
                self.start(context, parts, task, entity, None)
                return
            number = next(numbers)
            try:
                record = draw(None)
            except Exception as error:
                fail(entity, number, error)
                return
            entity.entered = True
            run.entity_entered(entity)
            env.publish_event(entity.key, record, task, number)
            values.record(task, record, entity)
            stats.task_finished(task, number)
            env.notify_change()
            stats.flow_finished(entity.arrival)
            entity.ending = True
            if entity.ends_pending == 0:
                run.entity_left(entity)

        return write, write_key

    def start_run(
        self, context: "SimulationContext", parts: "Parts", run: TaskRun
    ) -> simpy.Process:
        """Starts an instance that was made before, as a process.

        Args:
            context: The context, for its environment.
            parts: The run's parts.
            run: The instance.
        """
        process = context.env.process(task_generator(run))
        run.reach(process)
        if run.child and parts.run.on_unhandled_failure == "continue":
            # Under `continue`, a child flow that fails with no task waiting for it
            # ends that flow, not the run; under `stop` the failure stops the run.
            process.callbacks.append(_defuse)
        return process

    def spawn_children(
        self,
        context: "SimulationContext",
        parts: "Parts",
        spec: Mapping[str, Any],
        parent: Optional[Entity],
        upstream: Optional[Upstream],
        scope: Optional[Scope] = None,
    ) -> None:
        """Starts the entities of a `spawn:` key or `on:` action: `count` of them, read
        once before the first starts, each by `spawn_entity`. The count and the `args`
        read `scope`, the spawning task's names when it is given, and the run and the
        parent's attributes otherwise; each child reads its `args` once.

        A count of 0 or less starts none, as `range` gives none. A function of the
        entity gives the count, and a result that is not a whole number (a boolean
        counts as 1) raises `TypeError`, as `range(2.0)` does.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            spec: The `spawn:` key or `on:` action.
            parent: The spawning entity; None for none.
            upstream: What the spawning task hands on.
            scope: The spawning task's names; None reads the run and the parent's
                attributes.
        """
        count = spec["count"]
        if scope is None:
            scope = context.values.scope_of(parent)
        if callable(count):
            count = count(parent)
        elif isinstance(count, Expression):
            count = count.evaluate(scope)
        elif isinstance(count, Gen):
            count = context.values.evaluate(count, scope)
        if isinstance(count, bool):
            count = int(count)
        try:
            count = operator.index(count)
        except TypeError:
            raise TypeError(
                f"the spawn count of task '{spec['task']}' gave {count!r}, which is "
                f"not a whole number"
            ) from None
        args = spec.get("args")
        for _ in range(count):
            self.spawn_entity(
                context,
                parts,
                spec["task"],
                parent,
                upstream,
                spec["after"],
                spec.get("copy_attributes", False),
                None if args is None else context.values.evaluate(dict(args), scope),
            )

    def spawn_entity(
        self,
        context: "SimulationContext",
        parts: "Parts",
        task: str,
        parent: Optional[Entity],
        upstream: Optional[Upstream],
        after: Optional[float],
        copy_attributes: bool = False,
        arg_values: Optional[Dict[str, Any]] = None,
    ) -> simpy.Process:
        """Starts `task` as the first task of a new entity, keyed `<task>-n`, with
        `parent` as its `spawned_by` and `attr.parent` the parent's key.

        Without `after` the entity is made and counted in now; with `after` a wrapper
        named after the task makes and counts it in when the task starts, built with
        SimPy's `start_delayed` so the events order as SimPy's.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            task: The new entity's first task.
            parent: The spawning entity; None for none.
            upstream: What the spawning task hands on.
            after: The delay before the task starts; None for now.
            copy_attributes: Whether the new entity starts with the parent's attributes.
            arg_values: The names the new flow reads as `arg.<name>`.
        """
        parent_key = parent.key if parent is not None else None

        # Copied now, also with `after`, because the parent goes on and changes its own.
        # A copy is one level deep: a nested mapping stays shared with the parent
        copied = dict(parent.attributes) if copy_attributes and parent else {}

        def make() -> Any:
            entity = parts.run.arrivals.new_entity(
                task, ({**copied, "parent": parent_key}, None)
            )
            entity.spawned_by = parent
            entity.entered = True
            parts.run.entity_entered(entity)
            run = self.new_run(
                context, parts, task, entity, upstream, kwargs={}, arg_values=arg_values
            )
            return run, task_generator(run)

        if after is None:
            run, gen = make()
            process = context.env.process(gen)
            run.reach(process)
            return process

        def wrapper() -> Any:
            return (yield from make()[1])

        delayed = wrapper()
        delayed.__name__ = task  # type: ignore[attr-defined]
        import simpy.util

        return simpy.util.start_delayed(context.env, delayed, after)

    def run_on_action(
        self,
        context: "SimulationContext",
        parts: "Parts",
        action: Dict[str, Any],
        owner: str,
        entity: Optional[Entity],
        upstream: Optional[Upstream],
        names: Optional[Mapping[str, Any]] = None,
        scope: Optional[Scope] = None,
    ) -> None:
        """Runs one `on:` action: fire a signal, spawn a new entity, interrupt a
        task, or set a registry value. `owner` labels the action for a warning,
        `entity` is the entity it runs for, and `upstream` is what a spawn hands on.
        An entry with `when` runs only when its expression is true in the entity's
        scope, which is read before any value is evaluated.
        A value that holds a generator is evaluated first, over the entity's
        attributes and, for a task's action, the task's `scope`: its vars, `arg`, `item`,
        `upstream`, `process` and the rest.

        Args:
            context: The context, for its public reads.
            parts: The run's parts.
            action: The `on:` entry.
            owner: What the action belongs to, for a warning.
            entity: The entity it runs for; None for none.
            upstream: What a spawn hands on.
            names: The bare names its expressions read; None for none.
            scope: The task's scope, for a task's action; None otherwise.
        """
        needs_scope = action.get("when") is not None or (
            "spawn" not in action
            and (
                has_generator(action)
                or isinstance(action.get("fire", {}).get("signal"), Reference)
            )
        )
        if scope is None and needs_scope:
            assert parts.scope is not None
            scope = parts.scope.scope(
                upstream,
                {} if entity is None else entity.attributes,
                names=names,
                entity=None if entity is None else entity.key,
            )
        when = action.get("when")
        if when is not None:
            assert scope is not None
            if not when.evaluate(scope):
                return
        # A spawn reads its count and its args itself, once for each child
        if needs_scope and scope is not None and "spawn" not in action:
            action = context.values.evaluate(action, scope)
        if "fire" in action:
            spec = action["fire"]
            copied = self.copy_outcome(parts, spec, entity)
            if copied is None:
                logger.warning(
                    "the on: action of %s fires '%s' from '%s', which has nothing "
                    "to copy yet; it fires nothing",
                    owner,
                    spec["signal"],
                    spec["from"],
                )
                return
            ok, value = copied
            target = spec["signal"]
            if isinstance(target, Reference):
                assert scope is not None
                target = parts.run.families.open_reference(target, scope)
            parts.run.signals.fire(
                target,
                ok,
                value,
                entity,
                urgent=spec.get("urgent", False),
                after=spec.get("after"),
                priority=spec.get("priority"),
                defused=spec.get("defused", False),
            )
        elif "spawn" in action:
            self.spawn_children(
                context, parts, action["spawn"], entity, upstream, scope
            )
        elif "activate" in action:
            parts.run.arrivals.set_arrivals(action["activate"], True)
        elif "deactivate" in action:
            parts.run.arrivals.set_arrivals(action["deactivate"], False)
        elif "resume" in action:
            spec = action["resume"]
            parts.run.resume(
                spec["task"],
                spec.get("where"),
                spec.get("value"),
                spec.get("limit"),
                scope,
            )
        elif "interrupt" in action:
            spec = action["interrupt"]
            where = spec.get("where")
            context.interrupt(
                spec["task"],
                where=Expression(where) if isinstance(where, str) else where,
                cause=spec.get("cause"),
            )
        else:
            apply_step(context.env, action["path"], action["value"])

    def copy_outcome(
        self, parts: "Parts", fire: Dict[str, Any], entity: Optional[Entity]
    ) -> Optional[Tuple[bool, Any]]:
        """The outcome a `fire` action fires with: its literal `value`, as a success or,
        with `fail`, as the reason of a failure, or the outcome `from` copies from a
        signal or a task. None when there is nothing to copy (a signal not fired, a task
        with no ended instance, or no entity).

        Args:
            parts: The run's parts.
            fire: The `fire` action.
            entity: The entity the action runs for; None for none.
        """
        source = fire["from"]
        if source is None:
            return not fire.get("fail", False), fire["value"]
        if source in parts.run.signals.made:
            signal = parts.run.signals.made[source]
            if signal.ok is None:
                return None
            return signal.ok, signal.value
        # a task: copy its last-ended instance on this entity
        if (
            entity is None
            or entity.last_ended is None
            or source not in entity.last_ended
        ):
            return None
        event = entity.last_ended[source]
        if event.ok:
            return True, event.value
        return False, getattr(event.value, "reason", event.value)
