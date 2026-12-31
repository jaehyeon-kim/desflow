"""Scenarios: registry changes and ground-truth records at set simulation times.

`run_scenario` is a SimPy process any API can start. Each step applies at its time
on the simulation clock, so a scenario repeats exactly and works at `factor: 0`. A
step is scheduled as an urgent event, as SimPy schedules its own `until`, so it
applies before every other model event at that time: an arrival gap drawn at that
moment already uses a new rate. A step at or after the run's `until` never applies,
except a `daily` one while the run drains.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
    Union,
)

from simpy.events import Event

from desflow.builder.daily import (
    checked_daily,
    checked_days,
    due_steps,
    has_daily,
)
from desflow.core.environment import schedule_urgent
from desflow.core.expressions import Expression
from desflow.core.registry import ParamRejected
from desflow.models.scenario import Step
from desflow.models.settings import Setting, plain
from desflow.utils import checked_seconds, suggestion
from desflow.values.models import has_generator

if TYPE_CHECKING:
    from desflow.core.registry import SimulationRegistry

STEP_KEYS = (
    "at",
    "daily",
    "days",
    "path",
    "key",
    "value",
    "record",
    "interrupt",
    "activate",
    "deactivate",
)
# The keys that turn arrivals on or off, as a task's `activate` and `deactivate` do
SWITCH_KEYS = ("activate", "deactivate")


def check_step(step: Union[Step, Mapping[str, Any]]) -> dict:
    """
    Checks one scenario step and returns it with `at` in seconds, or with `daily` as
    `HH:MM` and `days` as a list.

    Args:
        step: A `Step`, or a mapping with `at`, or `daily` and maybe `days`, and a `path` and
            `value`, a `record`, an
            `interrupt`, an `activate` or `deactivate` (an arrival name or a list of
            them), or more than one; `activate` and `deactivate` take the place of
            `path` and `value`. A `key` beside the `path` of a mapping variable sets
            that one key, or removes it when `value` is None.

    Returns:
        dict: The step, with its time in one form.

    Raises:
        ValueError: If a key is unknown, `at` is missing or negative, `daily` or
            `days` is malformed or beside an `at`, a path has no
            value, a value has no path, a path is not text, a key has no path or is
            not text, a record is not a mapping,
            the step does nothing, an interrupt names no task (a `handle` is the
            interrupt key of a task, not of a step) or a task that is not text, or
            an interrupt's `where` is not text or an `Expression`, or is text that
            is not a valid expression, or an `activate` or `deactivate` is not a name
            or a list of names, or stands beside a `path`.
    """
    step = plain(step)
    if isinstance(step, Mapping) and isinstance(step.get("interrupt"), Setting):
        step = {**step, "interrupt": plain(step["interrupt"])}
    unknown = set(step) - set(STEP_KEYS)
    if unknown:
        raise ValueError(
            f"a scenario step does not take {', '.join(sorted(unknown))}"
            + (
                suggestion(sorted(unknown)[0], STEP_KEYS)
                or f"; it takes {', '.join(STEP_KEYS)}"
            )
        )
    when = _checked_time(step)
    if ("path" in step) != ("value" in step):
        raise ValueError("a scenario step's path and value go together")
    if not ({"path", "record", "interrupt", *SWITCH_KEYS} & set(step)):
        raise ValueError(
            "a scenario step needs a path and value, a record, an interrupt, or an "
            "activate or deactivate"
        )
    for key in SWITCH_KEYS:
        if key in step:
            _check_switch(step, key)
    if "path" in step and not isinstance(step["path"], str):
        raise ValueError(
            f"a scenario step's path is text, such as 'S.arrival.a.rate', got "
            f"{step['path']!r}"
        )
    if step.get("key") is not None:
        if "path" not in step:
            raise ValueError("a scenario step's key needs a path and value")
        if not isinstance(step["key"], str):
            raise ValueError(f"a scenario step's key is text, got {step['key']!r}")
    if "record" in step and not isinstance(step["record"], Mapping):
        raise ValueError(
            f"a scenario step's record is a mapping of names to values, got "
            f"{step['record']!r}"
        )
    action = step.get("interrupt")
    if action is not None and (
        not isinstance(action, Mapping) or action.get("task") is None
    ):
        raise ValueError(
            "a scenario step interrupts a task; a handle is the interrupt key of "
            "a task, which knows the names it opened"
            if isinstance(action, Mapping) and action.get("handle") is not None
            else "a scenario step's interrupt names the task to interrupt"
        )
    if action is not None and not isinstance(action["task"], str):
        raise ValueError(
            f"a scenario step's interrupt names the task by its text, got "
            f"{action['task']!r}"
        )
    where = action.get("where") if action is not None else None
    if isinstance(where, str):
        try:
            Expression(where)
        except ValueError as exc:
            raise ValueError(f"a scenario step's interrupt where: {exc}") from None
    elif where is not None and not isinstance(where, Expression):
        raise ValueError(
            "a scenario step's interrupt where is a condition, as text or an "
            f"Expression, not {where!r}"
        )
    others = {k: v for k, v in step.items() if k not in ("at", "daily", "days")}
    return {**when, **others}


def _checked_time(step: Mapping[str, Any]) -> dict:
    """The keys that say when a step applies, checked."""
    daily, days = step.get("daily"), step.get("days")
    if daily is not None:
        if step.get("at") is not None:
            raise ValueError("a scenario step takes at or daily, not both")
        found: dict = {"daily": checked_daily(daily)}
        if days is not None:
            found["days"] = checked_days(days)
        return found
    if days is not None:
        raise ValueError(
            "a scenario step's days go with daily, a time of day such as '08:00'"
        )
    if "at" not in step:
        raise ValueError("a scenario step needs at, or daily for a time of day")
    try:
        return {"at": checked_seconds(step["at"], "a scenario step's at", ends=True)}
    except ValueError as exc:
        raise ValueError(f"{exc}; at must be 0 or more") from None


def _check_switch(step: Mapping[str, Any], key: str) -> None:
    """Refuses an `activate` or `deactivate` that is not an arrival name or a list of
    them, or that stands beside a `path`, whose place it takes."""
    if "path" in step:
        raise ValueError(
            f"a scenario step takes a path and value, or {key}, not both; write "
            "them as two steps at the same time"
        )
    names = step[key]
    if isinstance(names, str):
        return
    if not (
        isinstance(names, (list, tuple))
        and names
        and all(isinstance(name, str) for name in names)
    ):
        raise ValueError(
            f"a scenario step's {key} is an arrival name or a list of them, got "
            f"{names!r}"
        )


def _switched_arrivals(step: Mapping[str, Any], key: str) -> List[str]:
    """The arrivals a step's `activate` or `deactivate` names, as a list.

    Args:
        step: The step.
        key: `activate` or `deactivate`.

    Returns:
        List[str]: The names; none when the step has no such key.
    """
    names = step.get(key)
    if names is None:
        return []
    return [names] if isinstance(names, str) else list(names)


def run_scenario(
    env: Any,
    steps: Iterable[Union[Step, Mapping[str, Any]]],
    until: Optional[float] = None,
    interrupt: Optional[Callable[..., Any]] = None,
    evaluate: Optional[Callable[[Any], Any]] = None,
    switch: Optional[Callable[[List[str], bool], None]] = None,
    drains: bool = False,
):
    """
    Applies each step at its time, in time order and, at equal times, in the order
    given. A step's `at` counts from when this process starts, the start of the run
    when it is started with the model, so it does not depend on `initial_time`. A
    step with `daily` applies each day, or on its `days`, when the clocks of the
    environment's `timezone` show that time, counted from its `logical_start_time`.
    On a day whose clocks skip the time it applies at the first moment after the gap,
    and when they show it twice, at the first.

    A step with a `path` and `value` changes the registry, and each `on_change`
    callback receives the change with the source `"scenario"`; one with a `record`
    publishes a ground-truth record of the change (`env.publish_label`); one with an
    `interrupt`, `{task, where, cause}`, calls `interrupt(task, where=..., cause=...)`,
    which the builder and YAML pass as `context.interrupt`; one with an `activate`
    or `deactivate` calls `switch(names, on)`, which turns the arrivals on or off as
    a task's `activate` and `deactivate` do.

    Args:
        env: The environment.
        steps: The steps, each a `Step` or a mapping with the names of its fields.
        until: The run's end, a reading of the clock; steps due at or after it are
            dropped, as an event due at exactly `until` does not run.
        interrupt: What an `interrupt` step calls; such steps need it.
        evaluate: Evaluates a value that holds a generator when its step is due;
            the builder and YAML pass the run's value runtime. A `value` is
            evaluated before the change, a `record` after it, so a `param` in the
            record reads the new value.
        switch: What an `activate` or `deactivate` step calls, with the arrival
            names and True to turn them on or False to turn them off; such steps
            need it.
        drains: Whether the run drains after `until`: the daily steps then go on after
            it.

    Raises:
        ValueError: If a step is malformed, or has `daily` and the environment has no
            `logical_start_time`.
        ParamRejected: When the run reaches a step whose value the registry refuses,
            such as an exponential rate of 0. It stops the run, as any exception in
            a process does. The builder and a blueprint check the values with the
            run's overrides before the clock starts, so their runs reach it only
            when an ingress message, an `on:` action or a process has changed a
            related value before the step.
    """
    checked = [check_step(step) for step in steps]
    daily_steps = has_daily(checked)
    start = env.start_datetime if daily_steps and env.start_is_given else None
    zone = env.zone if daily_steps else None
    # `at` counts from the start of the run, the moment this process starts, so a
    # run with an initial_time of 8 h applies a step at 30 min at 8.5 h
    for at, _index, step in due_steps(checked, env.now, start, zone):
        after = until is not None and at >= until
        if after and (not drains or step.get("daily") is None):
            if drains and daily_steps:
                continue  # a daily step may still come
            return
        if at > env.now:
            if after:
                # An event of desflow's own, so the drain sees when no entity can move
                yield schedule_urgent(env, env.internal_event(), at - env.now)
            else:
                yield _urgent_timeout(env, at - env.now)
        env._step_value = step.get("value")
        apply_step(
            env,
            step.get("path"),
            step.get("value"),
            record=step.get("record"),
            interrupt=interrupt,
            action=step.get("interrupt"),
            source="scenario",
            refuse=True,
            evaluate=evaluate,
            key=step.get("key"),
        )
        env._step_value = None
        for key, on in (("activate", True), ("deactivate", False)):
            names = _switched_arrivals(step, key)
            if names:
                if switch is None:
                    raise ValueError(f"an {key} step needs a switch function")
                switch(names, on)


def apply_step(
    env: Any,
    path: Optional[str],
    value: Any = None,
    record: Optional[Mapping[str, Any]] = None,
    interrupt: Optional[Callable[..., Any]] = None,
    action: Optional[Mapping[str, Any]] = None,
    source: Optional[str] = None,
    refuse: bool = False,
    evaluate: Optional[Callable[[Any], Any]] = None,
    key: Optional[str] = None,
) -> None:
    """Applies one change: a registry `path` and `value`, a ground-truth `record`,
    and an `interrupt` action. Shared by `run_scenario` and an `on:` list's actions,
    so the registry changes by one path.

    Args:
        env: The environment, for the registry and `publish_label`.
        path: A registry path to set, or None.
        value: The value to set at `path`.
        record: A ground-truth record to publish, or None.
        interrupt: The function an `action` calls, as `run_scenario` takes it.
        action: An `{task, where, cause}` interrupt, or None.
        source: Where the registry change came from, as `ParamChange.source` records
            it; `run_scenario` passes `"scenario"`, and a model's own `on:` action
            passes none.
        refuse: Raise `ParamRejected` for a value the registry refuses, instead of
            logging it and going on. `run_scenario` passes True, so a refused step
            stops the run at its time; an `on:` action keeps the default.
        evaluate: Evaluates a `value`, `record` or `cause` that holds a generator,
            or None when there is none to evaluate.
        key: The one key of the mapping at `path` to set, or to remove when `value` is
            None. The record then holds the old and new value of that key.

    Raises:
        ParamRejected: If `refuse` is True and the registry refuses the value.
    """
    old = new = None
    if path is not None:
        if evaluate is not None and has_generator(value):
            value = evaluate(value)
        old = env.registry.get(path).value
        # The record below stands for the one that a fault's rate would publish
        env.labels_change = record is not None
        try:
            if refuse:
                env.registry.change(path, value, source=source, key=key)
            else:
                env.registry.update(path, value, source=source, key=key)
        finally:
            env.labels_change = False
        new = env.registry.get(path).value
        if key is not None and isinstance(old, dict):
            old, new = old.get(key), new.get(key)
    if record is not None:
        if evaluate is not None and has_generator(record):
            record = evaluate(record)
        env.publish_label(record, path=path, old=old, new=new)
    if action is not None:
        if interrupt is None:
            raise ValueError("an interrupt step needs an interrupt function")
        cause = action.get("cause")
        if evaluate is not None and has_generator(cause):
            cause = evaluate(cause)
        interrupt(action["task"], where=action.get("where"), cause=cause)


def key_problem(registry: "SimulationRegistry", path: str, what: str) -> Optional[str]:
    """What is wrong with a `key` beside `path`, or None: only a mapping has keys.

    Args:
        registry: A registry that holds the path.
        path: The path.
        what: What has the key, such as `a step`, for the message.
    """
    if registry.holds_mapping(path):
        return None
    return f"'{path}' holds no mapping, so {what} takes no key"


def walk_steps(
    steps: Iterable[Tuple[float, Optional[str], Any, Optional[str]]],
    registry: "SimulationRegistry",
    is_member: Callable[[str], bool],
    order: Optional[Iterable[int]] = None,
) -> Iterator[Tuple[int, Optional[str], Any]]:
    """Applies scenario steps to a scratch registry in the order the run applies
    them, and yields each step's index with the problem found, so each caller words
    its own message.

    The steps go in time order, and `sorted` is stable, so steps at one time keep
    the order they are written in. A step with no path or with the path of a family
    member is not applied, and nor is a generated value, which is known only when
    the step is due.

    Args:
        steps: Each step's time, path, value and key, in the order they are written.
            The time is not read when `order` is given.
        registry: The scratch registry, which the walk changes.
        is_member: Whether a path names an attribute of a member of a family.
        order: The places of the steps in the order the run applies them, for steps
            of which some are daily; by default that of their times.

    Yields:
        Tuple[int, Optional[str], Any]: `(index, None, None)` for a step with no
        problem; `(index, "path", None)` when its path is not in the registry;
        `(index, "value", reason)` when the registry refuses the value;
        `(index, "key", reason)` when it has a key and the path holds no mapping.
        The walk ends after the first problem.
    """
    written = list(steps)
    if order is None:
        order = sorted(range(len(written)), key=lambda index: written[index][0])
    for index in order:
        _at, path, value, key = written[index]
        if path is None or is_member(path):
            yield index, None, None
            continue
        try:
            registry.get(path)
        except KeyError:
            yield index, "path", None
            return
        problem = None if key is None else key_problem(registry, path, "a step")
        if problem is not None:
            yield index, "key", problem
            return
        if has_generator(value):
            yield index, None, None
            continue
        try:
            registry.change(path, value, key=key)
        except ParamRejected as exc:
            yield index, "value", exc.reason
            return
        yield index, None, None


def _urgent_timeout(env: Any, delay: float) -> Event:
    """A timeout scheduled urgent, so it runs before normal events at its time."""
    return schedule_urgent(env, Event(env), delay)
