"""The settings of a model's tasks, resources, signals and runs, as classes.

Each has the names that a blueprint has at the same place. A builder method takes the
class or a mapping of the same names, and checks what the values may be.
"""

from typing import Any, ClassVar, Dict, List, Optional, Tuple, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

# A number, a duration such as `"10 min"`, an expression, a generator of
# `desflow.values` or a function: the method that takes the setting checks it
Place = Any


class Setting(BaseModel):
    """A setting that a mapping of the same names can also give."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    def as_mapping(self) -> Dict[str, Any]:
        """The setting as a mapping of the names that were given.

        A name given as None is left out, except `value`, whose None means something.
        """
        found = {}
        for name, field in type(self).model_fields.items():
            value = getattr(self, name)
            if name in self.model_fields_set and (value is not None or name == "value"):
                found[field.alias or name] = plain(value)
        return found


def plain(value: Any) -> Any:
    """A value with each `Setting` in it as a mapping.

    Args:
        value: A setting, a list or a mapping that may hold settings, or anything else.

    Returns:
        Any: The mapping, or the value itself when it holds no setting.
    """
    if isinstance(value, Setting):
        return value.as_mapping()
    if type(value) is dict:
        read = {name: plain(each) for name, each in value.items()}
        return read if any(read[name] is not value[name] for name in value) else value
    if type(value) in (list, tuple):
        items = [plain(each) for each in value]
        changed = any(new is not old for new, old in zip(items, value))
        return type(value)(items) if changed else value
    return value


class Member(Setting):
    """One member of a family of resources, stores, containers or signals.

    Attributes:
        of: The family's name, or a list of declared names that `key` picks from.
        key: The member's key: a constant or an expression.
        lowest: An expression read for each member, in place of `key`. The member with
            the lowest result is taken.
    """

    of: Union[str, List[str]]
    key: Any = None
    lowest: Optional[str] = None


Named = Union[str, Member]


class Rule(Setting):
    """One rule of a `Next`: a condition and the task it leads to.

    Attributes:
        condition: The expression.
        task: The task that runs when it holds.
    """

    condition: str
    task: str


class Next(Setting):
    """The task that follows, chosen by rules in order or by weights.

    Attributes:
        when: The rules. The first whose condition holds decides.
        default: The task when no rule holds.
        weights: A weight for each task, in place of `when` and `default`. Each is a
            number or an expression.
    """

    when: Optional[List[Rule]] = None
    default: Optional[str] = None
    weights: Optional[Dict[str, Union[int, float, str]]] = None


class Request(Setting):
    """A request for a unit of a resource, with its own priority.

    Attributes:
        resource: The resource.
        priority: A number or an expression. The lowest is served first.
        preempt: Whether it may take a unit from a task of a higher number.
        patience: The longest wait for the unit, for a task's `seize` only.
    """

    resource: Named
    priority: Optional[Union[int, float, str]] = None
    preempt: Optional[Union[bool, str]] = None
    patience: Place = None


class After(Setting):
    """A timeout that ends with a value.

    Attributes:
        after: The time to wait.
        value: What the waiter receives.
    """

    after: Place
    value: Any = None


class Running(Setting):
    """The running instances of a task.

    Attributes:
        task: The task.
        where: An expression that picks some of the instances.
        whole_flow: True waits for the end of the whole flow of each.
    """

    task: str
    where: Optional[str] = None
    whole_flow: bool = False


class Group(Setting):
    """When a wait with `each` is done.

    Attributes:
        at_least: How many of its events must be done.
        when: An expression that must hold, in place of `at_least`.
    """

    at_least: Optional[Union[int, str]] = None
    when: Optional[str] = None


class Wait(Setting):
    """What a task waits for, or opens to wait for later. It has one kind of event.

    Attributes:
        task: A task that runs for the same entity.
        args: What that task's flow reads as `arg.<name>`.
        share_args: True gives it the arguments of this flow.
        timeout: A time to wait, or an `After`.
        signal: A signal.
        condition: An expression that must hold.
        request: A unit of a resource: its name, or a `Request`.
        get: What to take from a store or a container.
        put: What to add to a store or a container.
        running: The running instances of a task.
        handle: An event that the flow opened.
        index: One element of an opened group, with `handle`.
        suspend: True waits until a `Resume` names the task.
        any: Named waits, of which one must be done.
        all: Named waits, which must all be done.
        at_least: How many of the waits in `of` must be done.
        when: An expression on the waits in `of` that must hold.
        of: The named waits of `at_least` or `when`.
        each: A number or a list. `branch` is made once for each element.
        branch: The wait made for each element.
        group: `all`, `any` or a `Group`, with `each`.
    """

    KINDS: ClassVar[Tuple[str, ...]] = (
        "task",
        "timeout",
        "signal",
        "condition",
        "request",
        "get",
        "put",
        "running",
        "handle",
        "suspend",
        "any",
        "all",
        "at_least",
        "when",
        "each",
    )

    task: Optional[str] = None
    args: Optional[Dict[str, Any]] = None
    share_args: Optional[bool] = None
    timeout: Place = None
    signal: Optional[Named] = None
    condition: Optional[str] = None
    request: Optional[Union[Named, Request]] = None
    get: Any = None
    put: Any = None
    running: Optional[Running] = None
    handle: Optional[str] = None
    index: Optional[Union[int, str]] = None
    suspend: Optional[bool] = None
    any: Optional[Dict[str, "Wait"]] = None
    all: Optional[Dict[str, "Wait"]] = None
    at_least: Optional[int] = None
    when: Optional[str] = None
    of: Optional[Dict[str, "Wait"]] = None
    each: Place = None
    branch: Optional["Wait"] = None
    group: Optional[Union[str, Group]] = None

    @model_validator(mode="after")
    def _one_kind(self) -> "Wait":
        given = [name for name in self.KINDS if getattr(self, name) is not None]
        if len(given) != 1:
            raise ValueError(
                f"a wait has exactly one of {', '.join(self.KINDS)}, and this has "
                f"{' and '.join(given) or 'none'}"
            )
        return self


class Release(Setting):
    """The unit that a task gives back.

    Attributes:
        resource: The resource.
        task: With `resource`, the task whose instances hold the units.
        where: An expression that picks some of those instances.
        handle: The name of an opened request, in place of `resource`.
        index: One element of an opened group, with `handle`.
    """

    resource: Optional[Named] = None
    task: Optional[str] = None
    where: Optional[str] = None
    handle: Optional[str] = None
    index: Optional[Union[int, str]] = None


class Cancel(Setting):
    """The opened event that a task cancels.

    Attributes:
        handle: The name it was opened under.
        index: One element of an opened group.
    """

    handle: str
    index: Optional[Union[int, str]] = None


class Interrupt(Setting):
    """What to interrupt.

    Attributes:
        task: The task whose running instances are interrupted.
        where: An expression that picks some of the instances.
        cause: What the interrupted task reads as `cause`.
        handle: The name of an opened child flow, in place of `task`.
        index: One element of an opened group, with `handle`.
    """

    task: Optional[str] = None
    where: Optional[str] = None
    cause: Any = None
    handle: Optional[str] = None
    index: Optional[Union[int, str]] = None


class Resume(Setting):
    """The suspended instances to wake.

    Attributes:
        task: Their task.
        where: An expression that picks some of them.
        value: What each one's wait receives.
        limit: The most to wake. All of them by default.
    """

    task: str
    where: Optional[str] = None
    value: Any = None
    limit: Place = None


class Spawn(Setting):
    """New entities to start.

    Attributes:
        task: The task each begins at.
        after: The time from now to their start.
        count: How many. One by default.
        copy_attributes: True gives each a copy of this entity's attributes.
        args: What each one's flow reads as `arg.<name>`.
    """

    task: str
    after: Place = None
    count: Place = 1
    copy_attributes: bool = False
    args: Optional[Dict[str, Any]] = None


class Fire(Setting):
    """A signal to fire.

    Attributes:
        signal: The signal.
        value: What its waiters receive.
        from_: The signal or task whose outcome it copies, in place of `value`.
        urgent: True fires it before the other events of its time.
        after: The time from now to the firing.
        priority: Its order among the events of its time, the lowest first.
        fail: True fails the signal, with `value` as the reason.
        defused: True lets the run go on when nothing handles the failure.
    """

    signal: Named
    value: Any = None
    from_: Optional[str] = Field(default=None, alias="from")
    urgent: bool = False
    after: Place = None
    priority: Optional[int] = None
    fail: bool = False
    defused: bool = False


class On(Setting):
    """One action that runs when a task or a signal is done.

    Attributes:
        fire: A signal to fire.
        spawn: Entities to start.
        interrupt: Instances to interrupt.
        resume: Suspended instances to wake.
        activate: An arrival, or a list of them, to turn on.
        deactivate: An arrival, or a list of them, to turn off.
        path: A registry path to set, with `value`.
        key: The one key of the mapping variable at `path` to set, or to remove when
            `value` is None: text, or a generator that gives text.
        value: The value to set.
        when: An expression. The action is left out when it does not hold.
    """

    fire: Optional[Fire] = None
    spawn: Optional[Spawn] = None
    interrupt: Optional[Interrupt] = None
    resume: Optional[Resume] = None
    activate: Optional[Union[str, List[str]]] = None
    deactivate: Optional[Union[str, List[str]]] = None
    path: Optional[str] = None
    key: Any = None
    value: Any = None
    when: Optional[str] = None


class Listen(Setting):
    """Actions that run when an event happens, while the task goes on.

    Attributes:
        signal: The signal to listen to.
        handle: An event that the flow opened, in place of `signal`.
        index: One element of an opened group, with `handle`.
        on: The actions.
    """

    signal: Optional[Named] = None
    handle: Optional[str] = None
    index: Optional[Union[int, str]] = None
    on: List[On] = Field(default_factory=list)


class Batch(Setting):
    """Entities that one unit serves together.

    Attributes:
        size: How many close the batch.
        timeout: The longest that the first one waits.
        close_when: An expression that closes the batch early.
        started: `close` or `service`, when the `started` event is published.
        name: A name that tasks give to share one batch.
    """

    size: Place
    timeout: Place = None
    close_when: Optional[str] = None
    started: Optional[str] = None
    name: Optional[str] = None


class Decide(Setting):
    """A decision that a task asks a source for.

    Attributes:
        from_: The source, added with `add_decision`.
        into: The entity attribute that takes the answer.
        send: The values that the source decides on.
        timeout: The longest wait for the answer.
        default: The answer when none comes.
    """

    from_: str = Field(alias="from")
    into: str
    send: Optional[Dict[str, Any]] = None
    timeout: Place = None
    default: Any = None


class QueueOrder(Setting):
    """The order of a queue.

    Attributes:
        rank: An expression. The lowest is served first.
        ties: `fifo` or `lifo`, the order of equal ranks.
    """

    rank: str
    ties: Optional[str] = None


class PreemptRule(Setting):
    """When a request takes a unit from the task that holds it.

    Attributes:
        when: An expression on `request` and `holder`.
        victim: An expression. The holder with the highest result loses its unit.
    """

    when: Optional[str] = None
    victim: Optional[str] = None


class StartPlace(Setting):
    """Where a flow is when the run starts.

    Attributes:
        task: The task it is at.
        waiting: How long it has waited there.
        in_service: How long its service has gone on.
        unit: The named unit that serves it.
        args: What it reads as `arg.<name>`.
        branches: The place of each child flow that the task waits for: `done`, a
            `StartPlace`, or a list of them.
    """

    task: str
    waiting: Place = None
    in_service: Place = None
    unit: Optional[str] = None
    args: Optional[Dict[str, Any]] = None
    branches: Optional[
        Dict[str, Union[str, "StartPlace", List[Union[str, "StartPlace"]]]]
    ] = None


class StartEntity(StartPlace):
    """An entity that is in the model when the run starts.

    Attributes:
        key: Its key.
        arrival: The arrival it came from.
        attributes: What it carries.
    """

    key: Union[int, str]
    arrival: Optional[str] = None
    attributes: Optional[Dict[str, Any]] = None


class Stop(Setting):
    """What ends a run before `until`.

    Attributes:
        signal: A signal, at its next firing.
        condition: An expression, when it first holds.
    """

    signal: Optional[Named] = None
    condition: Optional[str] = None


class Segment(Setting):
    """One part of a run, after which a reading of the run is published.

    Attributes:
        until: The time at which it ends.
        stop: What ends it, in place of `until`.
        look: A task whose new entity runs at the end of the part, before the other
            events of that time.
        sync: True sets the clock to the wall clock as the part starts.
    """

    until: Place = None
    stop: Optional[Union[str, Stop]] = None
    look: Optional[str] = None
    sync: Optional[bool] = None


class Drain(Setting):
    """How a run ends once its arrivals have stopped.

    Attributes:
        limit: The longest it goes on after `until`.
    """

    limit: Place = None


Wait.model_rebuild()
StartPlace.model_rebuild()
StartEntity.model_rebuild()
