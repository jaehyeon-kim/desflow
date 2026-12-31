import copy
import logging
import math
import numbers
import re
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional

from simpy import Environment
from simpy.resources.store import StoreGet

from desflow.models.distributions import get_distribution
from desflow.internal import InternalStore
from desflow.utils import mean_note, suggestion
from desflow.core.rules import check_capacity, exceeds_float
from desflow.models.params import (
    CapacityConfig,
    DistributionConfig,
    SimParameter,
    check_distribution,
    check_parameter_values,
)

logger = logging.getLogger(__name__)


_DISTRIBUTION_KINDS = ("service", "arrival", "breakdown", "incidents")
_AS_GIVEN_KINDS = (*_DISTRIBUTION_KINDS, "containers", "faults")
_SEQUENCE_TYPES = (list, tuple, set, frozenset, dict)
_CAPACITY_KINDS = ("resources", "containers", "stores")
_CAPACITY_ATTRS = ("current_cap", "max_cap")
_NUMBER_TYPES = (int, float)
# A number between this and its negative is finite, and a float can hold it
_LARGEST_SHORT = 1e300


def _is_number(value: Any) -> bool:
    """Whether `value` is an int or a float, and not a bool."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@dataclass(frozen=True)
class _PathKind:
    """What a registry path is, recorded when the path is registered.

    Attributes:
        kind (str): The section it belongs to: `arrival`, `service`, `resources`,
            `containers`, `stores`, `breakdown`, `incidents`, `variables` or
            `faults`.
        config (str): The path of its config object, as `Shop.resources.desk`.
        attr (str): The attribute or key of that config it sets, as `current_cap`.
    """

    kind: str
    config: str
    attr: str


def _stored_as_given(kind: str, current: Any, new: Any) -> bool:
    """Whether a live update is stored as written, with no cast to the current type.

    That holds for a distribution parameter (of an arrival, a service step or a
    breakdown) or a container value that gets a number or a bool, and for a variable
    that gets a finite number, when the current value is a number. Infinity and NaN
    are not finite, so they go to the cast to the current type, which refuses them
    over an integer variable.
    """
    if not _is_number(current):
        return False
    if kind in _AS_GIVEN_KINDS:
        return _is_number(new) or isinstance(new, bool)
    if kind == "variables" and isinstance(new, bool):
        return True
    if kind == "variables" and _is_number(new):
        return not exceeds_float(new) and math.isfinite(new)
    return False


def _same_container(current: Any, new: Any) -> bool:
    """Whether `new` is a container that converts to the type of `current` whole.

    A list, tuple or set converts to another of them; a mapping stays a mapping.
    Text, bytes, numbers and a mapping over a list would lose or reshape their
    content in a cast.
    """
    return isinstance(new, _SEQUENCE_TYPES) and isinstance(current, dict) == isinstance(
        new, dict
    )


def queue_limit_value(path: str, value: Any) -> Optional[int]:
    """The waiting-line limit a write to a `queue_limit` path means.

    Args:
        path: The path, for the message.
        value: None for no limit, a whole number of 0 or more (a NumPy integer or a
            whole float too), or text that is one, such as `4`, `4.0` or `1e3`, as
            a capacity reads text.

    Returns:
        Optional[int]: The limit, or None for no limit.

    Raises:
        ParamRejected: If `value` is anything else, such as a negative number, a
            fraction, `true` or text that is not a whole number.
    """
    number = value
    if isinstance(value, str):
        text = value.strip()
        number = _read_number(text)
    if value is None:
        return None
    _refuse_oversized(path, value, number)
    if (
        isinstance(number, bool)
        or not isinstance(number, numbers.Real)
        or not math.isfinite(number)
        or number != int(number)  # type: ignore[call-overload]
        or number < 0
    ):
        raise ParamRejected(
            path,
            value,
            f"'{path}' is a whole number of 0 or more, or null for no limit, got "
            f"{value!r}",
        )
    return int(number)


def _is_capacity(registered: _PathKind) -> bool:
    """Whether a path is a `current_cap` or `max_cap` of a resource, container or store."""
    return registered.kind in _CAPACITY_KINDS and registered.attr in _CAPACITY_ATTRS


def _within(registered: _PathKind, written: Any, bound: Any) -> Any:
    """A capacity clamped to `bound`, in the type a capacity of its holder has.

    A resource's or a store's capacity is a whole number, so a finite bound, even one
    given as `5.0`, clamps to that whole number, not to a float. A container's keeps
    the type of the value written.
    """
    if registered.kind == "containers":
        return type(written)(bound)
    return int(bound) if bound != written and math.isfinite(bound) else bound


def _infinite_capacity(registered: _PathKind, value: Any) -> bool:
    """Whether `value` is infinity, or the text "inf", written to a capacity path."""
    if not _is_capacity(registered):
        return False
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            return False
    return isinstance(value, float) and math.isinf(value) and value > 0


_WHOLE_TEXT = re.compile(r"[+-]?[0-9]+")
_HOLDER_WORDS = {"resources": "resource", "containers": "container", "stores": "store"}


def _refusal(path: str, value: Any, reason: str) -> "ParamRejected":
    """A refusal of a live value, which `update` logs as the others, ending with
    "Update ignored."."""
    refused = ParamRejected(path, value, reason)
    refused._log = f"{reason}. Update ignored."
    return refused


def _refuse_oversized(path: str, value: Any, number: Any) -> None:
    """Refuses a number, or text of one, too large to convert to a float.

    Raises:
        ParamRejected: With a message that does not print the number.
    """
    if exceeds_float(number):
        raise _refusal(
            path,
            value,
            f"'{path}' got a number too large for a float, so it is not a value "
            f"the run can use",
        )


def _read_number(value: Any) -> Any:
    """The number a text means, when the whole text is one; any other value as given."""
    if not isinstance(value, str):
        return value
    text = value.strip()
    if _WHOLE_TEXT.fullmatch(text):
        try:
            return int(text)
        except ValueError:
            return value  # more digits than Python converts, past any float
    try:
        return float(text)
    except ValueError:
        return value


def _capacity_value(path: str, registered: _PathKind, value: Any) -> Any:
    """The `current_cap` or `max_cap` a write to a capacity path means.

    Raises:
        ParamRejected: With the declaration's text, if it is not a whole number of
            0 or more or infinity (a container's: a number of 0 or more). A negative
            `current_cap` passes, because the registry clamps it to 0.
    """
    whole = registered.kind != "containers"
    number = _read_number(value)
    _refuse_oversized(path, value, number)
    holder = registered.config.rsplit(".", 1)[-1]
    word = _HOLDER_WORDS[registered.kind]
    try:
        if number is None or isinstance(number, str):
            raise ValueError(
                f"{word} '{holder}' needs a {'whole ' if whole else ''}number of 0 "
                f"or more for {registered.attr}, got {value!r}"
            )
        # A live `current_cap` below 0 is clamped to 0, as the docs say; only its
        # kind (whole, not NaN, not a bool, not -inf) is checked here
        negative_ok = (
            registered.attr == "current_cap"
            and isinstance(number, numbers.Real)
            and not isinstance(number, bool)
            and float(number) > -math.inf
        )
        check_capacity(
            word, holder, registered.attr, abs(number) if negative_ok else number, whole
        )
    except ValueError as exc:
        raise _refusal(path, value, str(exc)) from None
    if math.isinf(number):
        return math.inf
    return int(number) if whole else number


def _level_value(path: str, value: Any) -> Any:
    """The container level a write means: a finite number, read from text."""
    number = _read_number(value)
    _refuse_oversized(path, value, number)
    if (
        isinstance(number, bool)
        or not isinstance(number, numbers.Real)
        or not math.isfinite(number)
    ):
        holder = path.rsplit(".", 2)[-2]
        raise _refusal(
            path,
            value,
            f"container '{holder}' needs a level that is a finite number, got "
            f"{value!r}",
        )
    # A level written as text is a float, "4" as 4.0
    return float(number) if isinstance(value, str) else number


def _speed_value(path: str, value: Any) -> float:
    """The speed a unit takes for `value`: a number above 0, or text of one.

    Raises:
        ParamRejected: For any other value.
    """
    try:
        speed = math.nan if isinstance(value, bool) else float(value)
    except (TypeError, ValueError, OverflowError):
        speed = math.nan
    if not 0 < speed < math.inf:
        raise ParamRejected(
            path, value, f"'{path}' is a speed, a number above 0, got {value!r}"
        )
    return speed


def _rate_value(path: str, value: Any) -> float:
    """The rate a write to a fault's `rate` path means, a number from 0 to 1, or text
    that is one.

    Raises:
        ParamRejected: If `value` is anything else.
    """
    number = _read_number(value.strip()) if isinstance(value, str) else value
    if (
        isinstance(number, bool)
        or not isinstance(number, numbers.Real)
        or not 0 <= float(number) <= 1
    ):
        raise ParamRejected(
            path, value, f"'{path}' is a number from 0 to 1, got {value!r}"
        )
    return float(number)


def _flag_value(path: str, value: Any) -> bool:
    """The bool a write to a true-or-false path means: `true`, `false`, that text, or
    the whole number 1 or 0."""
    if isinstance(value, bool):
        return value
    if isinstance(value, numbers.Integral) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    raise _refusal(path, value, f"'{path}' is true or false, got {value!r}")


def with_entries(mapping: Any, entries: Mapping[Any, Any]) -> Dict[Any, Any]:
    """A copy of a mapping with some of its keys set, and those whose new value is None
    removed.

    Args:
        mapping: The mapping. Anything else counts as an empty one.
        entries: The new value of each key.
    """
    changed = dict(mapping) if isinstance(mapping, dict) else {}
    for key, value in entries.items():
        if value is None:
            changed.pop(key, None)
        else:
            changed[key] = value
    return changed


@dataclass(frozen=True, kw_only=True)
class ParamChange:
    """
    One accepted change to a registry path.

    `SimulationRegistry.change` returns it, and each `on_change` callback receives it.
    It is frozen, so a callback cannot alter what the next callback receives.

    Attributes:
        path (str): The dot-notation path that changed, such as
            `Shop.resources.packers.current_cap`.
        old (Any): The value before the change; with a `key`, the whole mapping.
        new (Any): The value stored, after any cast or clamp; with a `key`, the whole
            mapping.
        requested (Any): The value the caller asked for; with a `key`, that of the key.
        at (float): The simulation time at which the change was applied.
        source (Optional[str]): Where the change came from, such as `"ingress"` or
            `"scenario"`. None for a change the model makes itself.
        actor (Optional[str]): Who made the change, such as the ingress connector's
            class name.
        reason (Optional[str]): Why the caller made the change.
        key (Optional[str]): The one key of a mapping variable that changed, or None
            when the whole value did.
    """

    path: str
    old: Any
    new: Any
    requested: Any
    at: float
    source: Optional[str] = None
    actor: Optional[str] = None
    reason: Optional[str] = None
    key: Optional[str] = None

    @property
    def changed(self) -> bool:
        """Whether the stored value differs from the value before the change."""
        return self.old != self.new


def _change_of(
    path: str,
    old: Any,
    new: Any,
    requested: Any,
    at: float,
    source: Optional[str],
    actor: Optional[str],
    reason: Optional[str],
    key: Optional[str] = None,
) -> ParamChange:
    """A `ParamChange`, made in one step. A frozen dataclass sets each field by a call of
    its own, which costs more than the change."""
    change = object.__new__(ParamChange)
    change.__dict__.update(
        path=path,
        old=old,
        new=new,
        requested=requested,
        at=at,
        source=source,
        actor=actor,
        reason=reason,
        key=key,
    )
    return change


class ParamRejected(ValueError):
    """
    Raised by `SimulationRegistry.change` when the registry refuses a value.

    It is a `ValueError`, so a caller that catches `ValueError` also catches it.
    `str(exc)` is the reason.

    Attributes:
        path (str): The path the caller asked to change.
        value (Any): The value the registry refused.
        reason (str): Why the registry refused it.
    """

    def __init__(self, path: str, value: Any, reason: str):
        # `args` holds all three, because SimPy rebuilds an exception that ends a
        # process as `type(exc)(*exc.args)`, and unpickling rebuilds it the same way.
        super().__init__(path, value, reason)
        self.path = path
        self.value = value
        self.reason = reason
        # The log level and line `update` writes for this refusal
        self._level = logging.ERROR
        self._log = reason

    def __str__(self) -> str:
        return self.reason


class DynamicValue:
    """
    One value of the registry, with a SimPy event that triggers whenever the value changes.

    This class is used internally by the `SimulationRegistry` to wrap configuration
    values so that SimPy processes can yield and wait for them to change.

    Attributes:
        env (Environment): The active SimPy environment.
        name (str): The dot-notation path/name of this value (e.g., 'Shop.resources.packers.current_cap').
    """

    def __init__(self, env: Environment, name: str, initial_value: Any):
        self.env = env
        self.name = name
        self._value = initial_value
        # Use a Store to signal changes (prevents missed events)
        self._signal = InternalStore(env, capacity=1)

    @property
    def value(self):
        """The current underlying value."""
        return self._value

    def update(self, new_value: Any):
        """
        Updates the value and signals any waiting SimPy processes.

        Args:
            new_value (Any): The new value to store.
        """
        if self._value != new_value:
            self._value = new_value
            # Signal a change if not already signaled
            if len(self._signal.items) == 0:
                self._signal.put(True)

    def track(self, new_value: Any):
        """
        Records a value the model changed itself, without signalling a change.

        A container's level changes whenever a task puts or takes an amount. The
        registry keeps that level so a reader sees it, but the container that made
        the change must not be told to apply it again.

        Args:
            new_value (Any): The value now in effect.
        """
        self._value = new_value

    def wait_for_change(self) -> StoreGet:
        """
        Returns a SimPy event that will be triggered when the value updates.

        Returns:
            simpy.events.StoreGet: A get-request for the internal signal.
        """
        return self._signal.get()


@dataclass(frozen=True)
class ValueKind:
    """What values a registry path takes, for a program that asks a user for one.

    Attributes:
        type: `int` for a whole number, `number`, `bool`, `str`, or `json` for a
            list, a mapping or a value with no type yet.
        nullable: Whether the path takes "no limit".
    """

    type: str
    nullable: bool = False


def value_kind(registry: "SimulationRegistry", path: str) -> ValueKind:
    """What values a path takes, from what the registry recorded when the path was
    registered. The value alone does not say it: a mean of 240 also takes 200.5, and
    a queue limit that is not set is None.

    Args:
        registry: The registry.
        path: A registered path.
    """
    registered = registry._kinds[path]
    if registry.is_queue_limit(path):
        return ValueKind("int", nullable=True)
    if _is_capacity(registered):
        whole = registered.kind != "containers"
        return ValueKind("int" if whole else "number", nullable=True)
    value = registry.get(path).value
    if isinstance(value, bool):
        return ValueKind("bool")
    if _is_number(value):
        return ValueKind("number")
    return ValueKind("str" if isinstance(value, str) else "json")


def is_settable(registry: "SimulationRegistry", path: str) -> bool:
    """Whether a path takes a new value. The capacity of a resource with named units does
    not, because it is the number of those units.

    Args:
        registry: The registry.
        path: A registered path.
    """
    registered = registry._kinds[path]
    units = getattr(registry._configs.get(registered.config), "units", None)
    return not (_is_capacity(registered) and units)


def is_level(registry: "SimulationRegistry", path: str) -> bool:
    """Whether a path is the level of a container, which the model itself changes with
    every put and get.

    Args:
        registry: The registry.
        path: A registered path.
    """
    registered = registry._kinds[path]
    return registered.kind == "containers" and registered.attr == "level"


class SimulationRegistry:
    """
    A central registry that maps dot-notation paths to dynamic simulation parameters.

    A message (from Kafka or Redis, for example), a scenario step or your own code
    changes a parameter here while the simulation runs, and the registry passes each
    change to the SimPy processes that use it.

    Attributes:
        env (Environment): The active SimPy environment.
        on_change (List[Callable[[ParamChange], None]]): Callbacks that receive a
            `ParamChange` for every accepted change, in the order they were added.
    """

    def __init__(self, env: Environment):
        self.env = env
        self._values: Dict[str, DynamicValue] = {}
        self._configs: Dict[str, Any] = {}
        # What each path is, recorded when it is registered, so no reader works it
        # out from the text of the path
        self._kinds: Dict[str, _PathKind] = {}
        # Called with a `ParamChange` for every accepted change, in the order added
        self.on_change: List[Callable[[ParamChange], None]] = []
        # In a run of a split, what was added to a variable in the window, by its path.
        # The one callback is then that of the split, and it has seen the first change
        self._window_sums: Dict[str, Any] = {}

    def get(self, path: str) -> DynamicValue:
        """
        Retrieve the `DynamicValue` object at a specific path.

        Args:
            path (str): The dot-notation path (e.g., 'Shop.arrival.orders.rate').

        Returns:
            DynamicValue: The wrapper object for the requested parameter.

        Raises:
            KeyError: If the path does not exist in the registry.
        """
        if path not in self._values:
            raise KeyError(f"Path '{path}' not found in Simulation Registry.")
        return self._values[path]

    def get_config(self, path: str) -> Any:
        """
        Retrieve the live configuration object (e.g., `DistributionConfig`).

        Args:
            path (str): The dot-notation path (e.g., 'Shop.service.packing').

        Returns:
            Any: The synchronized configuration object.

        Raises:
            KeyError: If the config path does not exist in the registry.
        """
        try:
            return self._configs[path]
        except KeyError:
            raise KeyError(
                f"Config path '{path}' not found in Simulation Registry."
            ) from None

    def is_queue_limit(self, path: str) -> bool:
        """
        Whether `path` is a resource's `queue_limit`, as registered.

        Args:
            path (str): A registry path.

        Returns:
            bool: True for a registered `queue_limit` path.
        """
        registered = self._kinds.get(path)
        return (
            registered is not None
            and registered.kind == "resources"
            and registered.attr == "queue_limit"
        )

    def holds_mapping(self, path: str) -> bool:
        """
        Whether `path` holds a mapping, so a change of it may take a `key`.

        Args:
            path (str): A registry path.

        Returns:
            bool: True for a registered path whose value is a mapping now.
        """
        return path in self._values and isinstance(self._values[path].value, dict)

    def paths(self) -> List[str]:
        """
        Returns every value path, such as `Shop.resources.packers.current_cap`.

        Returns:
            List[str]: The paths `get` and `update` take, in the order they were
                registered.
        """
        return list(self._values)

    def configs(self) -> Dict[str, Any]:
        """
        Returns every configuration object by its path, such as `Shop.service.packing`.

        An experiment records them as the model's compiled parameters. The objects
        are the live ones, so read them rather than change them.

        Returns:
            Dict[str, Any]: Path to `DistributionConfig`, `CapacityConfig` or the
                variables mapping, in the order they were registered.
        """
        return dict(self._configs)

    def copy_configs(self) -> None:
        """Replaces every configuration object by a copy, so a later change no longer
        reaches the objects that were registered. An object that another one holds, such
        as a named unit of a resource, stays the same object in both copies."""
        copied: Dict[int, Any] = {}
        self._configs = {
            path: dict(config)
            if isinstance(config, dict)
            else copy.deepcopy(config, copied)
            for path, config in self._configs.items()
        }

    def change(
        self,
        path: str,
        value: Any,
        *,
        source: Optional[str] = None,
        actor: Optional[str] = None,
        reason: Optional[str] = None,
        key: Optional[str] = None,
    ) -> ParamChange:
        """
        Changes a value as `update` does, and reports what happened.

        The checks are the ones `update` runs. Where `update` logs a refusal and goes
        on, `change` raises `ParamRejected`, for a caller that must know. A value that
        is cast or clamped is accepted, and `ParamChange.new` shows the value stored.
        Every `on_change` callback receives the change before `change` returns.

        Args:
            path (str): The dot-notation path to change.
            value (Any): The new value.
            source (Optional[str]): Where the change came from, such as `"ingress"`.
            actor (Optional[str]): Who made the change.
            reason (Optional[str]): Why the change was made.
            key (Optional[str]): The one key of a mapping variable to set to `value`,
                or to remove when `value` is None. The other keys stay as they are.

        Returns:
            ParamChange: The old value, the value stored and the time of the change.

        Raises:
            ParamRejected: If the path does not exist, the value cannot be converted
                to the stored type, a distribution parameter is out of its range, or
                a `key` is given for a path that holds no mapping or is not text.
        """
        return self._apply(path, value, source, actor, reason, key)

    def update(
        self,
        path: str,
        new_value: Any,
        *,
        source: Optional[str] = None,
        actor: Optional[str] = None,
        reason: Optional[str] = None,
        key: Optional[str] = None,
    ) -> None:
        """
        Update a value safely and synchronize its parent configuration object.

        Includes dynamic type casting to protect the simulation from crashing if
        external systems send improperly typed data (e.g., sending the string "5"
        instead of the integer 5). A number written over a number is stored as given
        on a distribution parameter, a container value and a variable, so 0.5 over 2
        stays 0.5 and 9.5 over a variable of 10 stays 9.5.

        A capacity path (`current_cap` or `max_cap`) takes `inf` and the text `"inf"`
        as no limit, whatever type it held.

        A distribution parameter outside its range (for example a negative std) is
        refused with an error log line, as a value of the wrong type is, and the old
        value is kept. A `current_cap` outside `[0, max_cap]` is clamped to that range
        with a warning log line, also when a lower `max_cap` arrives, and so is a
        container `level` outside `[0, current_cap]`. A path the model does not have,
        such as a parameter the distribution's family does not take, is refused with a
        warning log line. `update` never raises for a refused value; `change` does, and
        returns what was applied.

        Args:
            path (str): The dot-notation path to update.
            new_value (Any): The new value to apply.
            source (Optional[str]): Where the change came from, such as `"ingress"`.
            actor (Optional[str]): Who made the change.
            reason (Optional[str]): Why the change was made.
            key (Optional[str]): The one key of a mapping variable to set, or to remove
                when `new_value` is None.
        """
        if key is None:
            if not self.on_change:
                if self._set_number(path, new_value):
                    return
            elif source is None and path in self._window_sums:
                if self._add_to_window(path, new_value):
                    return
        try:
            self._apply(path, new_value, source, actor, reason, key)
        except ParamRejected as exc:
            logger.log(exc._level, exc._log)

    def _set_number(self, path: str, value: Any) -> bool:
        """Stores a number over the number of a variable, which needs none of the checks
        of `_checked_value` and `_store`. False, with nothing done, for anything else."""
        held = self._values.get(path)
        if (
            held is None
            or type(value) not in _NUMBER_TYPES
            or type(held.value) not in _NUMBER_TYPES
            or not -_LARGEST_SHORT < value < _LARGEST_SHORT
        ):
            return False
        registered = self._kinds[path]
        config = self._configs.get(registered.config)
        if registered.kind != "variables" or type(config) is not dict:
            return False
        held.update(value)
        config[registered.attr] = value
        notify = getattr(self.env, "notify_change", None)
        if notify is not None:
            notify()
        return True

    def _add_to_window(self, path: str, value: Any) -> bool:
        """`_set_number` in a run of a split, for a variable that changed before in the
        window. The callback of the split would add the same to the sum. False, with
        nothing done, when it has to be called, or another callback."""
        if len(self.on_change) != 1:
            return False
        old = self._values[path].value
        if not self._set_number(path, value):
            return False
        self._window_sums[path].add(self.env.now, value - old)
        return True

    def _apply(
        self,
        path: str,
        new_value: Any,
        source: Optional[str],
        actor: Optional[str],
        reason: Optional[str],
        key: Optional[str] = None,
    ) -> ParamChange:
        """Applies one change for `change` and `update`, and calls the callbacks.

        Raises:
            ParamRejected: For the three refusals, carrying the level and the text
                that `update` logs.
        """
        if key is None and path in self._values:
            old = self._values[path].value
            if self._set_number(path, new_value):
                change = _change_of(
                    path, old, new_value, new_value, self.env.now, source, actor, reason
                )
                if self.on_change:
                    self._call_on_change(change)
                return change
        whole = new_value if key is None else self._with_key(path, key, new_value)
        validated_value = self.check_value(path, whole)
        return self._store(path, new_value, validated_value, source, actor, reason, key)

    def _with_key(self, path: str, key: Any, value: Any) -> Any:
        """The mapping at `path` with one key changed. An unknown path gives the value,
        which `check_value` then refuses."""
        if path not in self._values:
            return value
        if not self.holds_mapping(path):
            raise _refusal(
                path, value, f"'{path}' holds no mapping, so a change takes no key"
            )
        if not isinstance(key, str):
            raise _refusal(path, value, f"a key of '{path}' is text, got {key!r}")
        return with_entries(self._values[path].value, {key: value})

    def check_value(self, path: str, new_value: Any) -> Any:
        """The value a path accepts for `new_value`, cast to the path's type.

        The one check a change, a scenario step and an `on:` action share, so each
        refuses the same values with the same text. A capacity, `max_cap` or queue
        limit is a whole number of 0 or more (a container's capacity any number of 0
        or more), read from text only when the text is such a number; a container
        level is a finite number; a true-or-false path takes `true`, `false` or the
        text "true" or "false"; a variable takes `true` as 1, and a
        distribution parameter refuses it.

        Args:
            path: The registered path.
            new_value: The value to write.

        Raises:
            ParamRejected: For an unknown path, a value the path refuses, or a
                distribution parameter the distribution refuses.
        """
        return self._checked_value(path, new_value, distribution_rules=True)

    def _checked_value(
        self, path: str, new_value: Any, *, distribution_rules: bool
    ) -> Any:
        """`check_value`, with the rules of the distribution family between its
        parameters applied only when `distribution_rules` is true. The checks of the
        value itself, a finite number and not a bool, always apply."""
        if path not in self._values:
            rejected = ParamRejected(
                path,
                new_value,
                f"'{path}' is not a registry path"
                + (mean_note(path, self._values) or suggestion(path, self._values)),
            )
            rejected._level = logging.WARNING
            rejected._log = f"Attempted to update non-existent path: {path}"
            raise rejected

        current_val = self._values[path].value
        validated_value = new_value
        registered = self._kinds[path]
        if _is_number(current_val):
            _refuse_oversized(path, new_value, _read_number(new_value))
        kind, parent_path, attr = registered.kind, registered.config, registered.attr
        if not is_settable(self, path):
            raise ParamRejected(
                path,
                new_value,
                f"'{path}' is the number of named units and cannot be set; set "
                f"'{parent_path}.units.<unit>.on_duty' of a unit",
            )

        # Type Validation & Casting
        if self.is_queue_limit(path):
            # A whole number or null, whether the limit is set now or not
            validated_value = queue_limit_value(path, new_value)
        elif _is_capacity(registered):
            validated_value = _capacity_value(path, registered, new_value)
        elif kind == "containers" and attr == "level":
            validated_value = _level_value(path, new_value)
        elif kind == "faults":
            validated_value = _rate_value(path, new_value)
        elif isinstance(current_val, bool):
            validated_value = _flag_value(path, new_value)
        elif kind == "units":
            validated_value = _speed_value(path, new_value)
        elif current_val is not None and _infinite_capacity(registered, new_value):
            # No limit: inf, or the text "inf", on a capacity path of any type
            validated_value = math.inf
        elif current_val is not None and _stored_as_given(kind, current_val, new_value):
            # A number written over a number keeps its type, as SimPy's keeps it:
            # 0.5 over 2 is 0.5, 3 over 2.5 is 3, and true over a variable is 1
            # `true` over a distribution parameter stays a bool, which the
            # distribution's own check refuses; over any other number it is 1
            validated_value = (
                int(new_value)
                if isinstance(new_value, bool) and kind not in _DISTRIBUTION_KINDS
                else new_value
            )
        elif current_val is not None:
            expected_type = type(current_val)
            if _is_number(current_val) and kind in _AS_GIVEN_KINDS:
                # Text, such as "0.5" from a connector, is read as a float, as it was
                # when these values were always floats
                expected_type = float
            # If types don't match, attempt a safe cast (e.g., "5" -> 5)
            if not isinstance(new_value, expected_type):
                try:
                    if isinstance(current_val, _SEQUENCE_TYPES) and not _same_container(
                        current_val, new_value
                    ):
                        # list("c3") is ['c', '3'] and list({"x": 1}) is ['x']: only
                        # a list, tuple or set is cast to another of them, and only
                        # a mapping stays a mapping
                        raise ValueError(new_value)
                    validated_value = expected_type(new_value)
                    logger.debug(
                        f"Cast '{new_value}' to {expected_type.__name__} for '{path}'"
                    )
                except (ValueError, TypeError, OverflowError):
                    rejected = ParamRejected(
                        path,
                        new_value,
                        f"'{path}' holds a {expected_type.__name__}, and "
                        f"{new_value!r} cannot be converted to one",
                    )
                    rejected._log = (
                        f"Type mismatch for '{path}'. Expected {expected_type.__name__}, "
                        f"got {type(new_value).__name__} with value '{new_value}'. Update ignored."
                    )
                    raise rejected

        parent_obj = self._configs.get(parent_path)

        # Check a distribution parameter with the same rules as at load
        # (the rules between parameters only when `distribution_rules` is true: the
        # number and finiteness of the value itself are always checked)
        if isinstance(parent_obj, DistributionConfig):
            candidate = copy.copy(parent_obj)
            setattr(candidate, attr, validated_value)
            check = check_distribution if distribution_rules else check_parameter_values
            try:
                check(candidate)
            except ValueError as exc:
                rejected = ParamRejected(
                    path, new_value, f"invalid value for '{path}': {exc}"
                )
                rejected._log = f"Invalid value for '{path}': {exc}. Update ignored."
                raise rejected from exc
        return validated_value

    def _store(
        self,
        path: str,
        new_value: Any,
        validated_value: Any,
        source: Optional[str],
        actor: Optional[str],
        reason: Optional[str],
        key: Optional[str] = None,
    ) -> ParamChange:
        """The second phase of `_apply`: clamps the value to its range, stores it,
        keeps the config in step, and calls the callbacks."""
        current_val = self._values[path].value
        changes: List[ParamChange] = []
        registered = self._kinds[path]
        parent_path, attr = registered.config, registered.attr
        parent_obj = self._configs.get(parent_path)

        # Keep a container level within [0, current_cap], what the container holds
        if (
            isinstance(parent_obj, CapacityConfig)
            and attr == "level"
            and validated_value is not None
        ):
            cap = self._values[f"{parent_path}.current_cap"].value
            clamped = type(validated_value)(min(max(validated_value, 0), cap))
            if clamped != validated_value:
                logger.warning(
                    f"level {validated_value} for '{path}' is outside "
                    f"[0, current_cap {cap}]. Stored as {clamped}."
                )
                validated_value = clamped

        # Keep current_cap within [0, max_cap], the range the resource uses
        if isinstance(parent_obj, CapacityConfig) and attr == "current_cap":
            max_cap = self._values[f"{parent_path}.max_cap"].value
            clamped = _within(
                registered, validated_value, min(max(validated_value, 0), max_cap)
            )
            if clamped != validated_value:
                logger.warning(
                    f"current_cap {validated_value} for '{path}' is outside "
                    f"[0, max_cap {max_cap}]. Stored as {clamped}."
                )
                validated_value = clamped

        # A lower max_cap clamps current_cap first, so no reader sees it above
        if (
            isinstance(parent_obj, CapacityConfig)
            and attr == "max_cap"
            and validated_value is not None
        ):
            lowered = self._clamp_current_cap(parent_path, parent_obj, validated_value)
            if lowered is not None:
                sibling = f"{parent_path}.current_cap"
                stored = self._values[sibling].value
                changes.append(
                    ParamChange(
                        path=sibling,
                        old=lowered,
                        new=stored,
                        requested=stored,
                        at=self.env.now,
                        source=source,
                        actor=actor,
                        reason=reason,
                    )
                )

        # Update the DynamicValue (triggers SimPy events)
        self._values[path].update(validated_value)

        # Synchronize the attribute on the original config object
        # Check if the parent is a dictionary (like `variables`)
        if isinstance(parent_obj, dict):
            parent_obj[attr] = validated_value
        elif parent_obj is not None:
            setattr(parent_obj, attr, validated_value)

        # Waits on a shared condition check it again after every change
        notify = getattr(self.env, "notify_change", None)
        if notify is not None:
            notify()

        change = _change_of(
            path,
            current_val,
            validated_value,
            new_value,
            self.env.now,
            source,
            actor,
            reason,
            key,
        )
        changes.append(change)
        for accepted in changes:
            self._call_on_change(accepted)
        return change

    def _call_on_change(self, change: ParamChange) -> None:
        """Calls each `on_change` callback with `change`, in the order added.

        The loop runs over a copy, so a callback that adds or removes a callback
        affects only the next change. A callback that raises is logged, and the next
        one still runs, because the value is already stored.
        """
        for callback in list(self.on_change):
            try:
                callback(change)
            except Exception:
                logger.exception(
                    f"on_change callback {callback!r} failed for '{change.path}'"
                )

    def _take_over(self, path: str, value: Any) -> None:
        """Stores the value that all runs of a split hold after a window. A variable takes
        it as it is, with its type, because each run has checked its own changes."""
        if self._kinds[path].kind != "variables":
            self.change(path, value, source="split")
            return
        held, registered = self._values[path], self._kinds[path]
        change = _change_of(
            path, held.value, value, value, self.env.now, "split", None, None
        )
        held.update(value)
        held.track(value)  # `update` keeps 100 for 100.0
        self._configs[registered.config][registered.attr] = value
        notify = getattr(self.env, "notify_change", None)
        if notify is not None:
            notify()
        self._call_on_change(change)

    def set_exactly(
        self,
        path: str,
        value: Any,
        *,
        source: Optional[str] = None,
        actor: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> None:
        """
        Sets a path to exactly `value`, raising where `update` would log and go on.

        Replications and experiments set their variants' values this way before the
        clock starts, so a misspelt path or a refused value stops the experiment rather
        than leaving the model's own value in place.

        Args:
            path (str): The dot-notation path.
            value (Any): The value it must hold.
            source (Optional[str]): Where the change came from; see `change`.
            actor (Optional[str]): Who made the change.
            reason (Optional[str]): Why the change was made.

        Raises:
            ParamRejected: A `ValueError` that carries the refused `path`, if the path
                does not exist, or the registry refuses, casts to another value or
                clamps the value, or a `max_cap` would clamp the `current_cap` beside
                it.
        """
        if path not in self._values:
            raise ParamRejected(
                path,
                value,
                f"'{path}' is not a registry path"
                + (mean_note(path, self._values) or suggestion(path, self._values)),
            )
        registered = self._kinds[path]
        sibling = f"{registered.config}.current_cap"
        if _is_capacity(registered) and registered.attr == "max_cap":
            current = self._values[sibling].value
            wanted = None if value is None else _capacity_value(path, registered, value)
            if wanted is not None and current is not None and current > wanted:
                # update would lower current_cap to it without a word
                raise ParamRejected(
                    path,
                    value,
                    f"'{path}' cannot be set to {value!r}: '{sibling}' is "
                    f"{current!r}; set current_cap first, to {value!r} or less",
                )
        if isinstance(value, float) and math.isnan(value):
            raise ParamRejected(
                path,
                value,
                f"'{path}' cannot be set to nan, which is not equal to itself, so "
                f"the registry could not show it was stored",
            )
        stored = self.check_value(path, value)
        if stored != value:
            raise ParamRejected(
                path,
                value,
                f"'{path}' would store {stored!r} for {value!r}; write {stored!r}",
            )
        outside = self._outside_range(path, stored)
        if outside is not None:
            raise ParamRejected(
                path,
                value,
                f"'{path}' cannot be set to {value!r}: it must be within {outside}",
            )
        self.update(path, value, source=source, actor=actor, reason=reason)
        kept = self._values[path].value
        if kept != value:
            raise ParamRejected(
                path,
                value,
                f"'{path}' cannot be set to {value!r}; the registry kept {kept!r}",
            )

    def _outside_range(self, path: str, value: Any) -> Optional[str]:
        """The range a `current_cap` or a container `level` must be within, such as
        `[0, max_cap 5]`, when `value` is outside it, which `update` would clamp it
        to; None otherwise."""
        registered = self._kinds[path]
        if not isinstance(self._configs.get(registered.config), CapacityConfig):
            return None
        bound_name = {"current_cap": "max_cap", "level": "current_cap"}.get(
            registered.attr
        )
        if bound_name is None or value is None:
            return None
        bound = self._values[f"{registered.config}.{bound_name}"].value
        if bound is None or 0 <= value <= bound:
            return None
        return f"[0, {bound_name} {bound}]"

    def _clamp_current_cap(
        self, parent_path: str, config: CapacityConfig, max_cap: Any
    ) -> Optional[Any]:
        """Lowers a stored `current_cap` above a new `max_cap` to it, with a warning.

        Returns:
            The `current_cap` before it was lowered, or None if it was not above.
        """
        path = f"{parent_path}.current_cap"
        current = self._values[path].value
        if current is None or current <= max_cap:
            return None
        clamped = _within(self._kinds[path], current, max_cap)
        logger.warning(
            f"current_cap {current} for '{path}' is above the new max_cap {max_cap}. "
            f"Stored as {clamped}."
        )
        self._values[path].update(clamped)
        config.current_cap = clamped
        return current

    def register_sim_parameter(self, param: SimParameter):
        """
        Takes a `SimParameter` instance and flattens it into the registry.

        Args:
            param (SimParameter): The initial state schema to register.
        """
        prefix = param.sim_id

        # Register Arrivals
        for name, dist_config in param.arrival.items():
            path = f"{prefix}.arrival.{name}"
            self._configs[path] = dist_config
            self._register_dist(path, dist_config, "arrival", prefix)

        # Register Service Steps
        for name, dist_config in param.service.items():
            path = f"{prefix}.service.{name}"
            self._configs[path] = dist_config
            self._register_dist(path, dist_config, "service", prefix)

        # Register Resources, Containers and Stores
        for name, cap_config in param.resources.items():
            self.register_resource(prefix, name, cap_config)
        for name, cap_config in param.containers.items():
            self.register_container(prefix, name, cap_config)
        for name, cap_config in param.stores.items():
            self.register_store(prefix, name, cap_config)

        # Register Breakdowns: each resource's time to failure and repair time
        for name, breakdown in param.breakdowns.items():
            self.register_breakdown(prefix, name, breakdown)

        # Register Custom Variables
        self._configs[f"{prefix}.variables"] = param.variables
        for name, value in param.variables.items():
            path = f"{prefix}.variables.{name}"
            self._values[path] = DynamicValue(self.env, path, value)
            self._kinds[path] = _PathKind("variables", f"{prefix}.variables", name)

        for sink, rates in param.faults.items():
            self.register_faults(prefix, sink, rates)

        for name, incident in param.incidents.items():
            self.register_incident(prefix, name, incident)

    def register_incident(self, sim_id: str, name: str, incident: Any):
        """
        Registers an incident's two times and whether it is active.

        Args:
            sim_id (str): The simulation ID.
            name (str): The incident's name.
            incident (Any): The incident, with `every`, `lasts` and `active`.
        """
        config = f"{sim_id}.incidents.{name}"
        self._configs[config] = incident
        for part in ("every", "lasts"):
            path = f"{config}.{part}"
            self._configs[path] = getattr(incident, part)
            self._register_dist(path, getattr(incident, part), "incidents", sim_id)
        path = f"{config}.active"
        self._values[path] = DynamicValue(self.env, path, incident.active)
        self._kinds[path] = _PathKind("incidents", config, "active")

    def register_faults(self, sim_id: str, sink: str, rates: Mapping[str, float]):
        """
        Registers the rate of each delivery fault of a sink.

        Args:
            sim_id (str): The simulation ID.
            sink (str): The sink's name.
            rates (Mapping[str, float]): The rate of each fault, by the fault's name.
        """
        for fault, rate in rates.items():
            config = f"{sim_id}.faults.{sink}.{fault}"
            path = f"{config}.rate"
            self._values[path] = DynamicValue(self.env, path, float(rate))
            self._kinds[path] = _PathKind("faults", config, "rate")

    def register_breakdown(self, sim_id: str, name: str, breakdown: Any):
        """
        Registers a resource's time to failure and repair time.

        Args:
            sim_id (str): The simulation ID.
            name (str): The resource's name, which for a member of a family is its
                bracketed name such as `desk[3]`.
            breakdown (Any): The breakdown, with `time_to_failure` and `repair`.
        """
        for part in ("time_to_failure", "repair"):
            path = f"{sim_id}.breakdown.{name}.{part}"
            dist_config = getattr(breakdown, part)
            self._configs[path] = dist_config
            self._register_dist(path, dist_config, "breakdown", sim_id)

    def register_resource(self, sim_id: str, name: str, cap_config: CapacityConfig):
        """
        Registers a resource's capacity paths, filling in what the config leaves out.

        A `current_cap` left as None is 1, and a `max_cap` left as None is the
        `current_cap`. The config is updated to the values in effect.

        Args:
            sim_id (str): The simulation ID.
            name (str): The resource's name.
            cap_config (CapacityConfig): Its capacity, which may leave values as None.

        Raises:
            ValueError: If only `max_cap` is given and it is below 1, the default
                `current_cap`.
        """
        units = getattr(cap_config, "units", None)
        if units:
            cap_config.current_cap = cap_config.max_cap = len(units)
        if cap_config.current_cap is None:
            if cap_config.max_cap is not None and cap_config.max_cap < 1:
                raise ValueError(
                    f"resource '{name}' has max_cap {cap_config.max_cap} and no "
                    f"current_cap, whose default is 1; set current_cap to "
                    f"{cap_config.max_cap} or less"
                )
            cap_config.current_cap = 1
        if cap_config.max_cap is None:
            cap_config.max_cap = cap_config.current_cap
        path = f"{sim_id}.resources.{name}"
        self._configs[path] = cap_config
        self._register_cap(path, cap_config, "resources")
        for unit, settings in (units or {}).items():
            of_unit = f"{path}.units.{unit}"
            self._configs[of_unit] = settings
            for attr in ("speed", "on_duty"):
                self._values[f"{of_unit}.{attr}"] = DynamicValue(
                    self.env, f"{of_unit}.{attr}", getattr(settings, attr)
                )
                self._kinds[f"{of_unit}.{attr}"] = _PathKind("units", of_unit, attr)
        if getattr(cap_config, "limit_path", True):
            limit = getattr(cap_config, "queue_limit", None)
            self._values[f"{path}.queue_limit"] = DynamicValue(
                self.env, f"{path}.queue_limit", limit
            )
            self._kinds[f"{path}.queue_limit"] = _PathKind(
                "resources", path, "queue_limit"
            )

    def _forget(self, path: str) -> None:
        """
        Removes a path, if the registry has it.

        Args:
            path (str): The dot-notation path.
        """
        self._values.pop(path, None)
        self._kinds.pop(path, None)

    def register_container(self, sim_id: str, name: str, cap_config: CapacityConfig):
        """
        Registers a container's capacity paths and its `.level` path.

        A `current_cap` left as None is the `max_cap` if that is given and no limit
        (infinity) if not, and a `max_cap` left as None is the `current_cap`. The
        config is updated to the values in effect.

        Args:
            sim_id (str): The simulation ID.
            name (str): The container's name.
            cap_config (CapacityConfig): Its capacity and starting level.
        """
        self._fill_unbounded(cap_config)
        path = f"{sim_id}.containers.{name}"
        self._configs[path] = cap_config
        self._register_cap(path, cap_config, "containers")
        level = getattr(cap_config, "level", 0)
        self._values[f"{path}.level"] = DynamicValue(self.env, f"{path}.level", level)
        self._kinds[f"{path}.level"] = _PathKind("containers", path, "level")

    def register_store(self, sim_id: str, name: str, cap_config: CapacityConfig):
        """
        Registers a store's capacity paths, filling in what the config leaves out.

        A `current_cap` left as None is the `max_cap` if that is given and no limit
        (infinity) if not, and a `max_cap` left as None is the `current_cap`. The
        config is updated to the values in effect.

        Args:
            sim_id (str): The simulation ID.
            name (str): The store's name.
            cap_config (CapacityConfig): Its capacity, which may leave values as None.
        """
        self._fill_unbounded(cap_config)
        path = f"{sim_id}.stores.{name}"
        self._configs[path] = cap_config
        self._register_cap(path, cap_config, "stores")

    @staticmethod
    def _fill_unbounded(cap_config: CapacityConfig) -> None:
        """Fills in what a store's or container's config leaves out: no limit.

        A `current_cap` left as None is the `max_cap` if that is given and infinity
        if not, and a `max_cap` left as None is the `current_cap`. The config is
        updated to the values in effect.
        """
        if cap_config.current_cap is None:
            cap_config.current_cap = (
                cap_config.max_cap if cap_config.max_cap is not None else math.inf
            )
        if cap_config.max_cap is None:
            cap_config.max_cap = cap_config.current_cap

    def _register_dist(
        self, path_prefix: str, dist_config: Any, kind: str, sim_id: str
    ):
        """Internal: registers one path per parameter its family declares.

        It also names the config's random sequence: its path without the sim id.
        The values of an `empirical` distribution are lists, taken at load, so they
        get no path.
        """
        dist_config.stream = path_prefix[len(sim_id) + 1 :]
        # A config that is registered again may still have the factor of an incident
        # that its last run ended in
        dist_config.factor = 1.0
        for name in get_distribution(dist_config.dist).live:
            value = getattr(dist_config, name)
            if value is not None:
                path = f"{path_prefix}.{name}"
                self._values[path] = DynamicValue(self.env, path, value)
                self._kinds[path] = _PathKind(kind, path_prefix, name)

    def _register_cap(self, path_prefix: str, cap_config: Any, kind: str):
        """Internal: Flattens a CapacityConfig into its two paths.

        A `current_cap` outside `[0, max_cap]` is clamped to that range with a warning,
        as a live update is, and the config is updated, so `explain` reads the
        capacity the run uses.
        """
        current_cap, max_cap = cap_config.current_cap, cap_config.max_cap
        clamped = _within(
            _PathKind(kind, path_prefix, "current_cap"),
            current_cap,
            min(max(current_cap, 0), max_cap),
        )
        if clamped != current_cap:
            logger.warning(
                f"current_cap {current_cap} for '{path_prefix}.current_cap' is "
                f"outside [0, max_cap {max_cap}]. Stored as {clamped}."
            )
            current_cap = cap_config.current_cap = clamped
        self._values[f"{path_prefix}.current_cap"] = DynamicValue(
            self.env, f"{path_prefix}.current_cap", current_cap
        )
        self._values[f"{path_prefix}.max_cap"] = DynamicValue(
            self.env, f"{path_prefix}.max_cap", max_cap
        )
        for attr in _CAPACITY_ATTRS:
            self._kinds[f"{path_prefix}.{attr}"] = _PathKind(kind, path_prefix, attr)


def check_value_type(registry: SimulationRegistry, path: str, new_value: Any) -> Any:
    """The value `path` accepts for `new_value`, checked as `check_value` does but
    without the rules of the distribution family between its parameters.

    Those rules read the other parameters of the distribution as they are now, and a
    conditional `on:` action may run after a scenario step has changed them, so the
    load checks of a conditional action use this. A distribution parameter must still
    be a finite number and not a bool.

    Args:
        registry: The registry that holds `path`.
        path: The registered path.
        new_value: The value to write.

    Returns:
        Any: The value cast to the path's type.

    Raises:
        ParamRejected: For an unknown path or a value the path refuses.
    """
    return registry._checked_value(path, new_value, distribution_rules=False)
