"""A resource whose units have names, each with a speed and a duty of its own."""

import math
from typing import Any, Callable, Dict, Generator, List, Mapping, Optional, Set, Union

from simpy import Environment, Event

from desflow.internal import internal_process
from desflow.models.params import ResourceConfig, Unit
from desflow.resources.resource import (
    DynamicResource,
    DynamicResourceRequest,
    ResourceUnit,
)

# Each gives a value for a free unit, and the unit with the smallest takes the request.
# Units that are equal go by the longest idle, and `in_order` takes the first
_ORDERS: Dict[str, Callable[[ResourceUnit], Any]] = {
    "longest_idle": lambda unit: 0,
    "in_order": lambda unit: 0,
    "fastest": lambda unit: -unit.speed,
    "least_busy": lambda unit: unit.busy_share,
    "fewest_skills": lambda unit: (
        math.inf if unit.skills is None else len(set(unit.skills))
    ),
}
CHOICES = tuple(_ORDERS)


def skill_problem(skill: Any, units: Optional[Mapping[str, Any]]) -> Optional[str]:
    """Why no unit of a resource can serve a skill, or None when one can.

    Args:
        skill: The skill.
        units: The units by name, each with its `skills`, or None for a resource
            whose units have no names. A unit off duty counts.

    Returns:
        Optional[str]: The reason, which names the skills that the units have.
    """
    if units is None:
        return "skill picks among named units, and the resource has no units"
    if not isinstance(skill, str):
        return f"a skill is a text, got {skill!r}"
    if any(unit.skills is None or skill in unit.skills for unit in units.values()):
        return None
    known = sorted({each for unit in units.values() for each in unit.skills})
    return f"no unit has the skill {skill!r}; the units have {', '.join(known)}"


def refuse_beside_units(choose: Any, units: Any, others: Mapping[str, Any]) -> None:
    """Refuses the settings that a resource with named units does not take.

    Args:
        choose: Its `choose`, or None.
        units: Its `units`, or None.
        others: The other settings by name, each with its value; one that is None or
            False is not set.

    Raises:
        ValueError: If `choose` is given without `units`, or a setting beside them.
    """
    if units is None:
        if choose is not None:
            raise ValueError("choose picks among named units, so it needs units")
        return
    for field, value in others.items():
        if value is not None and value is not False:
            raise ValueError(
                f"units and {field} cannot be set together: the capacity is the number "
                f"of units on duty"
                if field.endswith("_cap")
                else f"units and {field} cannot be set together"
            )


def check_units(units: Any, choose: str, where: str = "") -> Dict[str, Unit]:
    """The named units of a resource, from the settings that a user gives.

    Args:
        units: A name for each unit, with a `Unit` or a mapping of its settings.
        choose: Which free unit takes the next request.
        where: What a message begins with, such as `resource 'packers': `.

    Returns:
        Dict[str, Unit]: A copy of the settings of each unit, by its name.

    Raises:
        ValueError: If there is no unit, a name or a setting is not allowed, or
            `choose` is not known.
    """
    if not isinstance(units, Mapping) or not units:
        raise ValueError(f"{where}units is a mapping of one unit or more")
    if choose not in CHOICES:
        raise ValueError(
            f"{where}choose must be one of {', '.join(CHOICES)}, got {choose!r}"
        )
    found = {}
    for unit, settings in units.items():
        if not isinstance(unit, str) or not unit or "." in unit:
            raise ValueError(
                f"{where}the name of a unit is a text without a dot, got {unit!r}"
            )
        given = settings if isinstance(settings, Mapping) else None
        try:
            found[unit] = (
                Unit(**given)
                if given is not None
                else Unit(settings.speed, settings.on_duty, settings.skills)
            )
        except (AttributeError, TypeError):
            raise ValueError(
                f"{where}unit '{unit}' takes speed, on_duty and skills, got "
                f"{settings!r}"
            ) from None
        except ValueError as error:
            raise ValueError(f"{where}unit '{unit}': {error}") from None
    return found


class UnitResource(DynamicResource):
    """
    A resource whose units have names, such as the workers of a team.

    A granted request has `unit`, a `ResourceUnit` with the `name` and the `speed` of
    the unit it holds. A task of the builder or of a blueprint divides its service time
    by that speed; a process of the low-level API divides it itself, by
    `request.unit.speed`. The capacity is the number of units on duty.

    `request(skill="phone")` waits for a unit with that skill. The queue keeps its
    order: a free unit takes the first request that it can serve, so a request whose
    units are all busy does not stop the ones behind it.

    Args:
        env: The simulation environment.
        sim_id: The simulation's id.
        resource_id: The resource's name.
        units: A `Unit` for each name. None takes them from the registry, where the
            builder has put them.
        choose: Which free unit takes the next request: `longest_idle`, the one that
            has been free for longest; `in_order`, the first in the order of `units`;
            `fastest`; `least_busy`, the one that was at work for the smallest share of
            its time on duty; or `fewest_skills`, where a unit without `skills` counts
            as the one with the most. Equal units go by the longest idle.
        **kwargs: The arguments of `DynamicResource`, such as `queue` and `preempt`.

    Attributes:
        units (Dict[str, ResourceUnit]): Its units, by name.

    Examples:
        ```python
        packers = UnitResource(
            env, "Shop", "packers", units={"ana": Unit(speed=1.2), "ben": Unit()}
        )
        with packers.request() as request:
            yield request
            yield env.timeout(60 / request.unit.speed)
        ```
    """

    def __init__(
        self,
        env: Environment,
        sim_id: str,
        resource_id: str,
        units: Optional[Mapping[str, Unit]] = None,
        choose: str = "longest_idle",
        **kwargs: Any,
    ):
        path = f"{sim_id}.resources.{resource_id}"
        registry = env.registry  # type: ignore[attr-defined]
        if units is not None:
            settings = check_units(units, choose, f"resource '{resource_id}': ")
            registry.register_resource(
                sim_id, resource_id, ResourceConfig(units=settings, choose=choose)
            )
        config = registry.get_config(path)
        self._choose = config.choose
        self._announced = False
        # The unit that takes the next request, for one that is in service when
        # the run starts
        self._next_unit: Optional[str] = None
        self.units: Dict[str, ResourceUnit] = {
            name: ResourceUnit(env, f"{path}.units.{name}", name, idle, unit.skills)
            for idle, (name, unit) in enumerate(config.units.items())
        }
        self._skilled = any(unit.skills is not None for unit in self)
        # The skills that requests have asked for, with None for a request without one
        self._asked: Set[Optional[str]] = set()
        self._freed = len(self.units)
        super().__init__(env, sim_id, resource_id, **kwargs)
        for unit in self.units.values():
            internal_process(env, self._watch_duty(unit))
            if self._stats is not None:
                self._stats.add("units", f"{resource_id}.{unit.name}", unit)
        self._announced = True

    @property
    def _owed(self) -> Union[int, float]:
        """Units that are off duty and still finish their work."""
        return sum(unit.user is not None and not self._working(unit) for unit in self)

    def _changed(self) -> None:
        stats = self._stats
        # Only averages and visits take a change
        if (
            self._announced
            and stats is not None
            and (stats._averages or stats.visits is not None)
        ):
            for unit in self:
                stats.changed("units", f"{self.obj_id}.{unit.name}")
        super()._changed()

    def __iter__(self) -> Any:
        return iter(self.units.values())

    def _working(self, unit: ResourceUnit) -> bool:
        return unit.on_duty and not self.down

    def _target(self) -> int:
        # A run asks at every request and release, so this loop makes no calls
        count = 0
        if not self.down:
            for unit in self.units.values():
                if unit._on_duty.value:
                    count += 1
        return count

    def _check_skill(self, skill: Any) -> None:
        problem = skill_problem(skill, self.units)
        if problem:
            raise ValueError(f"resource '{self.obj_id}': {problem}")

    def _free_for(self, request: DynamicResourceRequest) -> List[ResourceUnit]:
        """The free units that can serve the request."""
        if self.down:
            return []
        free = [
            unit
            for unit in self.units.values()
            if unit.user is None and unit._on_duty.value
        ]
        if self._next_unit is not None:
            # It served the request before the run started, whatever its skills
            named = [unit for unit in free if unit.name == self._next_unit]
            if named:
                return named
        if request.skill is None:
            return free
        return [unit for unit in free if unit.can(request.skill)]

    def is_full(self, skill: Optional[str] = None) -> bool:
        """Whether a new request would be refused. A request that a free unit can serve
        is granted at once, however many wait for units with other skills.

        Args:
            skill: The skill the request needs, or None for any unit.
        """
        full = super().is_full(skill)
        if full and self._skilled:
            free = (unit for unit in self if unit.user is None and self._working(unit))
            return not any(unit.can(skill) for unit in free)
        return full

    def _has_free(self, request: DynamicResourceRequest) -> bool:
        return bool(self._free_for(request))

    def _trigger_put(self, get_event: Optional[Event]) -> None:
        """Grants one waiting request, as the base class does: the first that a free
        unit can serve, where the base class tries the head alone."""
        if not self._skilled:
            super()._trigger_put(get_event)
            return
        self._capacity = self._target()
        refused: Set[Optional[str]] = set()
        idx = 0
        while idx < len(self.put_queue):
            request = self.put_queue[idx]
            # A request that may preempt can take a unit where the one before could not
            if request.skill not in refused or self.preempt:
                self._do_put(request)
            if request.triggered:
                self.put_queue.pop(idx)
                self._changed()
                return
            refused.add(request.skill)
            if not self.preempt and (None in refused or refused == self._asked):
                return  # no unit is free at all, or none for any skill asked for
            idx += 1

    def _take_unit(self, request: DynamicResourceRequest) -> None:
        free, self._next_unit = self._free_for(request), None
        unit = free[0]
        if self._choose != "in_order":
            order = _ORDERS[self._choose]
            unit = min(free, key=lambda each: (order(each), each._idle))
        request.unit, unit.user = unit, request
        unit._note()

    def _free_unit(self, request: DynamicResourceRequest) -> None:
        unit = request.unit
        if unit is not None and unit.user is request:
            unit.user = None
            unit._note()
            if not request.preempted:
                unit.finished += 1
            self._rest(unit)

    def _rest(self, unit: ResourceUnit) -> None:
        """Puts a unit behind the others that are free."""
        unit._idle = self._freed
        self._freed += 1

    def _preemptible(
        self, request: DynamicResourceRequest
    ) -> List[DynamicResourceRequest]:
        return [
            user
            for user in self.users
            if user.unit is not None
            and self._working(user.unit)
            and user.unit.can(request.skill)
        ]

    def _watch_duty(self, unit: ResourceUnit) -> Generator[Any, Any, None]:
        while True:
            yield unit._on_duty.wait_for_change()
            unit._note()
            if unit.on_duty and unit.user is None:
                self._rest(unit)
            self._handle_capacity_change(0)
