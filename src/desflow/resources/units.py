"""A resource whose units have names, each with a speed and a duty of its own."""

from typing import Any, Dict, Generator, List, Mapping, Optional, Union

from simpy import Environment

from desflow.internal import internal_process
from desflow.models.params import ResourceConfig, Unit
from desflow.resources.resource import (
    DynamicResource,
    DynamicResourceRequest,
    ResourceUnit,
)

CHOICES = ("longest_idle", "in_order")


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
        where: What a message begins with, such as `resource 'clerks': `.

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
                else Unit(settings.speed, settings.on_duty)
            )
        except (AttributeError, TypeError):
            raise ValueError(
                f"{where}unit '{unit}' takes speed and on_duty, got {settings!r}"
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

    Args:
        env: The simulation environment.
        sim_id: The simulation's id.
        resource_id: The resource's name.
        units: A `Unit` for each name. None takes them from the registry, where the
            builder has put them.
        choose: Which free unit takes the next request: `longest_idle`, the one that
            has been free for longest, or `in_order`, the first in the order of
            `units`.
        **kwargs: The arguments of `DynamicResource`, such as `queue` and `preempt`.

    Attributes:
        units (Dict[str, ResourceUnit]): Its units, by name.

    Examples:
        ```python
        clerks = UnitResource(
            env, "Shop", "clerks", units={"ana": Unit(speed=1.2), "ben": Unit()}
        )
        with clerks.request() as request:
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
            name: ResourceUnit(env, f"{path}.units.{name}", name, idle)
            for idle, name in enumerate(config.units)
        }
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
        if self._announced and self._stats is not None:
            for unit in self:
                self._stats.changed("units", f"{self.obj_id}.{unit.name}")
        super()._changed()

    def __iter__(self) -> Any:
        return iter(self.units.values())

    def _working(self, unit: ResourceUnit) -> bool:
        return unit.on_duty and not self.down

    def _target(self) -> int:
        return sum(self._working(unit) for unit in self)

    def _has_free(self) -> bool:
        return any(unit.user is None and self._working(unit) for unit in self)

    def _take_unit(self, request: DynamicResourceRequest) -> None:
        free = [unit for unit in self if unit.user is None and self._working(unit)]
        if self._next_unit is not None:
            named = [unit for unit in free if unit.name == self._next_unit]
            free, self._next_unit = named or free, None
        if self._choose == "longest_idle":
            free.sort(key=lambda unit: unit._idle)
        request.unit, free[0].user = free[0], request

    def _free_unit(self, request: DynamicResourceRequest) -> None:
        unit = request.unit
        if unit is not None and unit.user is request:
            unit.user = None
            if not request.preempted:
                unit.finished += 1
            self._rest(unit)

    def _rest(self, unit: ResourceUnit) -> None:
        """Puts a unit behind the others that are free."""
        unit._idle = self._freed
        self._freed += 1

    def _preemptible(self) -> List[DynamicResourceRequest]:
        return [
            user
            for user in self.users
            if user.unit is not None and self._working(user.unit)
        ]

    def _watch_duty(self, unit: ResourceUnit) -> Generator[Any, Any, None]:
        while True:
            yield unit._on_duty.wait_for_change()
            if unit.on_duty and unit.user is None:
                self._rest(unit)
            self._handle_capacity_change(0)
