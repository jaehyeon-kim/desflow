"""A step of a scenario: what changes in a model at a set time of a run."""

from typing import Any, Dict, List, Mapping, Optional, Union

from desflow.models.settings import Interrupt, Setting


class Step(Setting):
    """What happens at one time of a scenario.

    A step sets a registry `path` to a `value`, publishes a `record`, interrupts a task,
    turns arrivals on or off, or does more than one of these.

    Attributes:
        at: Seconds, or a duration such as `"10 min"`, from the start of the run. A step
            has either this or `daily`.
        path: A registry path to set, with `value`.
        value: The value to set.
        record: A ground-truth record to publish.
        interrupt: An `Interrupt` of the running instances of a task.
        activate: An arrival, or a list of them, to turn on.
        deactivate: An arrival, or a list of them, to turn off.
        key: The one key of the mapping variable at `path` to set, or to remove when
            `value` is None.
        daily: A time of day such as `"17:00"`, at which the step applies each day.
        days: The days of a `daily` step: a day from `mon` to `sun`, a range such as
            `"mon-fri"`, or a list of them. Every day by default.
    """

    at: Optional[Union[float, str]] = None
    path: Optional[str] = None
    value: Any = None
    record: Optional[Mapping[str, Any]] = None
    interrupt: Optional[Union[Interrupt, Mapping[str, Any]]] = None
    activate: Optional[Union[str, List[str]]] = None
    deactivate: Optional[Union[str, List[str]]] = None
    key: Optional[str] = None
    daily: Optional[str] = None
    days: Optional[Union[str, List[str]]] = None

    def as_mapping(self) -> Dict[str, Any]:
        """The step with the names that were given, a `path` always with its `value`."""
        found = super().as_mapping()
        return {**found, "value": self.value} if self.path is not None else found
