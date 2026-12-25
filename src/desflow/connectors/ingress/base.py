import queue
from dataclasses import dataclass
from typing import Any, Optional, Tuple

_OLD_KEYS = ("path_id", "param_path", "param_value")


class KeyedChange(Tuple[str, Any]):
    """A change of one key of a mapping variable, as an ingress queue item: the
    `(path, value)` pair of a change with a key beside it.

    Args:
        path: The registry path of the variable.
        value: The new value of the key, or None to remove the key.
        key: The key, as the message gives it.
        actor: The class name of the connector that sent it, which the environment
            adds.
    """

    key: Any
    actor: Optional[str]

    def __new__(
        cls, path: str, value: Any, key: Any, actor: Optional[str] = None
    ) -> "KeyedChange":
        made = super().__new__(cls, (path, value))
        made.key, made.actor = key, actor
        return made


@dataclass(frozen=True)
class StreamMessage:
    """A message that starts an entity, as an ingress queue item.

    Args:
        arrival: The arrival with a `stream` that takes it.
        data: The decoded message, whose fields become the entity's attributes.
    """

    arrival: str
    data: Any


def parse_change(data: Any) -> Tuple[str, Any]:
    """
    Reads a parameter change from a decoded ingress message.

    Every ingress connector takes a change as a mapping with `path`, the registry
    path, and `value`, its new value: `{"path": "Shop.arrival.orders.rate",
    "value": 10.0}`. These are the names a scenario step uses. A `key` is not read
    here; `BaseIngress.queue_item` reads it.

    Args:
        data: The decoded message, such as a parsed JSON object or a table row.

    Returns:
        The `(path, value)` tuple the SimulationRegistry applies.

    Raises:
        ValueError: If `data` is not a mapping, `path` is not a non-empty string,
            or `value` is missing or null. The message names the old keys when `data`
            uses them.
    """
    if not isinstance(data, dict):
        raise ValueError(
            f"expected an object with path and value, got {type(data).__name__}"
        )
    path = data.get("path")
    value = data.get("value")
    if not isinstance(path, str) or not path or value is None:
        reason = f"expected a non-empty path and a non-null value, got {data!r}"
        # A sender written for desflow 0.20.0 or earlier still uses the old keys.
        if any(key in data for key in _OLD_KEYS):
            reason += (
                "; path_id, param_path and param_value were renamed to path and"
                " value in desflow 0.21.0"
            )
        raise ValueError(reason)
    return path, value


def stream_of(provider: Any) -> Optional[str]:
    """The arrival whose entities a connector's messages start, or None.

    Args:
        provider: The connector, which need not be a `BaseIngress`.
    """
    name = getattr(provider, "stream_arrival", None)
    return name if isinstance(name, str) else None


class BaseIngress:
    """
    Base class for all ingress providers in the simulation.

    Ingress providers act as asynchronous listeners that bridge external
    data sources (such as Kafka topics, Redis channels, or local schedules)
    with the simulation's internal state. They are responsible for fetching
    updates and placing them into a thread-safe queue for the registry to process.

    Attributes:
        stream_arrival (str | None): The arrival with a `stream` whose entities the
            messages start, which `KafkaIngress` and `RedisIngress` take as `arrival`.
            None, the default, makes each message a parameter change.
    """

    stream_arrival: Optional[str] = None

    def queue_item(self, data: Any) -> Any:
        """
        The item a decoded message becomes on the ingress queue.

        A change with a `key` changes that key of a mapping variable, and a null
        `value` then removes the key.

        Args:
            data: The decoded message.

        Returns:
            Any: A `StreamMessage` when the connector has a `stream_arrival`, a
                `KeyedChange` when the message has a `key`, otherwise what
                `parse_change` gives.

        Raises:
            ValueError: As `parse_change`, for a connector with no `stream_arrival`. A
                null `value` is accepted beside a `key`.
        """
        if self.stream_arrival is not None:
            return StreamMessage(self.stream_arrival, data)
        key = data.get("key") if isinstance(data, dict) else None
        if key is None:
            return parse_change(data)
        path = data.get("path")
        if isinstance(path, str) and path and "value" in data:
            return KeyedChange(path, data["value"], key)
        return KeyedChange(*parse_change(data), key)

    async def run(self, ingress_queue: queue.Queue) -> None:
        """
        Listens to an external source and pushes updates to the ingress queue.

        This method should be implemented as an asynchronous loop that waits
        for external signals or data and converts them into (path, value)
        tuples suitable for the SimulationRegistry.

        Args:
            ingress_queue: A thread-safe queue used to transmit updates
                to the main simulation environment.

        Raises:
            NotImplementedError: If the subclass does not override this method.
        """
        raise NotImplementedError("Subclasses must implement the run method.")
