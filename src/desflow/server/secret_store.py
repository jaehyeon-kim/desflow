"""What a secret store of your own is written with. `DESFLOW_SECRET_STORE` names it."""

from dataclasses import dataclass
from datetime import datetime
from typing import Mapping, Optional, Sequence, Tuple


@dataclass(frozen=True)
class SecretRequest:
    """What the server asks a store for. A later version can add fields.

    Attributes:
        simulation: The name of the simulation that is about to run.
    """

    simulation: str


@dataclass(frozen=True)
class SecretInfo:
    """What the server shows about a secret, which is everything but its value.

    Attributes:
        name: The environment variable that a run reads it from.
        simulations: The simulations whose runs get it.
        created_at: When it was added, with a time zone, or None when it is not known.
        updated_at: When it was last changed, or None.
        updated_by: Who changed it, or None.
    """

    name: str
    simulations: Tuple[str, ...]
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    updated_by: Optional[str] = None


class SecretStore:
    """Where a server reads the secrets of its simulations, when that is not its own
    database.

    Write a subclass with `read`, and set `DESFLOW_SECRET_STORE` to `module:Class` for
    the server and each worker. It is made once, with no argument. Each method is an
    ordinary one, not `async`, and is called in a thread of its own. One that takes more
    than 30 seconds counts as failed. An error in `read` stops the start of the run, and
    its message is shown, so it must not hold a secret.

    With `list`, `put` and `delete` as well, the Secrets page and the API change the
    store. Without them, they say that it is changed elsewhere.
    """

    def read(self, request: SecretRequest) -> Mapping[str, str]:
        """The secrets of a simulation, by the environment variable each becomes.

        Args:
            request: The simulation that is about to run.
        """
        raise NotImplementedError

    def list(self) -> Sequence[SecretInfo]:
        """Every secret, without its value."""
        raise NotImplementedError

    def put(
        self,
        name: str,
        value: Optional[str],
        simulations: Sequence[str],
        actor: Optional[str],
    ) -> None:
        """Adds or replaces a secret.

        Args:
            name: The environment variable that a run reads it from.
            value: Its value, or None to keep the value it has.
            simulations: The simulations whose runs get it.
            actor: Who asked for it, or None.
        """
        raise NotImplementedError

    def delete(self, name: str) -> None:
        """Deletes a secret.

        Args:
            name: The secret.
        """
        raise NotImplementedError
