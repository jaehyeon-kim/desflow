"""The errors the services raise. The routes turn each into an HTTP status and the
pages into a notification."""

from pydantic import ValidationError


class ServerError(Exception):
    """A request the server cannot carry out; its text is for the caller."""


class NotFound(ServerError):
    """The thing the request names does not exist."""


class Conflict(ServerError):
    """The request does not fit the state the thing is in now."""


class Invalid(ServerError):
    """The request itself is wrong, such as an unknown parameter path."""


class ConfigError(ServerError):
    """The server's settings do not let it start."""


def problems(exc: ValidationError) -> str:
    """What is wrong with a request, in one line.

    Args:
        exc: The error of the request's model.
    """
    # An error of the whole model has no field
    return "; ".join(
        ": ".join([*map(str, error["loc"][:1]), error["msg"]]) for error in exc.errors()
    )
