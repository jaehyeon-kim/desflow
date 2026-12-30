"""Keeps the secrets in a sink's address out of what the library that sends for it logs."""

import contextlib
import logging
import re
from contextvars import ContextVar
from typing import Iterator, Set
from urllib.parse import quote, urlsplit

_quiet: ContextVar[bool] = ContextVar("desflow_quiet", default=False)

# The loggers of the OTLP exporters, and of the client they send with, that can name the
# address
_OTLP_LOGGERS = (
    "opentelemetry.exporter.otlp.common.http",
    "opentelemetry.exporter.otlp.proto.http.metric_exporter",
    "opentelemetry.exporter.otlp.proto.http.trace_exporter",
    "opentelemetry.sdk.metrics._internal.export",
    "urllib3.connectionpool",
    "urllib3.util.retry",
)
# Those of httpx and of what it sends with: the whole address, and at DEBUG the headers
# of the answer, whose `Location` can repeat it
_HTTPX_LOGGERS = ("httpx", "httpcore.http11", "httpcore.http2", "httpcore.proxy")
_hidden: Set[str] = set()


def _not_quiet(record: logging.LogRecord) -> bool:
    return not _quiet.get()


@contextlib.contextmanager
def without_httpx_log() -> Iterator[None]:
    """Leaves out what httpx logs for each request made inside the block, because it holds
    the whole address. The requests of the rest of the program keep their lines."""
    for name in _HTTPX_LOGGERS:
        logging.getLogger(name).addFilter(_not_quiet)
    token = _quiet.set(True)
    try:
        yield
    finally:
        _quiet.reset(token)


def _shortened(text: str) -> str:
    for part in sorted(_hidden, key=len, reverse=True):
        text = text.replace(part, "/..." if part.startswith("/") else "...")
    return text


def _without_secrets(record: logging.LogRecord) -> bool:
    text = record.getMessage()
    shown = _shortened(text)
    if shown != text:
        record.msg, record.args = shown, ()
    if record.exc_info:
        # A handler writes the traceback after the message, and its last line can name
        # the address
        trace = logging.Formatter().formatException(record.exc_info)  # type: ignore[arg-type]
        shown = _shortened(trace)
        if shown != trace:
            record.exc_text, record.exc_info = shown, None
    return True


def _as_sent(part: str) -> str:
    """A path or a query as the client sends it: a character that needs no `%` code has
    none, and every other one has it in capitals."""

    def plain(code: "re.Match[str]") -> str:
        char = chr(int(code[1], 16))
        return char if re.match(r"[A-Za-z0-9._~-]", char) else code[0].upper()

    return quote(re.sub("%([0-9A-Fa-f]{2})", plain, part), safe="!#$%&'()*+,/:;=?@[]~")


def hide_otlp_address(endpoint: str) -> None:
    """Writes `...` for the path and the query of an address in the log of the OTLP
    exporters, because each can hold a token.

    Args:
        endpoint: The address, whose path and query may be empty.
    """
    parts = urlsplit(endpoint)
    given = [part for part in (parts.path.rstrip("/"), parts.query) if part]
    if not given:
        return
    sent = [_as_sent(part) for part in given]
    # The client may write a bracket as its code
    coded = [part.replace("[", "%5B").replace("]", "%5D") for part in sent]
    _hidden.update(given, sent, coded)
    for name in _OTLP_LOGGERS:
        logging.getLogger(name).addFilter(_without_secrets)
