"""The HTTP client of `desflow remote`, on the standard library, so that the commands work
without the server extra."""

import base64
import http.client
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Tuple

import typer

from desflow.cli._common import fail, refuse

DEFAULT_URL = "http://127.0.0.1:8090"
# A change of parameters and an upload wait for a run or for the storage
_TIMEOUT = 60.0
# A server that ends in the middle of an answer raises the second
_SILENT = (OSError, http.client.HTTPException)
# How long a wait goes on while no server answers, such as during its restart
_PATIENCE = 300.0
# The answers of a proxy whose server is away
_AWAY = (502, 503, 504)


class _AwayError(Exception):
    """No server answered a request of a wait."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuses a redirect, which would send the login to another address."""

    def redirect_request(self, *args: Any) -> None:
        return None


class Client:
    """Calls the REST API of a server. A refusal ends the command with the server's
    reason and the exit code 1, and a server that does not answer with 2.

    Args:
        url: The address of the server, such as `http://127.0.0.1:8090`, or None for
            `DESFLOW_URL` or the default.
    """

    def __init__(self, url: Optional[str]):
        self.url = (url or os.environ.get("DESFLOW_URL") or DEFAULT_URL).rstrip("/")
        parts = urllib.parse.urlsplit(self.url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            refuse("the address of the server starts with http:// or https://")
        if parts.username is not None or parts.query:
            refuse(
                "the address of the server holds no login; set DESFLOW_USER and "
                "DESFLOW_PASSWORD"
            )
        user = os.environ.get("DESFLOW_USER") or "user"
        password = os.environ.get("DESFLOW_PASSWORD") or "password"
        login = base64.b64encode(f"{user}:{password}".encode()).decode()
        self._headers = {"Authorization": f"Basic {login}", "User-Agent": "desflow"}
        self._opener = urllib.request.build_opener(_NoRedirect)
        self._waits = False

    def __call__(
        self,
        method: str,
        path: str,
        body: Any = None,
        files: Optional[Mapping[str, bytes]] = None,
        accepts: Optional[int] = None,
        as_text: bool = False,
        **query: Any,
    ) -> Any:
        """Sends a request, and gives the answer: what its JSON holds, or its text.

        Args:
            method: The HTTP method.
            path: The path below `/api/v1`, with each name in it quoted.
            body: What the body holds as JSON, or None.
            files: The files to upload by their path, in place of a body.
            accepts: An error status whose answer is given as any other.
            as_text: Whether the answer is a text, such as a file, and not JSON.
            query: The parameters of the address. One that is None is left out.
        """
        with self._open(method, path, body, files, query, accepts) as answer:
            try:
                data = answer.read()
            except _SILENT as exc:
                self._silent(exc)
        if as_text:
            return data.decode("utf-8", "replace")
        try:
            return json.loads(data) if data else None
        except ValueError:
            refuse(f"{self.url} is not a desflow server: its answer is not JSON")

    def wait(
        self,
        path: str,
        ended: Callable[[Any], bool],
        every: float,
        limit: float = math.inf,
        **query: Any,
    ) -> Any:
        """Asks for a path until its answer is an end, and gives the last answer. When
        no server answers, it goes on asking for five minutes, because the run goes on.

        Args:
            path: The path below `/api/v1`.
            ended: Whether an answer is an end.
            every: The seconds between two requests.
            limit: The seconds after which it gives the answer it has.
            query: The parameters of the address.
        """
        started, away, found = time.monotonic(), None, None
        self._waits = True
        try:
            while True:
                try:
                    found = self("GET", path, **query)
                except _AwayError as exc:
                    if away is None:
                        away = time.monotonic()
                        typer.echo(f"{exc}; asking again for 5 minutes", err=True)
                    elif time.monotonic() - away > _PATIENCE:
                        refuse(str(exc))
                else:
                    away = None
                    if ended(found):
                        return found
                if found is not None and time.monotonic() - started > limit:
                    return found
                time.sleep(every)
        finally:
            self._waits = False

    def events(self, path: str, **query: Any) -> Iterator[Tuple[str, str]]:
        """The kind and the data of each server-sent event, until the server ends them.

        Args:
            path: The path below `/api/v1`.
            query: The parameters of the address.
        """
        with self._open("GET", path, None, None, query) as answer:
            kind = ""
            try:
                for line in answer:
                    name, _, value = line.decode("utf-8").rstrip("\r\n").partition(": ")
                    if name == "event":
                        kind = value
                    elif name == "data":
                        yield kind, value
            except _SILENT as exc:
                self._silent(exc)

    def _open(
        self,
        method: str,
        path: str,
        body: Any,
        files: Optional[Mapping[str, bytes]],
        query: Mapping[str, Any],
        accepts: Optional[int] = None,
    ) -> Any:
        address = f"{self.url}/api/v1{path}"
        given = {name: value for name, value in query.items() if value is not None}
        if given:
            address += "?" + urllib.parse.urlencode(given, doseq=True)
        headers, data = dict(self._headers), None
        if files is not None:
            headers["Content-Type"], data = _form(files)
        elif body is not None:
            headers["Content-Type"] = "application/json"
            try:
                data = json.dumps(body, allow_nan=False, default=str).encode()
            except ValueError:
                refuse("a number of the request is not finite")
        request = urllib.request.Request(address, data, headers, method=method)
        try:
            return self._opener.open(request, timeout=_TIMEOUT)
        except urllib.error.HTTPError as exc:
            if exc.code == accepts:
                return exc
            self._refused(exc)
        except (*_SILENT, ValueError) as exc:
            self._silent(exc)

    def _refused(self, exc: urllib.error.HTTPError) -> None:
        if self._waits and exc.code in _AWAY:
            raise _AwayError(f"{self.url} answered with the status {exc.code}")
        if exc.code == 401:
            fail("the server refuses the login; set DESFLOW_USER and DESFLOW_PASSWORD")
        if exc.code >= 500:
            refuse(
                f"{self.url} failed to answer, with the status {exc.code}; the log of "
                "the server says why"
            )
        try:
            detail = json.loads(exc.read())["detail"]
        except (*_SILENT, ValueError, TypeError, KeyError):
            refuse(
                f"{self.url} is not a desflow server, or a name in the command cannot "
                f"be one: its answer is {exc.code}"
            )
        fail(str(detail))

    def _silent(self, exc: Exception) -> None:
        reason = getattr(exc, "reason", None) or exc
        message = f"no server answers at {self.url}: {reason}"
        if self._waits:
            raise _AwayError(message)
        refuse(message)


def quoted(name: str) -> str:
    """A name as a part of an address.

    Args:
        name: The name of a simulation or a secret, or the id of a run.
    """
    return urllib.parse.quote(name, safe="")


def _form(files: Mapping[str, bytes]) -> Tuple[str, bytes]:
    """The files as the body of a form, with its content type."""
    border = uuid.uuid4().hex
    parts: List[bytes] = []
    for path, data in files.items():
        name = path.replace("\\", "\\\\").replace('"', '\\"')
        head = f'form-data; name="files"; filename="{name}"'
        parts += [f"--{border}\r\nContent-Disposition: {head}\r\n\r\n".encode()]
        parts += [data, b"\r\n"]
    parts.append(f"--{border}--\r\n".encode())
    return f"multipart/form-data; boundary={border}", b"".join(parts)


def read_model(path: Path) -> Dict[str, bytes]:
    """The files of a simulation by their path in its folder, without those that no
    version holds: names that start with a dot, `__pycache__` and `.pyc` files.

    Args:
        path: The folder, or a single YAML or Python file.
    """
    if path.is_file():
        return {path.name: path.read_bytes()}
    if not path.is_dir():
        refuse(f"there is no folder or file {path}")
    found = {}
    for file in sorted(path.rglob("*")):
        inside = file.relative_to(path)
        left_out = any(
            part.startswith(".") or part == "__pycache__" for part in inside.parts
        )
        if file.is_file() and not left_out and file.suffix != ".pyc":
            found[inside.as_posix()] = file.read_bytes()
    if not found:
        refuse(f"the folder {path} holds no file")
    return found


def read_values(given: Optional[List[str]], option: str = "--set") -> Dict[str, Any]:
    """`PATH=VALUE` options as a mapping, each value read as YAML.

    Args:
        given: The options as typed.
        option: What they are called in a refusal.
    """
    import yaml

    found: Dict[str, Any] = {}
    for item in given or []:
        path, separator, text = item.partition("=")
        if not separator or not path:
            raise typer.BadParameter(f"{item!r} is not PATH=VALUE", param_hint=option)
        try:
            value = yaml.safe_load(text)
        except yaml.YAMLError:
            raise typer.BadParameter(
                f"{text!r} is not a YAML value", param_hint=option
            ) from None
        found[path] = _number(value) if isinstance(value, (str, float)) else value
    return found


def _number(value: Any) -> Any:
    """YAML 1.1 reads 1e-3 as text, and the API writes no limit as null."""
    if isinstance(value, str) and value[:1] not in "0123456789+-.":
        return value
    try:
        number = float(value)
    except ValueError:
        return value
    if math.isnan(number):
        raise typer.BadParameter("a value is not .nan", param_hint="--set")
    if math.isinf(number):
        return None if number > 0 else value
    return number if isinstance(value, float) or "e" in value.lower() else value


def show_table(rows: List[Dict[str, Any]], empty: str) -> None:
    """Prints rows under the names of their columns.

    Args:
        rows: The rows, all with the same columns.
        empty: What is printed when there are none.
    """
    if not rows:
        typer.echo(empty)
        return
    lines = [[*rows[0]], *([shown(value) for value in row.values()] for row in rows)]
    widths = [max(len(line[at]) for line in lines) for at in range(len(lines[0]))]
    for line in lines:
        cells = (cell.ljust(width) for cell, width in zip(line, widths))
        typer.echo("  ".join(cells).rstrip())


def show_json(value: Any) -> None:
    """Prints an answer of the API unchanged.

    Args:
        value: What its JSON holds.
    """
    typer.echo(json.dumps(value, indent=2, ensure_ascii=False))


def shown(value: Any) -> str:
    """A value of an answer as text for a person.

    Args:
        value: The value.
    """
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.6g}"
    if isinstance(value, (dict, list, bool)):
        return json.dumps(value, ensure_ascii=False)
    return str(value).replace("\n", " ")


def moment(time: Optional[str]) -> Optional[str]:
    """A time of the API to the second, which is in UTC.

    Args:
        time: Such as `2026-01-05T09:00:00.123456Z`, or None.
    """
    return None if time is None else f"{time[:10]} {time[11:19]} UTC"
