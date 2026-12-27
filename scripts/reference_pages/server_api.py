"""The Server REST API page and the OpenAPI document that it shows."""

import json
from typing import Any, Dict, Iterator, List, Mapping, Set, Tuple

from .meanings import meanings

_INTRO = """\
# Server REST API

Every route of the [server](index.md), generated from its code. Open a route to see what \
you send and what you get. The first one is `http://127.0.0.1:8090/api/v1/health` on a \
server with the default settings.

- **Login:** HTTP Basic, with the user and the password of the server. Only \
`GET /health` answers without it.
- **Bodies:** JSON, except the files of an upload. A field that the server does not \
know is refused.
- **Times:** ISO 8601, in UTC.
- **Errors:** `{"detail": "..."}` with the status `401` without the login, `403` for a \
change sent from a page of another web site, `404` for \
something that does not exist, `409` when the state does not allow the request, such as \
a stop of a run that has ended, and `422` for a wrong value.
- **Changes:** a 1.x release adds routes and fields and removes none, as the \
[Compatibility Policy](../about/compatibility.md) says. Ignore a field you do not know.
- **Try a route:** this page only shows them. A running server has the same page at \
`/api/v1/docs`, such as `http://127.0.0.1:8090/api/v1/docs`, where you can send requests.
- **For a tool:** download [openapi.json](openapi.json), the OpenAPI document of all the \
routes. A running server gives its own at `/api/v1/openapi.json`.

---

## Routes

<swagger-ui src="openapi.json"></swagger-ui>

??? note "The same routes as a list"

    | Route | What it does |
    |---|---|
"""
_MEANINGS = "server_field_meanings.yaml"
# The fields that a request and an answer share, in the words of an answer
_IN_ANSWERS = {
    "version": "the id of the version",
    "actor": "who asked, in their own words",
    "reason": "why, in their own words",
    "params": "the values that were set, by registry path",
}


def document() -> Dict[str, Any]:
    """The OpenAPI document of the routes, made without starting a server."""
    from fastapi import FastAPI

    from desflow.server.api import add_api

    app = FastAPI(title="desflow")
    add_api(app)
    return app.openapi()


def _name(schema: Mapping[str, Any]) -> str:
    return str(schema["$ref"].rpartition("/")[2])


def type_name(schema: Mapping[str, Any], objects: List[str]) -> str:
    """The type of a value in words, with a link for an object of the page.

    Args:
        schema: The value's JSON Schema.
        objects: The names of the objects that are on the page.
    """
    if "$ref" in schema:
        name = _name(schema)
        return f"[{name}](#{name.lower()})" if name in objects else f"`{name}`"
    if "anyOf" in schema:
        names = [type_name(one, objects) for one in schema["anyOf"]]
        return " or ".join(dict.fromkeys(names))
    if "enum" in schema:
        return " or ".join(f"`{value}`" for value in schema["enum"])
    kind = schema.get("type")
    if kind == "array":
        if "prefixItems" in schema:
            return "a list of two numbers"
        return f"a list of {type_name(schema.get('items', {}), objects)}"
    if kind == "object":
        inner = schema.get("additionalProperties")
        if isinstance(inner, dict) and inner:
            return f"an object of {type_name(inner, objects)}"
        return "object"
    if kind is None:
        return "any value"
    return "time" if schema.get("format") == "date-time" else str(kind)


def _operations(found: Mapping[str, Any]) -> Iterator[Tuple[str, str, Dict[str, Any]]]:
    for path, methods in found["paths"].items():
        for method, operation in methods.items():
            yield path, method.upper(), operation


def _content(answer: Mapping[str, Any]) -> Dict[str, Any]:
    """The schema of a body, or an empty one."""
    for kind, content in answer.get("content", {}).items():
        if kind == "application/json":
            return dict(content.get("schema", {}))
    return {}


def _answer_meaning(model: str, field: str) -> str:
    """What a field of an answer is. A meaning that the file gives only for all objects
    is written for a request, so an answer has its own words for it."""
    words = meanings(_MEANINGS)
    found = words.of(model, field)
    if field in _IN_ANSWERS and found == words.of("shared", field):
        return _IN_ANSWERS[field]
    return found


def sent_objects(found: Mapping[str, Any]) -> Set[str]:
    """The names of the objects that a request holds."""
    bodies = (
        _content(operation["requestBody"])
        for _, _, operation in _operations(found)
        if "requestBody" in operation
    )
    return {_name(schema) for schema in bodies if "$ref" in schema}


def openapi_text() -> str:
    """The OpenAPI document as the site publishes it, with what each parameter and
    field is."""
    from desflow import __version__

    found = document()
    found["info"].update(title="desflow server", version=__version__)
    words = meanings(_MEANINGS)
    for path, _, operation in _operations(found):
        operation["description"] = " ".join(operation["description"].split())
        named = "secret" if "/secrets" in path else "simulation"
        for one in operation.get("parameters", []):
            meaning = words.of("parameters", one["name"])
            one["description"] = meaning.replace("{object}", named)
    sent = sent_objects(found)
    for name, schema in found["components"]["schemas"].items():
        # An upload's body and FastAPI's own errors have no meanings of ours
        if "ValidationError" in name or name.startswith("Body_"):
            continue
        if "description" in schema:
            schema["description"] = " ".join(schema["description"].split())
        for field, one in schema.get("properties", {}).items():
            one["description"] = (
                words.of(name, field) if name in sent else _answer_meaning(name, field)
            )
    return json.dumps(found, indent=2, ensure_ascii=False) + "\n"


def server_api_page() -> str:
    """The Server REST API page: the OpenAPI document in Swagger UI, and its routes as a
    list, which the search of the site reads."""
    rows = [
        f"    | `{method} {path}` | {' '.join(operation['description'].split())} |"
        for path, method, operation in _operations(document())
    ]
    return _INTRO + "\n".join(rows) + "\n"
