"""The Server REST API page, from the OpenAPI document of the server's routes."""

from typing import Any, Dict, Iterator, List, Mapping, Set, Tuple

from .meanings import meanings

_INTRO = """\
# Server REST API

Every route of the [server](index.md), generated from its code. The paths below follow \
`/api/v1`, so the first one is `http://127.0.0.1:8090/api/v1/health` on a server with \
the default settings.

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

A running server shows the same routes at `/api/v1/docs`, where you can try them, and \
gives the OpenAPI document at `/api/v1/openapi.json`.
"""
_GROUPS = {
    "health": "Health",
    "simulations": "Simulations",
    "runs": "Runs",
    "schedules": "Schedules",
    "secrets": "Secrets",
    "evaluations": "Evaluations",
}
_PREFIX = "/api/v1"
_MEANINGS = "server_field_meanings.yaml"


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


def _limits(schema: Mapping[str, Any]) -> str:
    """The limits of a value, such as ", 1 to 500", or nothing."""
    for one in schema.get("anyOf", [schema]):
        low, high = one.get("minimum"), one.get("maximum")
        if low is not None and high is not None:
            return f", {low:g} to {high:g}"
        if low is not None:
            return f", {low:g} or more"
        if "exclusiveMinimum" in one:
            return f", above {one['exclusiveMinimum']:g}"
        if "maxLength" in one:
            return f", up to {one['maxLength']} characters"
    return ""


def _operations(found: Mapping[str, Any]) -> Iterator[Tuple[str, str, Dict[str, Any]]]:
    for path, methods in found["paths"].items():
        for method, operation in methods.items():
            yield path.removeprefix(_PREFIX), method.upper(), operation


def _content(answer: Mapping[str, Any]) -> Dict[str, Any]:
    """The schema of a body, or an empty one."""
    for kind, content in answer.get("content", {}).items():
        if kind == "application/json":
            return dict(content.get("schema", {}))
    return {}


def _default(schema: Mapping[str, Any], required: bool) -> str:
    if required:
        return "required"
    value = schema.get("default")
    if isinstance(value, bool):
        return f"`{str(value).lower()}`"
    return "" if value is None or value == {} else f"`{value}`"


def _table(title: str, model: str, rows: List[Tuple[str, str, str]]) -> List[str]:
    words = meanings(_MEANINGS)
    lines = [f"| {title} | What it is | Type | Default |", "|---|---|---|---|"]
    lines += [f"| `{a}` | {words.of(model, a)} | {b} | {c} |" for a, b, c in rows]
    return [*lines, ""]


def _fields(
    schema: Mapping[str, Any], objects: List[str]
) -> List[Tuple[str, str, str]]:
    required = schema.get("required", [])
    return [
        (
            name,
            type_name(one, objects) + _limits(one),
            _default(one, name in required),
        )
        for name, one in schema.get("properties", {}).items()
    ]


def _route(
    path: str, method: str, operation: Mapping[str, Any], objects: List[str]
) -> List[str]:
    lines = [f"### {method} {path}", ""]
    lines += [" ".join(operation["description"].split()), ""]
    rows = [
        (
            one["name"],
            type_name(one["schema"], objects)
            + _limits(one["schema"])
            + (", a header" if one["in"] == "header" else ""),
            _default(one["schema"], one.get("required", False)),
        )
        for one in operation.get("parameters", [])
    ]
    if rows:
        lines += _table("Parameter", "parameters", rows)
    body = operation.get("requestBody")
    if body is not None:
        schema = _content(body)
        if schema:
            lines += [f"**Request:** {type_name(schema, objects)}.", ""]
        else:
            lines += [
                "**Request:** `multipart/form-data`, with each file as `files`.",
                "",
            ]
    for status, answer in operation["responses"].items():
        if not status.startswith("2"):
            continue
        if status == "204":
            lines += ["**Answer:** `204`, with no body.", ""]
            continue
        schema = _content(answer)
        kinds = [kind for kind in answer.get("content", {}) if "json" not in kind]
        what = f"`{kinds[0]}`" if kinds else type_name(schema, objects)
        lines += [f"**Answer:** `{status}`, {what}.", ""]
    return lines


def sent_objects(found: Mapping[str, Any]) -> Set[str]:
    """The names of the objects that a request holds."""
    bodies = (
        _content(operation["requestBody"])
        for _, _, operation in _operations(found)
        if "requestBody" in operation
    )
    return {_name(schema) for schema in bodies if "$ref" in schema}


def server_api_page() -> str:
    """The Server REST API page: every route, then every object they take and give."""
    found = document()
    schemas = {
        name: schema
        for name, schema in found["components"]["schemas"].items()
        if schema.get("type") == "object"
        and "ValidationError" not in name
        and not name.startswith("Body_")
    }
    objects = list(schemas)
    tags = {tag for _, _, operation in _operations(found) for tag in operation["tags"]}
    if tags != set(_GROUPS):
        raise ValueError(
            f"_GROUPS and the tags of the routes differ: {tags ^ set(_GROUPS)}"
        )
    lines = [_INTRO]
    for tag, title in _GROUPS.items():
        lines += ["---", "", f"## {title}", ""]
        for path, method, operation in _operations(found):
            if operation["tags"] == [tag]:
                lines += _route(path, method, operation, objects)
    sent = sent_objects(found)
    for title, chosen in (
        ("Objects You Send", [name for name in schemas if name in sent]),
        ("Objects You Get", [name for name in schemas if name not in sent]),
    ):
        lines += ["---", "", f"## {title}", ""]
        for name in chosen:
            schema = schemas[name]
            lines += [f"### {name}", "", " ".join(schema["description"].split()), ""]
            fields = _fields(schema, objects)
            if name in sent:
                lines += _table("Field", name, fields)
                continue
            # An answer has every field, so there is no default to show
            words = meanings(_MEANINGS)
            lines += ["| Field | What it is | Type |", "|---|---|---|"]
            lines += [*(f"| `{a}` | {words.of(name, a)} | {b} |" for a, b, _ in fields)]
            lines.append("")
    return "\n".join(lines)
