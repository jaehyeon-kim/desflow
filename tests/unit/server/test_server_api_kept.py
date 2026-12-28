"""The REST API under /api/v1 keeps what a released version had.

`api_v1.txt` lists every route, parameter and field, with its type. A line that is gone,
or a parameter or field that a request must now have, breaks a caller of an earlier
1.x release. After an allowed change, which adds lines, write the file again:

    uv run --all-extras python tests/unit/server/test_server_api_kept.py
"""

import sys
from pathlib import Path

import pytest

pytest.importorskip("fastapi")

ROOT = Path(__file__).resolve().parents[3]
KEPT = Path(__file__).with_name("api_v1.txt")
sys.path.insert(0, str(ROOT / "scripts"))

from reference_pages.server_api import document, sent_objects, type_name  # noqa: E402


def lines():
    """Each route, parameter and field as a line."""
    found = document()
    schemas = found["components"]["schemas"]
    out = []
    for path, methods in found["paths"].items():
        for method, operation in methods.items():
            route = f"{method.upper()} {path}"
            out.append(route)
            for one in operation.get("parameters", []):
                needed = " required" if one.get("required") else ""
                kind = type_name(one["schema"], [])
                out.append(f"{route} {one['in']} {one['name']}: {kind}{needed}")
            sent = operation.get("requestBody", {})
            needed = " required" if sent.get("required") else ""
            for body in sent.get("content", {}).values():
                kind = type_name(body["schema"], [])
                out.append(f"{route} body: {kind}{needed}")
            for status in operation["responses"]:
                out.append(f"{route} answers {status}")
    for name, schema in schemas.items():
        if "ValidationError" in name:
            continue
        for field, one in schema.get("properties", {}).items():
            out.append(f"{name}.{field}: {type_name(one, [])}")
        out += [f"{name}.{field} is required" for field in schema.get("required", [])]
    return sorted(out)


def _newly_required(now, kept, sent):
    """The new lines that refuse a request which was right before: a required
    parameter of a kept route, or a required field of a kept object that a request
    holds."""
    routes = [line for line in kept if len(line.split()) == 2]
    objects = {line.partition(".")[0] for line in kept} & sent
    return {
        line
        for line in now - kept
        if line.endswith(" required")
        and (
            line.partition(".")[0] in objects
            or any(line.startswith(f"{route} ") for route in routes)
        )
    }


def test_a_new_required_parameter_or_field_is_found():
    kept = {"GET /runs", "RunRequest.simulation is required", "Run.id: string"}
    breaks = {
        "GET /runs query owner: string required",
        "GET /runs body: Filter required",
        "RunRequest.owner is required",
    }
    allowed = {
        "GET /runs query team: string",
        "Run.owner is required",
        "GET /teams query owner: string required",
    }
    assert _newly_required(kept | breaks | allowed, kept, {"RunRequest"}) == breaks


def test_the_api_keeps_every_route_parameter_and_field():
    now, kept = set(lines()), set(KEPT.read_text(encoding="utf-8").splitlines())
    gone = kept - now
    needed = _newly_required(now, kept, sent_objects(document()))
    assert not gone, f"gone from the API: {sorted(gone)}"
    assert not needed, f"required since this change: {sorted(needed)}"
    assert now == kept, f"new, so write the file again: {sorted(now - kept)}"


if __name__ == "__main__":
    KEPT.write_text("\n".join(lines()) + "\n", encoding="utf-8")
