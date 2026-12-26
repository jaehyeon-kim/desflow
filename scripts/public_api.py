"""Write the public API snapshot that tests/unit/test_public_api.py compares with.

The public API is every name a user can reach from the docs or the package: the names
in the `__all__` of every package of `PROMISED_PACKAGES`, every `:::` path on the API
pages (`docs/reference/api/`), and every name a script under `examples/` or
`docs/snippets/` imports from desflow. For each one the
snapshot holds its signature, and for a class the signature of each public member that
a desflow class defines. 1.x keeps the import paths of `PROMISED_PACKAGES` and of the
connector modules under `desflow.connectors`, and no other. The snapshot names each
object at the first of those paths that exports it, not at the module that defines it,
so a module inside a package can move in 1.x without changing the snapshot. A name
written at another path is one line that names the promised path. The `desflow` command
is listed after the objects: each command with its exit codes, and each argument and
option.

The snapshot is the same on every Python the CI matrix runs, because annotations and
defaults are written by this file, not by `repr`, which changes between versions.

Usage: uv run --all-extras python scripts/public_api.py
"""

import ast
import importlib
import importlib.util
import inspect
import re
import sys
import textwrap
import types
import typing
from pathlib import Path, PurePath
from typing import Any, Dict, Iterator, List, NamedTuple, get_args

ROOT = Path(__file__).resolve().parents[1]
API_PAGES = ROOT / "docs" / "reference" / "api"
SNAPSHOT = ROOT / "tests" / "unit" / "public_api.txt"
HEADER = "# Written by scripts/public_api.py. Do not edit by hand."
CLI_HEADER = "[cli]"

# The packages whose names 1.x keeps, in the order a name is looked up: an object is
# named at the first package that lists it in `__all__`. The connector modules under
# `desflow.connectors` are promised too (`is_connector_module`), not the package
# `desflow`, which lists a connector only when its extra is installed.
PROMISED_PACKAGES = (
    "desflow",
    "desflow.values",
    "desflow.blueprint",
    "desflow.analysis",
    "desflow.explain",
    "desflow.models",
    "desflow.resources",
    "desflow.server",
)
_CONNECTORS = "desflow.connectors."

_ADDRESS = re.compile(r" at 0x[0-9a-fA-F]+")
_PATH = re.compile(r"[A-Za-z_][\w.]*")
_SHORT_MODULES = ("builtins", "typing")


def is_connector_module(module: str) -> bool:
    """Whether a module is a connector module, such as `desflow.connectors.egress.kafka`.

    Args:
        module: A dotted module path.

    Returns:
        bool: True for a module under `desflow.connectors` with no private segment.
    """
    return module.startswith(_CONNECTORS) and not any(
        part.startswith("_") for part in module.split(".")
    )


def is_promised_module(module: str) -> bool:
    """Whether 1.x keeps the import path of this module.

    Args:
        module: A dotted module path.

    Returns:
        bool: True for a package of `PROMISED_PACKAGES` or a connector module.
    """
    return module in PROMISED_PACKAGES or is_connector_module(module)


def promised_path(obj: Any, written: str = "") -> str:
    """The path 1.x keeps for an object: a connector stays in its module, any other
    object is at the first package of `PROMISED_PACKAGES` that lists it in `__all__`.

    Args:
        obj: A class, function or value.
        written: The path the object was named by, used when no promised path
            exports it and the object has no path of its own.

    Returns:
        str: The dotted path.
    """
    own = _own_path(obj)
    if own and is_connector_module(obj.__module__):
        return own
    for package in PROMISED_PACKAGES:
        module = importlib.import_module(package)
        found = [n for n in getattr(module, "__all__", []) if getattr(module, n) is obj]
        if found:
            own_name = own.rsplit(".", 1)[-1]
            return f"{package}.{own_name if own_name in found else found[0]}"
    return own or written


class OutsideImport(NamedTuple):
    """One import of a desflow name from a path 1.x does not keep.

    Attributes:
        line: The line of the import.
        text: The import, as written.
        use: The promised path to import the name from, or "" when no promised path
            exports it.
    """

    line: int
    text: str
    use: str


def _promised_use(module: str, name: str) -> str:
    """The promised path of `name` imported from `module`, or "" when none exports it."""
    try:
        obj = resolve(f"{module}.{name}")
    except (ImportError, AttributeError):
        return ""
    found = promised_path(obj, "")
    return found if found and is_promised_module(found.rsplit(".", 1)[0]) else ""


def imports_outside_promise(source: str) -> List[OutsideImport]:
    """The imports of desflow names in a source text that 1.x does not keep.

    A name imported from a package of `PROMISED_PACKAGES` must be in its `__all__`.
    A name imported from a connector module is kept. Any other desflow module is
    outside the promise.

    Args:
        source: The text of a Python file.

    Returns:
        List[OutsideImport]: One entry for each import, in the order of the file.
    """
    found: List[OutsideImport] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                module = alias.name
                if module.startswith("desflow.") and not is_promised_module(module):
                    found.append(OutsideImport(node.lineno, f"import {module}", ""))
        elif (
            isinstance(node, ast.ImportFrom)
            and node.level == 0
            and node.module
            and (node.module == "desflow" or node.module.startswith("desflow."))
        ):
            module = node.module
            if is_connector_module(module):
                continue
            exported = (
                getattr(importlib.import_module(module), "__all__", [])
                if module in PROMISED_PACKAGES
                else []
            )
            for alias in node.names:
                # A star import from a promised package gives only the names of its
                # __all__, so it is inside the promise
                if alias.name in exported or (
                    alias.name == "*" and module in PROMISED_PACKAGES
                ):
                    continue
                found.append(
                    OutsideImport(
                        node.lineno,
                        f"from {module} import {alias.name}",
                        _promised_use(module, alias.name),
                    )
                )
    return sorted(found)


def shadows_a_module(path: str) -> bool:
    """Whether a promised path is also the path of a module.

    `desflow.blueprint.build` is the function `build` and also the module `build.py`,
    and `desflow.explain.verify` is the function `verify` and also `verify.py`.
    `import` finds the function, but mkdocstrings loads the module, so the API page
    names such an object by its module and its name, as `desflow.blueprint.build.build`.

    Args:
        path: A dotted path.

    Returns:
        bool: True when a module has this path.
    """
    try:
        return importlib.util.find_spec(path) is not None
    except (ImportError, AttributeError, ValueError):
        return False


def is_at_promised_path(written: str, promised: str) -> bool:
    """Whether the API page may name an object by `written`, given its promised path.

    Args:
        written: The path as written.
        promised: The object's promised path.

    Returns:
        bool: True when they are equal, when the object is in a connector module, or
            when the promised path is also a module's path and `written` is that
            module and the object's name (`shadows_a_module`).
    """
    return (
        written == promised
        or is_connector_module(written.rsplit(".", 1)[0])
        or (written.rsplit(".", 1)[0] == promised and shadows_a_module(promised))
    )


def scripts() -> Iterator[Path]:
    """Every Python file under examples/ and docs/snippets/."""
    for folder in ("examples", "docs/snippets"):
        yield from sorted(
            p for p in (ROOT / folder).rglob("*.py") if "__pycache__" not in p.parts
        )


def _imported_names(path: Path) -> Iterator[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.ImportFrom)
            and node.module
            and (node.module == "desflow" or node.module.startswith("desflow."))
        ):
            for alias in node.names:
                yield f"{node.module}.{alias.name}"


def names() -> List[str]:
    """Every public path, from the `__all__` of every promised package, the API pages
    and the scripts."""
    found: set[str] = set()
    for package in PROMISED_PACKAGES:
        module = importlib.import_module(package)
        found.update(f"{package}.{name}" for name in module.__all__)
    for page in API_PAGES.glob("*.md"):
        for line in page.read_text(encoding="utf-8").splitlines():
            if line.startswith("::: "):
                found.add(line[4:].strip())
    for path in scripts():
        found.update(_imported_names(path))
    return sorted(found)


def resolve(path: str) -> Any:
    """The object a dotted path names, found as `import` finds it: each name is an
    attribute of the one before it, else a submodule. An attribute wins, so
    `desflow.blueprint.build` is the function that `desflow.blueprint` exports, not
    its module `build.py`. A path that fails that way is read as a module and then
    attributes, as `desflow.blueprint.build.build` is.

    Args:
        path: A dotted path, such as `desflow.SimulationContext`.

    Returns:
        Any: The object.

    Raises:
        ImportError: When no prefix of the path is an importable module.
        AttributeError: When a name is neither an attribute nor a submodule.
    """
    parts = path.split(".")
    try:
        obj = importlib.import_module(parts[0])
        for index, part in enumerate(parts[1:], start=1):
            if hasattr(obj, part):
                obj = getattr(obj, part)
            else:
                obj = importlib.import_module(".".join(parts[: index + 1]))
        return obj
    except ImportError:
        pass
    for cut in range(len(parts), 0, -1):
        try:
            obj = importlib.import_module(".".join(parts[:cut]))
        except ImportError:
            continue
        for part in parts[cut:]:
            obj = getattr(obj, part)
        return obj
    raise ImportError(path)


def _public_module(cls: type) -> str:
    """The module a class is written under: its own, unless a segment of that path is
    private (`pathlib._local` on Python 3.13), then the nearest parent that exports the
    same object under its name (`pathlib`)."""
    parts = cls.__module__.split(".")
    if not any(part.startswith("_") for part in parts):
        return cls.__module__
    for cut in range(len(parts) - 1, 0, -1):
        name = ".".join(parts[:cut])
        if any(part.startswith("_") for part in parts[:cut]):
            continue
        try:
            parent = importlib.import_module(name)
        except ImportError:
            continue
        if getattr(parent, cls.__qualname__, None) is cls:
            return name
    return cls.__module__


def _annotation(value: Any) -> str:
    if value is inspect.Parameter.empty:
        return ""
    if value is None or value is type(None):
        return "None"
    if value is Ellipsis:
        return "..."
    if isinstance(value, str):
        return value
    if isinstance(value, typing.ForwardRef):
        return value.__forward_arg__
    if isinstance(value, typing.TypeVar):
        return value.__name__
    if isinstance(value, list):
        return "[" + ", ".join(_annotation(v) for v in value) + "]"
    origin = typing.get_origin(value)
    args = typing.get_args(value)
    if origin is typing.Union or origin is types.UnionType:
        return " | ".join(_annotation(a) for a in args)
    if origin is typing.Literal:
        return "Literal[" + ", ".join(repr(a) for a in args) + "]"
    if origin is typing.Annotated:
        # Python 3.14 writes `typing.Annotated` for the origin, 3.11 writes `Annotated`.
        return "Annotated[" + ", ".join(_annotation(a) for a in args) + "]"
    if origin is not None:
        return f"{_annotation(origin)}[{', '.join(_annotation(a) for a in args)}]"
    if value is typing.Any:
        return "Any"
    if isinstance(value, type):
        if value.__module__ in _SHORT_MODULES:
            return value.__qualname__
        if value.__module__.startswith("desflow."):
            promised = promised_path(value)
            if promised != f"{value.__module__}.{value.__qualname__}":
                return promised
        return f"{_public_module(value)}.{value.__qualname__}"
    return _ADDRESS.sub("", repr(value))


def _default(value: Any) -> str:
    if isinstance(value, PurePath):
        # `repr` names the class of the running platform, PosixPath or WindowsPath
        return f"PosixPath({value.as_posix()!r})"
    return _ADDRESS.sub("", repr(value))


def _parameter(param: inspect.Parameter) -> str:
    text = param.name
    if param.kind is inspect.Parameter.VAR_POSITIONAL:
        text = "*" + text
    elif param.kind is inspect.Parameter.VAR_KEYWORD:
        text = "**" + text
    annotation = _annotation(param.annotation)
    if annotation:
        text += f": {annotation}"
    if param.default is not inspect.Parameter.empty:
        text += (
            f" = {_default(param.default)}"
            if annotation
            else f"={_default(param.default)}"
        )
    return text


def signature(obj: Any, drop_first: bool = False) -> str:
    """`(params) -> return`, with `/` and `*` markers placed as `inspect` places them.

    Args:
        obj: A callable or a class.
        drop_first: Leave out the first parameter, such as `self`.

    Returns:
        str: The signature, or `(...)` when `inspect` cannot read one.
    """
    try:
        sig = inspect.signature(obj)
    except (TypeError, ValueError):
        return "(...)"
    params = list(sig.parameters.values())
    if drop_first and params:
        params = params[1:]
    parts: List[str] = []
    positional_only = False
    keyword_marker = True
    for param in params:
        kind = param.kind
        if kind is inspect.Parameter.POSITIONAL_ONLY:
            positional_only = True
        elif positional_only:
            parts.append("/")
            positional_only = False
        if kind is inspect.Parameter.VAR_POSITIONAL:
            keyword_marker = False
        elif kind is inspect.Parameter.KEYWORD_ONLY and keyword_marker:
            parts.append("*")
            keyword_marker = False
        parts.append(_parameter(param))
    if positional_only:
        parts.append("/")
    text = f"({', '.join(parts)})"
    returns = _annotation(sig.return_annotation)
    return f"{text} -> {returns}" if returns else text


def _own_path(obj: Any) -> str:
    module = getattr(obj, "__module__", None)
    qualname = getattr(obj, "__qualname__", None)
    if module and qualname and (inspect.isclass(obj) or inspect.isroutine(obj)):
        return f"{module}.{qualname}"
    return ""


def _members(cls: type, path: str) -> Iterator[str]:
    seen = set()
    for klass in cls.__mro__:
        if not klass.__module__.startswith("desflow"):
            continue
        for name, value in vars(klass).items():
            if name.startswith("_") or name in seen:
                continue
            seen.add(name)
            where = f"{path}.{name}"
            if isinstance(value, property):
                yield f"{where}: property"
            elif isinstance(value, staticmethod):
                yield where + signature(value.__func__)
            elif isinstance(value, classmethod):
                yield where + signature(value.__func__, drop_first=True)
            elif inspect.isfunction(value):
                yield where + signature(value, drop_first=True)
            elif inspect.isclass(value):
                yield f"{where}: class"
            else:
                yield f"{where}: {type(value).__qualname__}"


def object_lines(paths: List[str]) -> List[str]:
    """One line per object and per public member, sorted.

    Args:
        paths: The dotted paths of the public objects. An object written at a path
            1.x does not keep gets a line `path = promised path`.

    Returns:
        List[str]: The lines of the snapshot that describe the objects.
    """
    lines = set()
    for path in paths:
        obj = resolve(path)
        promised = promised_path(obj, path)
        if is_connector_module(path.rsplit(".", 1)[0]):
            promised = path
        if promised != path:
            lines.add(f"{path} = {promised}")
            path = promised
        if inspect.isclass(obj):
            lines.add(path + signature(obj))
            lines.update(_members(obj, path))
        elif inspect.isroutine(obj):
            lines.add(path + signature(obj))
        elif inspect.ismodule(obj):
            lines.add(f"{path}: module")
        else:
            lines.add(f"{path}: {type(obj).__qualname__}")
    return sorted(lines)


def _exit_codes(function: Any) -> List[int]:
    """0, and every code the command raises: `typer.Exit` or a usage error.

    The raise statements are read from the command's function and, once each, from
    every function of the same module or of `desflow.cli._common` that it calls,
    directly or through another.
    """
    codes = {0}
    pending = [function]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        tree = ast.parse(textwrap.dedent(inspect.getsource(current)))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                called = current.__globals__.get(node.func.id)
                if inspect.isfunction(called) and called.__module__ in (
                    function.__module__,
                    "desflow.cli._common",
                ):
                    pending.append(called)
            if not (isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)):
                continue
            name = ast.unparse(node.exc.func)
            if name == "typer.BadParameter":
                codes.add(2)
            elif name == "typer.Exit":
                given = node.exc.args[:1] + [
                    k.value for k in node.exc.keywords if k.arg == "code"
                ]
                codes.add(given[0].value if given else 0)  # type: ignore[attr-defined]
    return sorted(codes)


def _callbacks(app: Any, prefix: str) -> Dict[str, Any]:
    found = {}
    if app.registered_callback is not None:
        found[prefix] = app.registered_callback.callback
    for command in app.registered_commands:
        found[f"{prefix} {command.name}"] = command.callback
    for group in app.registered_groups:
        found.update(_callbacks(group.typer_instance, f"{prefix} {group.name}"))
    return found


def _type_name(param: Any) -> str:
    """The name of the type of a parameter as the snapshot has kept it since Typer 0.28,
    read from `param.type_descriptor` (typer/core.py), which Typer 0.29 keeps in place
    of a type object."""
    desc = param.type_descriptor
    annotation = get_args(desc.annotation)[0] if desc.is_list else desc.annotation
    if desc.is_path or (isinstance(annotation, type) and issubclass(annotation, Path)):
        return {"file": "file", "dir": "directory"}.get(desc.path_type, "path")
    if desc.is_ranged:
        return f"{desc.ranged_type_name} range"
    return {int: "int", float: "float", bool: "boolean"}.get(annotation, "str")


def _params(command: Any, path: str) -> Iterator[str]:
    for param in command.params:
        if param.param_type_name == "argument":
            name = param.display_name_raw
            kind = "argument"
        else:
            name = "/".join(param.opts + param.secondary_opts)
            kind = "option"
        required = "required" if param.required else "optional"
        yield (
            f"{path} {name} :: {kind}, {_type_name(param)}, "
            f"default {_default(param.default)}, {required}"
        )


def cli_lines() -> List[str]:
    """Each command path with its exit codes, then each of its arguments and options."""
    from typer.main import get_command

    from desflow.cli import app

    callbacks = _callbacks(app, "desflow")
    lines = []

    def walk(command: Any, path: str) -> None:
        function = callbacks.get(path)
        codes = _exit_codes(function) if function is not None else [0]
        lines.append(f"{path} :: exit codes {', '.join(map(str, codes))}")
        lines.extend(_params(command, path))
        for name, child in sorted(getattr(command, "commands", {}).items()):
            walk(child, f"{path} {name}")

    walk(get_command(app), "desflow")
    return lines


def snapshot() -> str:
    """The whole snapshot: the objects, then the commands.

    Returns:
        str: The snapshot file's text.
    """
    lines = [HEADER, *object_lines(names()), CLI_HEADER, *cli_lines()]
    return "\n".join(lines) + "\n"


def key(line: str) -> str:
    """What a line describes: the text before ` :: ` for a command, else the path.

    Args:
        line: One line of the snapshot.

    Returns:
        str: The command or the dotted path the line describes.
    """
    if " :: " in line:
        return line.split(" :: ")[0]
    match = _PATH.match(line)
    return match.group(0) if match else line


def main() -> None:
    """Writes the snapshot file."""
    SNAPSHOT.write_text(snapshot(), encoding="utf-8")
    print(f"Wrote {SNAPSHOT.relative_to(ROOT)}", file=sys.stderr)


if __name__ == "__main__":
    main()
