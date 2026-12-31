"""Loads a simulation from a folder and the name of its entry file.

Every command loads a blueprint, a builder file and a low-level file through
`load_context`, so all of them take the same files.
"""

import atexit
import contextlib
import functools
import importlib.machinery
import importlib.util
import itertools
import os
import shutil
import sys
import tempfile
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, Iterator, List, Mapping, Optional, Type, Union

from desflow.blueprint.build import Preview, preview_builder
from desflow.blueprint.loader import entry_modules
from desflow.builder.context import SimulationContext, parts_of
from desflow.builder.low_level import LowLevelModel
from desflow.utils import is_builder_file

# Whether a Python entry is being imported
_loading: ContextVar[bool] = ContextVar("loading", default=False)

# Each Python entry is imported under a new name, so two loads never share a module
_entry_numbers = itertools.count()


def load_context(
    folder: Union[str, Path],
    entry: str,
    preview: Optional[Preview] = None,
    variables: Optional[Mapping[str, str]] = None,
    now: Optional[datetime] = None,
) -> SimulationContext:
    """Builds the simulation that `entry` in `folder` defines.

    An entry ending in `.py` is a Python file: it is imported under a new module
    name each call, with `folder` first on `sys.path` during the import, so its
    imports resolve from its folder, not from a file of another folder loaded
    earlier, and its `if __name__ == "__main__":` block does not run. Its
    `DESFLOW_APP` names the simulation to use; without it, the file must define exactly
    one `SimulationContext` at module level, or no context and exactly one
    `LowLevelModel`, which is loaded as the model of a new context. Any other entry
    is a YAML blueprint, built by `SimulationContext.from_yaml`.

    Args:
        folder: A local folder, or a URI that `pyarrow.fs.FileSystem.from_uri`
            reads, such as `s3://bucket/sims/shop` or `file:///srv/shop`. A URI
            folder is copied to a temporary local folder first, which is removed
            when the process ends, because `!python` references and Python imports
            resolve from the entry's folder.
        entry: The entry file's name inside `folder`.
        preview: The preview `desflow run --sample` and `--stdout` make. A
            builder file is imported first, and its sinks are then replaced as a
            blueprint's are (`preview_builder`).
        variables: Values for `${NAME}`, used before the environment, as `desflow
            run --var NAME=VALUE` gives them. A Python file finds them in `os.environ`
            while it is imported.
        now: The moment that `now` and relative times such as `-1d` in a blueprint
            count from, with a time zone. The moment the file is read, when not
            given. A Python file computes its own times, so it is not used for one.

    Returns:
        SimulationContext: The built context, not yet run.

    Raises:
        NoContextError: If a Python entry defines no context and no
            `LowLevelModel`. It is a `ValueError`.
        EntryNotFoundError: If `folder` is a URI and `entry` is not a file in it. It
            is a `ValueError`.
        ValueError: If a Python entry defines several contexts with no `DESFLOW_APP`,
            or `DESFLOW_APP` names no simulation.
        ImportError: If `folder` is a URI and pyarrow is not installed.
        BlueprintError: If a blueprint is invalid.
    """
    local = _local_folder(folder)
    path = local / entry
    if isinstance(folder, str) and "://" in folder and not path.is_file():
        raise EntryNotFoundError(f"no file {folder}/{entry}")
    if not is_builder_file(path):
        return SimulationContext.from_yaml(path, preview, variables, now)
    with _environment(variables or {}):
        context = _python_context(path)
    if preview is not None:
        preview_builder(context, preview)
    # analyze(verify=True) builds a new copy from the local file
    parts_of(context).defaults.source = functools.partial(
        load_context, local, entry, variables=variables
    )
    return context


@contextlib.contextmanager
def _environment(variables: Mapping[str, str]) -> Iterator[None]:
    """Holds the variables in `os.environ`, before the values it has."""
    before = {name: os.environ.get(name) for name in variables}
    os.environ.update(variables)
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def is_loading() -> bool:
    """Whether the code that calls this runs because `load_context` imports its file. A
    split model that runs itself then would start its processes from each of them."""
    return _loading.get()


def forget_module(context: SimulationContext) -> None:
    """Drops the module of a Python file whose run has ended, so many runs of one file
    do not keep many copies of it.

    Args:
        context: The context, whose run is closed.
    """
    sys.modules.pop(parts_of(context).defaults.module or "", None)


def _local_folder(folder: Union[str, Path]) -> Path:
    """The folder itself, or a local copy of a URI folder."""
    if not (isinstance(folder, str) and "://" in folder):
        return Path(folder)
    try:
        from pyarrow import fs
    except ImportError:
        raise ImportError(
            f"loading from {folder} needs pyarrow; install it with "
            'pip install "desflow[parquet]"'
        ) from None
    source, root = fs.FileSystem.from_uri(folder)
    local = Path(tempfile.mkdtemp(prefix="desflow-"))
    atexit.register(shutil.rmtree, local, ignore_errors=True)
    fs.copy_files(
        root,
        str(local),
        source_filesystem=source,
        destination_filesystem=fs.LocalFileSystem(),
    )
    return local


class EntryNotFoundError(ValueError):
    """The entry of a URI folder is not a file in it."""


class NoContextError(ValueError):
    """A Python file that defines no module-level `SimulationContext` or
    `LowLevelModel`, such as a script that builds `DynamicRealtimeEnvironment`
    itself."""


def _python_context(path: Path) -> SimulationContext:
    """Imports a Python file and returns the context it defines, or a new one with
    its low-level model."""
    name = f"desflow_entry_{next(_entry_numbers)}"
    # The loader is given, because importlib knows only `.py` in lower case
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_file_location(name, path, loader=loader)
    if spec is None or spec.loader is None:
        raise ValueError(f"{path} cannot be imported as a Python file")
    module = importlib.util.module_from_spec(spec)
    # Registered before it runs, as an import does, so its classes can find it
    sys.modules[name] = module
    folder = str(path.parent)
    sys.path.insert(0, folder)
    token = _loading.set(True)
    try:
        with entry_modules(path.parent):
            spec.loader.exec_module(module)
    finally:
        _loading.reset(token)
        sys.path.remove(folder)

    context = _defined(module, path)
    parts_of(context).defaults.module = name
    return context


def _defined(module: ModuleType, path: Path) -> SimulationContext:
    """The simulation that an imported file defines: the one `DESFLOW_APP` names, else
    its one context, else its one low-level model."""
    chosen = getattr(module, "DESFLOW_APP", None)
    if chosen is not None:
        named = getattr(module, chosen, None)
        if not isinstance(named, (SimulationContext, LowLevelModel)):
            raise ValueError(
                f"{path} sets DESFLOW_APP = {chosen!r}, which is not a "
                "SimulationContext or a LowLevelModel defined in the file"
            )
        return _context_of(named)
    kinds: List[Type[Any]] = [SimulationContext, LowLevelModel]
    for kind in kinds:
        found = {n: v for n, v in vars(module).items() if isinstance(v, kind)}
        objects: Dict[int, Any] = {id(value): value for value in found.values()}
        if len(objects) == 1:
            return _context_of(*objects.values())
        if objects:
            raise ValueError(
                f"{path} defines several {kind.__name__} objects "
                f"({', '.join(found)}); "
                'name the one to use with DESFLOW_APP = "<name>"'
            )
    raise NoContextError(
        f"{path} defines no SimulationContext and no LowLevelModel at module level. A "
        "builder file defines app = SimulationContext(...), and a low-level file "
        "shop = LowLevelModel(model, sim_id=...), where model(env, sampler) builds the "
        "model"
    )


def _context_of(found: Union[SimulationContext, LowLevelModel]) -> SimulationContext:
    """A context as it is, or a new one with the low-level model."""
    if isinstance(found, SimulationContext):
        return found
    factor = found.factor
    if factor is None:
        factor = 1.0 if found.split is None else 0.0
    context = SimulationContext(sim_id=found.sim_id, factor=factor)
    defaults = parts_of(context).defaults
    defaults.split = found.split
    defaults.factor_is_given = found.factor is not None
    return context.add_low_level(found.function)
