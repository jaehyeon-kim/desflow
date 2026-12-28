"""Runs one `desflow` command for a tool of `desflow mcp`, in a process of its own."""

import json
import sys
from pathlib import Path
from typing import Any, Dict


def _has_no_end(file: str, variables: Any) -> bool:
    """Whether a single run of a model would never end, because it sets neither
    `run.until` nor `run.stop`. False also when the file cannot be built, so that the
    command reports that error itself."""
    from desflow.builder.context import parts_of
    from desflow.loading import load_context

    path = Path(file)
    try:
        context = load_context(path.parent, path.name, None, variables)
    except (Exception, SystemExit):
        return False
    defaults = parts_of(context).defaults
    return defaults.until is None and defaults.stop is None


def main() -> None:
    """Runs the command given after the first argument, which is null, or the file and the
    variables of a model that must have an end. An error of a run is printed as its
    message, without the traceback that the command shows."""
    from desflow.cli import app

    model: Dict[str, Any] = json.loads(sys.argv[1])
    if model and _has_no_end(**model):
        sys.exit(
            "a run needs an end time: pass until, or set run.until in the blueprint"
        )
    try:
        app(args=sys.argv[2:], prog_name="desflow")
    except Exception as exc:
        sys.exit(f"{type(exc).__name__}: {exc}")


if __name__ == "__main__":
    main()
