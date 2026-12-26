"""The OpenEnv example has packages of its own, so its source is compared with the server."""

import ast
import json
from pathlib import Path

import pytest
import yaml

pytest.importorskip("mcp.client", exc_type=ImportError)

EXAMPLE = Path(__file__).parents[3] / "examples/openenv"


def _tools(source: str, decorated: bool) -> dict[str, list[str]]:
    """The tools of a file and the names of their arguments."""
    return {
        node.name: [
            one.arg for one in node.args.args if one.arg not in ("self", "context")
        ]
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef)
        and not node.name.startswith("_")
        and (node.decorator_list or not decorated)
    }


def test_the_example_has_the_tools_of_an_evaluation():
    from desflow.server.mcp import evaluation_tools

    ours = _tools(Path(evaluation_tools.__file__).read_text("utf-8"), False)
    theirs = _tools((EXAMPLE / "environment.py").read_text("utf-8"), True)
    assert len(theirs) == 9
    assert set(theirs) == set(ours) & set(theirs)
    unknown = {name: set(args) - set(ours[name]) for name, args in theirs.items()}
    assert not any(unknown.values()), unknown


def test_the_plan_of_the_validation_calls_its_tools():
    settings = yaml.safe_load((EXAMPLE / "openenv.yaml").read_text("utf-8"))
    plan = json.loads(
        (EXAMPLE / settings["validation"]["execution"]["probe_path"]).read_text("utf-8")
    )
    theirs = _tools((EXAMPLE / "environment.py").read_text("utf-8"), True)
    for action in plan["actions"]:
        assert set(action["arguments"]) <= set(theirs[action["tool_name"]])
    assert plan["actions"][-1]["tool_name"] == "submit_answer"
