"""What the feature coverage tests read: the features, from the code, and the text of
the pages, the skill and the README they check.

The features are read from the code, so a new one fails the tests until its docs
exist:

- commands and their options, from the Typer app;
- the public API, from `desflow.__all__`;
- blueprint keys, each with the model that declares it, from the blueprint JSON
  Schema (blueprint_keys.py reads them);
- connectors, from the blueprint's connector registry, with the egress connectors
  that only Python can use (`PYTHON_ONLY_EGRESS`);
- extras, from `pyproject.toml`;
- distribution families, from `DISTRIBUTIONS`.

A tested example is one of these, on a page of `PAGES` below, such as
Blueprint Rules or Expressions
(test_feature_coverage_api.py checks a type the reader only receives through
`_RECEIVED`):

- a code block labelled with a file under `docs/snippets/` or `examples/`, which
  test_docs_match_examples.py keeps equal to the file and the snippet and example
  tests run; a blueprint key counts only where its block sets it on its model;
- for a command and its options, a command line on the Command Line page, which
  test_docs_command_line.py runs.

The reference of a command, a blueprint key and a distribution family is generated
from the code by scripts/gen_pages.py, so the tests check the generated text. The
skill is checked in the files scripts/gen_skill.py writes.
"""

import functools
import importlib.util
import re
import tomllib
from pathlib import Path

import desflow

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
SKILL = ROOT / "skills" / "desflow"
README = (ROOT / "README.md").read_text(encoding="utf-8")
# The pages with examples: every section but Generators, Command Line and About
PAGES = sorted(
    page
    for folder in (
        "learn",
        "build-a-model",
        "run-a-study",
        "generate-and-send-data",
        "run-live",
        "test-your-systems",
        "examples",
        "integrations",
        "server",
        "ai",
        "reference/simpy",
    )
    for page in (DOCS / folder).rglob("*.md")
) + [
    DOCS / "reference" / "blueprint-rules.md",
    DOCS / "reference" / "expressions.md",
    DOCS / "reference" / "python-rules.md",
]
LABELLED = re.compile(
    r'^( *)```(\w+) title="(?:docs/snippets|examples)/[^"]*"[^\n]*\n(.*?)\n\1```$',
    re.S | re.M,
)


SKILL_TEXT = "\n".join(
    path.read_text(encoding="utf-8") for path in sorted(SKILL.rglob("*.md"))
)


def gen_pages():
    spec = importlib.util.spec_from_file_location(
        "gen_pages", ROOT / "scripts" / "gen_pages.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# The text of every page. The Generators pages are written at the build, so their text
# comes from the generator
PAGE_TEXTS = [page.read_text(encoding="utf-8") for page in PAGES]
PAGE_TEXTS += gen_pages().generator_pages().values()


def _labelled(*languages):
    """The code of every labelled block of these languages on the pages."""
    return "\n".join(
        code
        for text in PAGE_TEXTS
        for _, language, code in LABELLED.findall(text)
        if language in languages
    )


YAML_CODE = _labelled("yaml")
PYTHON_CODE = _labelled("python")


@functools.cache
def _keys_pages():
    """YAML Keys, the Generators pages and the models only the generator kinds reach."""
    pages = gen_pages()
    from reference_pages.generators import generator_only_models, key_pages

    return (
        pages.yaml_keys_page(),
        pages.generator_pages(),
        generator_only_models(),
        key_pages,
    )


def generator_only() -> set:
    """The models whose keys are on the Generators pages and not on YAML Keys."""
    return _keys_pages()[2]


def keys_pages(model: str) -> dict:
    """The pages that must list the keys of a model, each with its text.

    A generator kind's model is on the page of its kind. A model only the kinds reach is
    on the page of every kind that reaches it. `Generator`, the keys every kind accepts,
    is on the Generators index. Every other model is on YAML Keys.

    Returns:
        dict: The page path mapped to its Markdown.
    """
    yaml_keys, generators, only, key_pages = _keys_pages()
    if model in only or model == "Generator":
        return {path: generators[path] for path in key_pages(model)}
    return {"reference/yaml-keys.md": yaml_keys}


def _commands():
    """Each command path, such as `desflow examples get`, with its option names."""
    from typer.main import get_command

    from desflow.cli import app

    def walk(command, path):
        names = sorted(
            name
            for parameter in command.params
            # The off form of a flag, such as --no-force, is the same option
            for name in parameter.opts
            if name.startswith("--") and name != "--help"
        )
        yield path, names
        for name, child in getattr(command, "commands", {}).items():
            yield from walk(child, f"{path} {name}")

    return dict(walk(get_command(app), "desflow"))


COMMANDS = _commands()


API = sorted(desflow.__all__)


def connectors():
    from desflow.blueprint.build import EGRESS_TYPES, INGRESS_TYPES, PYTHON_ONLY_EGRESS

    return (
        [("ingress", name) for name in INGRESS_TYPES]
        + [("egress", name) for name in EGRESS_TYPES]
        + [("egress", name) for name in PYTHON_ONLY_EGRESS]
    )


def python_only_class(name):
    """The class of a connector that a blueprint cannot name, or None. Its tested
    example is a labelled Python block that constructs it, not a `type:` line."""
    from desflow.blueprint.build import PYTHON_ONLY_EGRESS

    return PYTHON_ONLY_EGRESS[name][1] if name in PYTHON_ONLY_EGRESS else None


def extras():
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    return sorted(pyproject["project"]["optional-dependencies"])


def families():
    from desflow.models.distributions import DISTRIBUTIONS

    return sorted(DISTRIBUTIONS)
