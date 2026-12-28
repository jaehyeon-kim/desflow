"""Generate the Reference pages that the code already knows.

mkdocs-gen-files runs this file during every docs build (the `gen-files` plugin in
mkdocs.yml), so the pages are built from the code and cannot disagree with it. The
functions return Markdown, so tests/docs/test_gen_pages.py checks them without a
build. They are in `scripts/reference_pages/`, one module for each page or group of
pages:

- Distributions: every family in `desflow.models.distributions.DISTRIBUTIONS`, with its
  parameters, rules and registry paths, and the mean, variance and value with no
  random generator of one example, computed by the family's own functions.
- Statistics: every name each level publishes, found by running the statistics on a
  model with one resource, store, container, task and flow.
- YAML Keys: every key a blueprint takes, from the JSON Schema that ships with desflow
  (`desflow schema`), which is also published as `schema/blueprint.schema.json`.
- SimPy Compatibility: every SimPy feature in `tests/conformance/simpy_constructs.yaml`,
  with its form in each API from `tests/conformance/register.yaml`, its conformance
  tests, its page and its gaps.
- Generators: an overview page and one page for each `gen` kind of the JSON Schema,
  with its keys, its example in YAML, Builder and Low-level, and its JSON Schema.
- CLI: one page per command and sub-command of `desflow`, each its help as Click
  prints it, and an index page for `desflow` itself.
- Server REST API: every route of the server, from the OpenAPI document of its code, which
  is also published as `server/openapi.json` and shown on the page in Swagger UI.
"""

import sys
from pathlib import Path

# The page modules are a package beside this file; mkdocs-gen-files and the tests run
# this file by its path
sys.path.insert(0, str(Path(__file__).resolve().parent))
# `mkdocs serve` runs this file again in the same process on each rebuild, and Python
# keeps a module it has imported, so the page modules are dropped first: an edited
# module is then read again and the page shows the edit
for _name in [m for m in sys.modules if m.split(".")[0] == "reference_pages"]:
    del sys.modules[_name]

from reference_pages.cli import cli_overview, cli_pages, commands  # noqa: E402
from reference_pages.compatibility import (  # noqa: E402
    PYTHON_FORMS,
    compatibility_page,
    constructs,
    register,
    simpy_version,
)
from reference_pages.compatibility_groups import GROUPS  # noqa: E402
from reference_pages.distributions import (  # noqa: E402
    EXAMPLES,
    distribution_sections,
    distributions_page,
)
from reference_pages.generators import (  # noqa: E402
    generator_pages,
    record_outputs,
)
from reference_pages.server_api import openapi_text, server_api_page  # noqa: E402
from reference_pages.statistics import statistic_names, statistics_page  # noqa: E402
from reference_pages.yaml_keys import (  # noqa: E402
    paragraphs,
    connector_keys,
    yaml_keys_body,
    yaml_keys_page,
)

# What the tests and scripts/gen_skill.py read from this file
__all__ = [
    "EXAMPLES",
    "GROUPS",
    "PYTHON_FORMS",
    "cli_overview",
    "cli_pages",
    "commands",
    "compatibility_page",
    "constructs",
    "distribution_sections",
    "distributions_page",
    "generator_pages",
    "openapi_text",
    "paragraphs",
    "register",
    "server_api_page",
    "simpy_version",
    "statistic_names",
    "statistics_page",
    "write",
    "connector_keys",
    "yaml_keys_body",
    "yaml_keys_page",
]


def write() -> None:
    """Writes the generated pages into the docs build."""
    import mkdocs_gen_files

    from desflow.blueprint.schema import schema_text

    for path, page in (
        ("reference/distributions.md", distributions_page()),
        ("reference/statistics.md", statistics_page()),
        ("reference/yaml-keys.md", yaml_keys_page()),
        ("reference/simpy/simpy-compatibility.md", compatibility_page()),
        ("server/api.md", server_api_page()),
        *cli_pages().items(),
        *generator_pages().items(),
    ):
        with mkdocs_gen_files.open(path, "w") as file:
            file.write(page)
        mkdocs_gen_files.set_edit_path(path, "scripts/gen_pages.py")
    # The schema file as the package holds it, so the URL a modeline names serves the
    # same text as `desflow schema`
    with mkdocs_gen_files.open("schema/blueprint.schema.json", "w") as file:
        file.write(schema_text())
    with mkdocs_gen_files.open("server/openapi.json", "w") as file:
        file.write(openapi_text())


# mkdocs-gen-files runs this file with runpy, under this name
if __name__ == "<run_path>":
    write()
elif __name__ == "__main__":
    # `python scripts/gen_pages.py` rewrites the records that the Generators pages show,
    # from a run of each kind's YAML example
    for changed in record_outputs():
        print(f"rewrote examples/generators/{changed}_output.txt")
