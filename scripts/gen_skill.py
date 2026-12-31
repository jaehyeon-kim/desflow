"""Generate the desflow skill and the plugin that installs it, for AI coding assistants.

The skill follows the Agent Skills specification (https://agentskills.io/specification):
a folder with a `SKILL.md` and files it links to. The instructions are written by hand
in `scripts/skill/SKILL.template.md`. Every table and reference file is generated from
the code and from the functions that write the Reference pages, so the skill and the
documentation cannot disagree.

Run it after a change to the template, the blueprint models, the distributions, the
connectors or the `local` example:

    uv run --all-extras python scripts/gen_skill.py

The skill is written to two folders with the same files: `skills/desflow/`, where
`gh skill install` and a copy by hand take it from, and `plugin/skills/desflow/`, inside
the plugin folder that Claude Code, Codex and Antigravity copy on install. The script
also writes the plugin's manifests, its marketplace files and its MCP entry
(`plugin_files`).

`tests/docs/test_skill.py` and `tests/docs/test_plugin.py` fail when a committed file
differs from this output. The skill and every manifest carry the desflow version from
`pyproject.toml` and no date, so a release changes only the lines that hold the version.
"""

import importlib.util
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Dict, List

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "skills" / "desflow"
# Each tool copies only the plugin folder on install, and Antigravity refuses a symlink
# that points outside it, so the plugin holds its own copy of the skill
PLUGIN = ROOT / "plugin"
SKILL_FOLDERS = (SKILL, PLUGIN / "skills" / "desflow")
TEMPLATE = ROOT / "scripts" / "skill" / "SKILL.template.md"
# Files written by hand under scripts/skill/ and copied into the skill as they are.
# scripts/skill/evals/ is the skill's evaluation, which the skill does not ship
COPIED = (
    "references/testing.md",
    "references/simpy.md",
    "references/event-logs.md",
    "references/server.md",
    "references/live-data.md",
    "references/large-runs.md",
    "scripts/check_model.py",
)


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gen_pages = _load("gen_pages")

# One line for each top-level key of a blueprint. `sections()` fails when a key of the
# schema is missing here, or one here is not in the schema.
SECTIONS: Dict[str, str] = {
    "simulation": "Required. The simulation id, pacing factor, random seed, time zone, warm-up and clock.",
    "resources": "Named resources with a capacity, a queue order, preemption and breakdowns.",
    "containers": "Named containers that hold a continuous amount.",
    "stores": "Named stores that hold items.",
    "services": "Named distributions that give how long a task step takes.",
    "arrivals": "When entities arrive: a distribution, recorded rows or a stream of messages, and the task each one starts.",
    "variables": "Values that expressions and tasks read and that a run can change.",
    "signals": "Named events that tasks fire and wait for.",
    "tasks": "What an entity does: wait, request a resource, take or put an amount, pass the time, then go to the next task.",
    "decisions": "Programs that a task asks what to do: a Python function, a program over Kafka, or an earlier run's records.",
    "telemetry": "Custom readings published at a fixed interval.",
    "processes": "Python functions that run beside the tasks, named with `!python`.",
    "start_state": "The entities that are in the model when the run starts, waiting or in service.",
    "scenario": "Changes to a parameter at set times in the run, and records of what was true then.",
    "incidents": "Faults that come at random, last for a drawn time and end.",
    "ingress": "Where parameter changes and arrivals come in from: Local, File, Kafka, Postgres or Redis.",
    "egress": "Where records go out to: Console, Kafka, Parquet, Jsonl, Iceberg, Postgres, Redis, Http or Otlp.",
    "batching": "How records are grouped before they are sent.",
    "stats": "Which built-in statistics are published, and how often.",
    "run": "How long the run lasts, whether to drain at the end, and functions to call before it starts.",
    "tests": "Named checks that `desflow test` runs: a seed, a run length and the measures expected.",
    "pattern": "What an AI agent on the server reads about the model and may change in it.",
    "evaluation": "A test of an AI agent on the server: the task and the hidden faults.",
}


def version() -> str:
    """The desflow version in `pyproject.toml`."""
    with (ROOT / "pyproject.toml").open("rb") as file:
        return str(tomllib.load(file)["project"]["version"])


def sections() -> str:
    """The table of blueprint sections, one row for each top-level key."""
    from desflow.blueprint.schema import schema_text

    keys = list(json.loads(schema_text())["properties"])
    assert set(keys) == set(SECTIONS), (
        f"SECTIONS in scripts/gen_skill.py differs from the schema: missing "
        f"{sorted(set(keys) - set(SECTIONS))}, unknown {sorted(set(SECTIONS) - set(keys))}"
    )
    rows = ["| Section | What it holds |", "|---|---|"]
    rows += [f"| `{key}` | {SECTIONS[key]} |" for key in keys]
    return "\n".join(rows)


def template() -> str:
    """`SKILL.md`: the template with the version and the generated tables."""
    text = TEMPLATE.read_text(encoding="utf-8")
    text = text.replace("{{version}}", version())
    # Links are written `](skill:references/...)` in the template, which sits in another
    # folder than the skill. Each becomes a path from `${CLAUDE_SKILL_DIR}`, which Claude
    # Code replaces with the skill's folder, because an agent that read a relative path
    # from its working folder found no file.
    text = text.replace("](skill:", "](${CLAUDE_SKILL_DIR}/")
    return text.replace("<!-- gen:sections -->", sections())


def _slug(heading: str) -> str:
    """The anchor a Markdown viewer gives a heading, as GitHub makes it."""
    text = heading.replace("`", "").strip().lower()
    return re.sub(r"[^a-z0-9 _-]", "", text).replace(" ", "-")


def contents(text: str) -> str:
    """A page with a list of its `##` headings after its first paragraph, as the
    Agent Skills best practices ask of a reference over 100 lines."""
    headings = []
    fenced = False
    for line in text.splitlines():
        # A line of a code block that starts with "## " is not a heading
        fenced = fenced != line.startswith("```")
        if not fenced and line.startswith("## "):
            headings.append(line[3:])
    title, first, rest = text.split("\n\n", 2)
    items = "\n".join(f"- [{heading}](#{_slug(heading)})" for heading in headings)
    return f"{title}\n\n{first}\n\n{items}\n\n{rest}"


def blueprint_keys() -> str:
    """`references/blueprint-keys.md`: the body of the YAML Keys page."""
    lines = [
        "# Blueprint keys",
        "",
        "Every key a desflow blueprint takes, from the JSON Schema in "
        "[../assets/blueprint.schema.json](../assets/blueprint.schema.json). Where a "
        "value is a number, a whole number, `true` or `false`, or one of a fixed set "
        "of names, a `${VAR}` or `${VAR:-default}` reference is also accepted, and "
        "a number can also be written in quotes, such as `'1000'`. A Duration is a "
        "number and a unit such as `5 min`.",
        "",
    ]
    return contents("\n".join(lines + gen_pages.yaml_keys_body(2)).rstrip("\n") + "\n")


def distributions() -> str:
    """`references/distributions.md`: every family, with its rules and an example."""
    from desflow.models.distributions import TIME_LIST_PARAMETERS, TIME_PARAMETERS

    times = ", ".join(f"`{p}`" for p in TIME_PARAMETERS + TIME_LIST_PARAMETERS)
    lines = [
        "# Distributions",
        "",
        "Every distribution family a `services` entry or an arrival can draw from. "
        f"In a blueprint, a time-valued parameter ({times}) also takes a duration such "
        "as `5 min`. `rate` is a number per second. The Builder takes the same "
        "durations. The Low-level `DistributionConfig` takes seconds only.",
        "",
    ]
    return "\n".join(lines + gen_pages.distribution_sections()) + "\n"


def connectors() -> str:
    """`references/connectors.md`: each short name, its class and its extra.

    The serializer table is written here by hand, because the registry and the extra
    of each class are not in the code; `test_skill.py` checks that it names every
    Confluent and Glue serializer of `desflow.connectors.egress.kafka` and every
    Confluent and Glue deserializer of `desflow.connectors.ingress.kafka`.
    """
    from desflow.blueprint.build import (
        EGRESS_TYPES,
        INGRESS_TYPES,
        PYTHON_ONLY_EGRESS,
    )

    lines = [
        "# Connectors",
        "",
        "The short names a connector `type` takes in `ingress` and `egress`. A name is "
        "written with its capital letter. `type` also takes a `!python` reference to "
        "your own class. A connector that needs an extra is installed with "
        '`pip install "desflow[<extra>]"`.',
    ]
    for title, table in (("Ingress", INGRESS_TYPES), ("Egress", EGRESS_TYPES)):
        lines += [
            "",
            f"## {title}",
            "",
            "| Short name | Class | Extra |",
            "|---|---|---|",
        ]
        for name, (module, cls, extra) in table.items():
            lines.append(
                f"| `{name}` | `{module}.{cls}` | {f'`{extra}`' if extra else 'none'} |"
            )
    lines += [
        "",
        "## Decisions",
        "",
        "What answers a task's `decide`, as a `type` under `decisions`. These names are "
        "written in small letters.",
        "",
        "| `type` | Class | Extra |",
        "|---|---|---|",
        "| `python` | `desflow.connectors.decisions.python.PythonDecisions` | none |",
        "| `kafka` | `desflow.connectors.decisions.kafka.KafkaDecisions` | `kafka` |",
        "| `log` | `desflow.core.decisions.DecisionLog` | none |",
        "",
        "## Python Only",
        "",
        "A blueprint that names one of these egress connectors is refused, because "
        "`desflow run` has no program to hand its records to. Load the blueprint with "
        "`SimulationContext.from_yaml()`, then add the connector with `add_egress()`.",
        "",
        "| Short name | Class | Extra |",
        "|---|---|---|",
    ]
    for name, (module, cls, extra) in PYTHON_ONLY_EGRESS.items():
        lines.append(f"| `{name}` | `{module}.{cls}` | `{extra}` |")
    from desflow.connectors.egress.storage import _FILESYSTEM_TYPES

    lines += [
        "",
        "## Storage",
        "",
        "A `Parquet` or `Jsonl` egress writes through a `filesystem` mapping. Its `type` "
        "is one of the PyArrow classes below, and its other keys are the arguments of "
        "that class.",
        "",
        "| `filesystem` type | PyArrow class |",
        "|---|---|",
    ]
    lines += [f"| `{kind}` | `{cls}` |" for kind, cls in _FILESYSTEM_TYPES.items()]
    lines += [
        "",
        "An `Iceberg` egress writes through a `catalog` mapping of PyIceberg properties. "
        "Its `type` is `rest` for an Iceberg REST catalog, `sql` for a SQL catalog on "
        "SQLite or PostgreSQL, or `glue` for AWS Glue, and the `iceberg` extra installs "
        "all three.",
    ]
    lines += [
        "",
        "## Serializers and Deserializers",
        "",
        "The serializer of a `KafkaEgress` topic and the deserializer of a `KafkaIngress` "
        "topic, given in Python. Each needs its own extra.",
        "",
        "| Format | Schema registry | Extra | Serializer | Deserializer |",
        "|---|---|---|---|---|",
    ]
    for fmt, registry, extra, stem in (
        ("Avro", "Confluent Schema Registry", "confluent", "ConfluentAvro"),
        ("Avro", "AWS Glue Schema Registry", "glue", "GlueAvro"),
        (
            "JSON Schema",
            "Confluent Schema Registry",
            "confluent",
            "ConfluentJsonSchema",
        ),
        ("JSON Schema", "AWS Glue Schema Registry", "glue", "GlueJsonSchema"),
        ("Protobuf", "Confluent Schema Registry", "confluent", "ConfluentProtobuf"),
        ("Protobuf", "AWS Glue Schema Registry", "glue", "GlueProtobuf"),
    ):
        lines.append(
            f"| {fmt} | {registry} | `{extra}` "
            f"| `desflow.connectors.egress.kafka.{stem}Serializer` "
            f"| `desflow.connectors.ingress.kafka.{stem}Deserializer` |"
        )
    lines += [
        "",
        "The Confluent classes take `auth`, `verify`, `cert`, `timeout`, `headers`, "
        "`proxy` and `max_retries` for a secured registry. Each step of a request to "
        "the registry times out after 10 seconds by default; `timeout=None` waits "
        "without a limit.",
        "",
        "The JSON Schema serializers take the schema as the JSON string `schema_str`. "
        "The Protobuf classes take `message_type`, the class that `protoc` generated. "
        "`GlueProtobufSerializer` also takes `schema_str`, the text of the `.proto` "
        "file. A deserializer returns a 64 bit integer field of a Protobuf message as "
        "a string.",
    ]
    return "\n".join(lines) + "\n"


def cli() -> str:
    """`references/cli.md`: the help of every command, as the CLI pages show it."""
    from typer.main import get_command

    from desflow.cli import app

    lines = [
        "# Commands",
        "",
        "The help of every `desflow` command, generated from the command's code.",
    ]
    for path, text in gen_pages.commands(get_command(app), "desflow"):
        lines += ["", f"## `{path}`", "", "```text", text.rstrip("\n"), "```"]
    return contents("\n".join(lines) + "\n")


def extras() -> Dict[str, str]:
    """The extra each name `from desflow import` gives needs, or "" for none.

    A connector's extra comes from the connector tables, the Python-only one
    included. The Kafka admin connector and the Kafka decisions are no connector types,
    and import the same client as the Kafka connectors.
    """
    import desflow
    from desflow.blueprint.build import EGRESS_TYPES, INGRESS_TYPES, PYTHON_ONLY_EGRESS

    found = {
        cls: extra
        for table in (EGRESS_TYPES, INGRESS_TYPES, PYTHON_ONLY_EGRESS)
        for _module, cls, extra in table.values()
    }
    found["KafkaAdminConnector"] = found["KafkaDecisions"] = found["KafkaEgress"]
    return {name: found.get(name, "") for name in desflow.__all__}


def without_extras() -> List[str]:
    """The names with an extra that `from desflow import` gives with no connector
    extra installed. desflow is imported in a new process with the packages of
    those extras, as `pyproject.toml` lists them, hidden.
    """
    needed = extras()
    optional = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "project"
    ]["optional-dependencies"]
    hidden = set()
    for extra in sorted(set(needed.values()) - {""}):
        for requirement in optional[extra]:
            name = re.split(r"[\[<>=!~ ;]", requirement, maxsplit=1)[0]
            if name != "desflow":
                hidden.add(name.replace("-", "_"))
    code = (
        "import json, sys\n"
        f"for name in {sorted(hidden)!r}:\n"
        "    sys.modules[name] = None\n"
        "import desflow\n"
        "print(json.dumps(desflow.__all__))"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    present = set(json.loads(done.stdout))
    found = []
    for name, extra in sorted(needed.items()):
        if extra and name in present:
            found.append(name)
    return found


def _summary(value: object) -> str:
    """The first paragraph of a docstring, on one line, for a table cell."""
    doc = (getattr(value, "__doc__", None) or "").strip().split("\n\n")[0]
    return " ".join(doc.split()).replace("|", "\\|")


def api() -> str:
    """`references/api.md`: every name `desflow` and `desflow.values` export, with
    its summary, and for `desflow` the extra it needs.

    `from desflow import` gives a name that needs an extra only when the extra is
    installed. This runs with every extra installed, so the page lists them all.
    The names of `desflow.values` are those the public API snapshot lists.
    """
    import desflow
    import desflow.values

    needed = extras()
    always = without_extras()
    names = ", ".join(f"`{name}`" for name in always[:-1]) + f" and `{always[-1]}`"
    lines = [
        "# Python API",
        "",
        "Every name `from desflow import ...` gives, with the extra it needs and the "
        "first line of its docstring. A name with an extra is there only when the "
        f'extra is installed, with `pip install "desflow[<extra>]"`, except {names}: '
        "they are always there, and building one without its extra raises an "
        "`ImportError` that names the extra. "
        "https://jaehyeon.me/desflow/latest/reference/api/ has each one in full.",
        "",
        "| Name | Extra | What it is |",
        "|---|---|---|",
    ]
    for name in sorted(desflow.__all__):
        extra = f"`{needed[name]}`" if needed[name] else "none"
        lines.append(f"| `{name}` | {extra} | {_summary(getattr(desflow, name))} |")
    snapshot = (ROOT / "tests" / "unit" / "public_api.txt").read_text(encoding="utf-8")
    values = sorted(
        set(re.findall(r"^desflow\.values\.(\w+)(?:\(| = |:)", snapshot, flags=re.M))
    )
    lines += [
        "",
        "## Values",
        "",
        "`from desflow.values import ...` gives these. A Builder task whose payload "
        "holds generators, such as `{gen: var, name: n}`, returns a `Template`.",
        "",
        "| Name | What it is |",
        "|---|---|",
    ]
    lines += [
        f"| `{name}` | {_summary(getattr(desflow.values, name))} |" for name in values
    ]
    return "\n".join(lines) + "\n"


def apis() -> str:
    """`references/apis.md`: the `local` example in the three ways to write it."""
    from desflow.examples import EXAMPLES

    example = EXAMPLES["local"]
    lines = [
        "# One model in three ways",
        "",
        "The `local` example is a shop that packs orders. The three files give the same "
        "records. Download them with `desflow examples get local`.",
    ]
    for api, label, language in (
        ("yaml", "YAML blueprint", "yaml"),
        ("builder", "Builder API", "python"),
        ("low-level", "Low-level API", "python"),
    ):
        path = example.files[api][0]
        source = (ROOT / "examples" / path).read_text(encoding="utf-8").rstrip("\n")
        lines += [
            "",
            f"## {label}",
            "",
            f"`examples/{path}`",
            "",
            f"```{language}",
            source,
            "```",
        ]
    return contents("\n".join(lines) + "\n")


def files() -> Dict[str, str]:
    """Every file of the skill, by its path inside the skill's folder."""
    from desflow.blueprint.schema import schema_text

    return {
        "SKILL.md": template(),
        "references/blueprint-keys.md": blueprint_keys(),
        "references/distributions.md": distributions(),
        "references/connectors.md": connectors(),
        "references/apis.md": apis(),
        "references/cli.md": cli(),
        "references/api.md": api(),
        "assets/blueprint.schema.json": schema_text(),
        **{
            name: (ROOT / "scripts" / "skill" / name).read_text(encoding="utf-8")
            for name in COPIED
        },
    }


PLUGIN_NAME = "desflow"
PLUGIN_DESCRIPTION = (
    "Adds the desflow agent skill and an MCP server with the tools that write nothing. "
    "Both need desflow installed: uv tool install 'desflow[mcp]>={version}'."
)
PLUGIN_REPOSITORY = "https://github.com/jaehyeon-kim/desflow"
PLUGIN_AUTHOR = "Jaehyeon Kim"
# The logo's path from the plugin folder. Antigravity leaves out a path with a part
# that starts with a dot; Claude Code's docs and Codex give the `./` in front
PLUGIN_LOGO = "./assets/logo.png"
# The one MCP server entry. It has no --allow-changes, so the tools that run a model or
# write files are not served. Claude Code and Codex read it inline from their
# plugin.json, and Antigravity from mcp_config.json at the plugin root. A root
# .mcp.json would also be the repository's own project MCP file, which every Claude
# Code session in desflow would load.
PLUGIN_MCP = {"mcpServers": {"desflow": {"command": "desflow", "args": ["mcp"]}}}


def plugin_files(release: str = "") -> Dict[str, str]:
    """
    Render the plugin manifests, marketplace files and MCP entry for Claude Code,
    Codex and Antigravity.

    The manifests and the MCP entry sit in `plugin/`, the folder each tool copies on
    install. The marketplace files sit at the repository root, where `marketplace add`
    reads them, and point at `plugin/`.

    Args:
        release (str): The version to write. Defaults to the one in `pyproject.toml`.

    Returns:
        Dict[str, str]: Each file's path from the repository root and its content.
    """
    release = release or version()
    described = PLUGIN_DESCRIPTION.format(version=release)
    base: Dict[str, object] = {
        "name": PLUGIN_NAME,
        "version": release,
        "description": described,
        "author": {"name": PLUGIN_AUTHOR},
        "homepage": PLUGIN_REPOSITORY,
        "repository": PLUGIN_REPOSITORY,
        "license": "MIT",
        "keywords": ["simulation", "simpy", "discrete-event", "mcp", "skill"],
    }
    # A marketplace entry with its own version would differ from the manifest's, which
    # Claude Code's validate reports as a mismatch
    entry = {"name": PLUGIN_NAME, "source": "./plugin"}
    documents: Dict[str, object] = {
        "plugin/.claude-plugin/plugin.json": {
            **base,
            "icon": PLUGIN_LOGO,
            **PLUGIN_MCP,
        },
        "plugin/.codex-plugin/plugin.json": {
            **base,
            **PLUGIN_MCP,
            "interface": {
                "displayName": PLUGIN_NAME,
                "shortDescription": "Write, check and run SimPy simulation models",
                "category": "Coding",
                "logo": PLUGIN_LOGO,
            },
        },
        "plugin/.antigravity-plugin/plugin.json": {
            "name": PLUGIN_NAME,
            "version": release,
            "description": described,
            "logo": PLUGIN_LOGO.removeprefix("./"),
        },
        "plugin/mcp_config.json": PLUGIN_MCP,
        ".claude-plugin/marketplace.json": {
            "name": PLUGIN_NAME,
            "description": described,
            "owner": {"name": PLUGIN_AUTHOR},
            "plugins": [{**entry, "description": described}],
        },
        ".agents/plugins/marketplace.json": {"name": PLUGIN_NAME, "plugins": [entry]},
    }
    return {
        path: json.dumps(document, indent=2) + "\n"
        for path, document in documents.items()
    }


def main() -> None:
    """Writes the skill to both folders, removing files it no longer generates, and
    the plugin's files."""
    wanted = files()
    for folder in SKILL_FOLDERS:
        for path in sorted(folder.rglob("*")) if folder.exists() else []:
            if path.is_file() and path.relative_to(folder).as_posix() not in wanted:
                path.unlink()
        for name, text in wanted.items():
            target = folder / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        print(f"Wrote {len(wanted)} files to {folder.relative_to(ROOT)}")
    plugin = plugin_files()
    for name, text in plugin.items():
        target = ROOT / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    print(f"Wrote {len(plugin)} plugin files")


if __name__ == "__main__":
    main()
