"""The YAML Keys page, and its sections the skill also uses."""

import re
from typing import Dict, List, Optional, Set

from .meanings import meanings
from .schema import blueprint_schema, default_text, models_in, ref_name, type_text


def paragraphs(text: str) -> List[str]:
    """A docstring as Markdown paragraphs of one line each.

    Args:
        text: The docstring.

    Returns:
        List[str]: One line per paragraph.
    """
    return [" ".join(part.split()) for part in text.strip().split("\n\n") if part]


def _lead(text: str) -> str:
    """The first sentence of a paragraph."""
    return re.split(r"(?<=[.])\s+(?=[A-Z`])", text, maxsplit=1)[0]


def _folded(texts: List[str]) -> List[str]:
    """Paragraphs in a block that the reader opens."""
    lines = ['??? note "Exact rules"', ""]
    for text in texts:
        lines += [f"    {text}", ""]
    return lines


def yaml_keys_body(level: int = 2, kinds: bool = True) -> List[str]:
    """One section per top-level key of a blueprint, as lines of Markdown.

    A key whose entries are a model shows that model's keys in a table, and each model
    nested in it follows as a section of its own, in the order it is first used. The
    YAML Keys page and the skill's `references/blueprint-keys.md` both use these lines.

    Args:
        level: The heading level of the top-level keys.
        kinds: Whether to list the keys of each generator kind. The skill lists them;
            the YAML Keys page links to the Generators section, which has a page for
            each kind. The YAML Keys page also says what each key does, and folds the
            exact rules of a model.

    Returns:
        List[str]: The lines of Markdown.
    """
    schema = blueprint_schema()
    defs = schema["$defs"]
    top = schema["properties"]
    hashes = "#" * level
    sub = "#" * (level + 1)

    # A model that is the entry of a top-level key is shown under that key. A key that
    # takes one of several models shows each under its own name
    primary: Dict[str, str] = {}
    for key, prop in top.items():
        models = models_in(prop, defs)
        if len(models) == 1 and models[0] not in primary.values():
            primary[key] = models[0]
    anchors = {model: key for key, model in primary.items()}
    taken: Set[str] = set()
    words = meanings("yaml_key_meanings.yaml")

    def table(model: str) -> List[str]:
        required = set(defs[model].get("required", []))
        rows = ["| Key | Type | Default |", "|---|---|---|"]
        if not kinds:
            rows = ["| Key | What it does | Type | Default |", "|---|---|---|---|"]
        for name, prop in defs[model]["properties"].items():
            does = "" if kinds else f"{words.of(model, name)} | "
            rows.append(
                f"| `{name}` | {does}{type_text(prop, defs, anchors)} | "
                f"{default_text(prop, name in required)} |"
            )
        return rows

    def section(model: str, heading: Optional[str]) -> List[str]:
        """The description and table of a model, then the models nested in it."""
        taken.add(model)
        lines: List[str] = []
        if heading:
            lines += [heading, ""]
        texts = paragraphs(defs[model].get("description", ""))
        if kinds:
            for paragraph in texts:
                lines += [paragraph, ""]
            lines += table(model) + [""]
        else:
            lead = _lead(texts[0]) if texts else ""
            if heading and lead:
                lines += [lead, ""]
            lines += table(model) + [""]
            if heading and lead:
                # The first sentence stands above the table already
                texts = [texts[0][len(lead) :].strip(), *texts[1:]]
            texts = [text for text in texts if text]
            if texts:
                lines += _folded(texts)
        for prop in defs[model]["properties"].values():
            for nested in models_in(prop, defs):
                if nested not in taken and nested not in primary.values():
                    lines += section(nested, f"{sub} {nested}")
        return lines

    lines: List[str] = []
    for key, prop in top.items():
        required = key in schema.get("required", [])
        lines += [f"{hashes} {key}", ""]
        if not kinds:
            lines += [words.of("sections", key), ""]
        # A key that is one model needs no link to the table that follows
        kind = "mapping" if ref_name(prop) else type_text(prop, defs, anchors)
        lines.append(f"Type: {kind}. " + ("Required." if required else "Optional."))
        lines.append("")
        if key in primary:
            lines += section(primary[key], None)
        else:
            for nested in models_in(prop, defs):
                if nested not in taken:
                    lines += section(nested, f"{sub} {nested}")
    # The generators are reached through `Value`, which the schema writes as a
    # condition on `gen`, so no key above links them
    generators = [
        name
        for name, node in defs.items()
        if name not in taken and "gen" in node.get("properties", {})
    ]
    if generators:
        follow = " The keys of each kind follow." if kinds else ""
        lines += [
            f"{hashes} Generators",
            "",
            "A value place takes a constant or a generator: a mapping with a `gen` key "
            f"that names its kind.{follow} `null_rate`, `unique`, "
            "`omit_rate` and `omit_when` go on any kind.",
            "",
        ]
        if kinds:
            for name in generators:
                lines += section(name, f"{sub} {name}")
        else:
            lines += [
                "The [Generators](../generators/index.md) section has a page for each "
                "kind, with its keys, an example and its JSON Schema.",
                "",
            ]
    return lines


def yaml_keys_page() -> str:
    """The YAML Keys reference page, as Markdown."""
    lines = [
        "# YAML Keys",
        "",
        "Every key that a blueprint file takes, and what it does. The page is generated "
        "from the JSON Schema that ships with desflow. [YAML Blueprints](../user-guide/writing-a-model/blueprints.md) explains how a "
        "file is read. "
        "[Set Up Your Editor](../how-to/tools/set-up-your-editor.md) shows how to have "
        "your editor complete and check these keys as you type.",
        "",
        "Each section below is a top-level key. A table lists the keys that an entry "
        "of it takes, and a section follows for each entry nested in it. **Exact rules** "
        "opens the details, such as which keys cannot stand together.",
        "",
        "Where a "
        "value is a number, a whole number, `true` or `false`, or one of a fixed "
        "set of names, a `${VAR}` or `${VAR:-default}` reference is also "
        "accepted, and a number can also be written in quotes, such as `'1000'`. "
        "A duration such as `5 min` is accepted where the type says Duration.",
        "",
        "A key typed `Value` takes a constant or a generator, and `Generator` is the "
        "generator part of a type: a mapping with a `gen` key that names its kind, "
        "such as `{gen: integer, bounds: [1, 6]}`. "
        "[What a Generator Is](../generators/index.md#what-a-generator-is) explains "
        "both.",
        "",
    ]
    return "\n".join(lines + yaml_keys_body(2, kinds=False)).rstrip("\n") + "\n"
