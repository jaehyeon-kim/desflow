"""The Generators section: an overview page and one page for each `gen` kind.

The kinds, their keys and their JSON Schema come from the blueprint JSON Schema. The
groups, the sentences that say when to use a kind and what its example shows are
written here, because the schema does not know them. Each kind has three example files
in `examples/generators/` and the records they print in `<kind>_output.txt`;
`tests/docs/test_generator_examples.py` runs the files and compares what they print
with that text.
"""

import re
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from .schema import blueprint_schema, default_text, models_in, type_text
from .yaml_keys import paragraphs

ROOT = Path(__file__).resolve().parents[2]
GENERATOR_EXAMPLES = ROOT / "examples" / "generators"
# The keys every kind accepts
MODIFIERS = ("null_rate", "unique", "omit_rate", "omit_when")


@dataclass(frozen=True)
class Group:
    """A group of kinds that give the same sort of value.

    Attributes:
        title: The group's name in the sidebar.
        use: What the group's kinds are for.
        kinds: The kinds, in the order the sidebar lists them.
    """

    title: str
    use: str
    kinds: Tuple[str, ...]


@dataclass(frozen=True)
class Kind:
    """The sentences a kind's page needs that the schema does not hold.

    Attributes:
        use: When to use the kind.
        shows: What the kind's example shows.
    """

    use: str
    shows: str


# The groups of the Generators section of the sidebar, in its order. A kind added to the
# schema joins the group whose kinds give the same sort of value.
GROUPS: Dict[str, Group] = {
    "random-numbers": Group(
        "Random Numbers",
        "Numbers and flags drawn from a range or a distribution.",
        ("integer", "uniform", "normal", "sample", "boolean"),
    ),
    "choices": Group(
        "Choices",
        "A value picked from a list you write.",
        ("one_of", "weighted", "pick"),
    ),
    "text-and-ids": Group(
        "Text and IDs",
        "Names, identifiers and text.",
        ("fake", "uuid", "sequence", "format", "lower", "upper"),
    ),
    "time": Group(
        "Time",
        "The simulation clock, and values that follow it.",
        ("now", "format_time", "wave"),
    ),
    "calculations": Group(
        "Calculations",
        "A value worked out from other values.",
        ("expr", "add", "subtract", "multiply", "divide", "min", "max"),
    ),
    "conditions": Group(
        "Conditions",
        "A value that depends on a condition or a case.",
        ("when", "switch"),
    ),
    "structure": Group(
        "Structure",
        "Mappings and lists: built from other generators, or kept as written.",
        ("object", "repeat", "literal"),
    ),
    "model-state": Group(
        "Model State",
        "Values the model already holds: the entity, the task's vars and the registry.",
        ("attr", "var", "param", "entity"),
    ),
    "related-records": Group(
        "Related Records",
        "Values from the records that other tasks or earlier orders published.",
        ("lookup", "previous", "upstream", "aggregate"),
    ),
    "files-and-python": Group(
        "Files and Python",
        "A value from a file of yours, or from your own Python function.",
        ("row", "call"),
    ),
}

KINDS: Dict[str, Kind] = {
    "integer": Kind(
        "A count or a quantity in which every whole number in the range is as likely as any other.",
        "`quantity` is a whole number from 1 to 50, and 1 and 50 are both possible.",
    ),
    "uniform": Kind(
        "A price or a size in which every value in the range is as likely as any other.",
        "`price` is a number from 1 up to, but not including, 10, rounded to 2 decimals.",
    ),
    "normal": Kind(
        "A measurement that clusters around a mean, such as a weight.",
        "`weight_g` has a mean of 500 and a standard deviation of 20, rounded to 1 decimal.",
    ),
    "sample": Kind(
        "A duration or a size whose shape you know, such as exponential gaps, or one that "
        "follows the live distribution of a service.",
        "`wait_s` is a draw from an exponential distribution with a rate of 0.5, so its "
        "mean is 2 seconds, rounded to 2 decimals. `distance_km` is a draw from a normal "
        "distribution that `clip` keeps between 1 and 30.",
    ),
    "boolean": Kind(
        "A flag that is true for a share of the orders, such as a gift.",
        "`gift` is true for about half of the orders.",
    ),
    "one_of": Kind(
        "One value out of a list, each equally likely, such as a colour.",
        "`colour` is red, green or blue, each with a chance of one in three.",
    ),
    "weighted": Kind(
        "One value out of a list in which some values are more likely, such as a region.",
        "`region` is north with weight 3, south with weight 1 or east with weight 2, so "
        "north has a chance of one in two.",
    ),
    "pick": Kind(
        "Several different values out of a list, such as optional extras.",
        "`extras` is a list of 2 different extras out of 4, in the order drawn.",
    ),
    "fake": Kind(
        "Names, addresses and other realistic text, when invented values are enough.",
        "`customer` is a made-up person's name.",
    ),
    "uuid": Kind(
        "A unique identifier, such as an order id.",
        "`order_id` is a version 4 UUID, and the same seed gives the same UUIDs.",
    ),
    "sequence": Kind(
        "An order number or a label that counts up.",
        "`order_id` counts up from 1000 and is written as `ord-1000`, `ord-1001` and so on.",
    ),
    "format": Kind(
        "Text built from parts, such as a label made of a region and a number.",
        "`label` joins a region and a number, each from its own generator, with a dash.",
    ),
    "lower": Kind(
        "Text that must be in lower case, whatever case it was drawn in, such as an email address.",
        "`code` is a code from a list, written in lower case.",
    ),
    "upper": Kind(
        "Text that must be in upper case, whatever case it was drawn in, such as a country code.",
        "`code` is a code from a list, written in upper case.",
    ),
    "now": Kind(
        "A time field of a record, with an offset when it is dated before or after the clock.",
        "`placed_at` is the time of the order, and `due_at` is one hour later.",
    ),
    "format_time": Kind(
        "A time in the form another system expects, such as epoch milliseconds or a local time zone.",
        "`day` is the time of the order as year, month, day, hour and minute. `epoch_s` "
        "is the same time as seconds since 1 January 1970.",
    ),
    "add": Kind(
        "A total, or a time that falls some seconds after another time.",
        "`total` is 10 plus a whole number from 1 to 5.",
    ),
    "subtract": Kind(
        "A difference, or a time that falls some seconds before another time.",
        "`left` is 100 less a whole number from 1 to 20.",
    ),
    "multiply": Kind(
        "A cost, such as a quantity times a price.",
        "`area` is a whole number from 1 to 9 times 2.5, rounded to 1 decimal.",
    ),
    "divide": Kind(
        "A ratio, such as a total divided by a count.",
        "`share` is a whole number from 1 to 9 divided by 4, rounded to 2 decimals.",
    ),
    "min": Kind(
        "A cap: the smaller of a drawn value and a limit.",
        "`lowest` is the smallest of two whole numbers from 1 to 9 and the number 5.",
    ),
    "max": Kind(
        "A floor: the larger of a drawn value and a minimum.",
        "`highest` is the largest of two whole numbers from 1 to 9 and the number 5.",
    ),
    "wave": Kind(
        "A value that follows the time of day or another cycle, such as demand or temperature.",
        "`demand` starts at 100 and changes by up to 20 either way in a cycle of 4 minutes, "
        "so it is highest at 60 seconds and lowest at 180 seconds.",
    ),
    "when": Kind(
        "A value that changes with one condition, such as a discount for a large order.",
        "`quantity` is a var, a whole number from 1 to 9. `size` is large when "
        "`quantity` is above 5, and small otherwise.",
    ),
    "switch": Kind(
        "One value out of several, chosen by an exact match or by a range.",
        "`band` is small below 18, medium from 18 up to, but not including, 25, and "
        "large otherwise.",
    ),
    "expr": Kind(
        "Any value that you can write as a formula: arithmetic, rounding, a choice with "
        "`if` and `else`, text or a list.",
        "`total` is the var `quantity` times a `price` of 2.5, rounded to 2 decimals.",
    ),
    "literal": Kind(
        "A value that must be kept as written, even when it looks like a generator.",
        "`template` is the mapping `{gen: not_evaluated}`, published as it is.",
    ),
    "object": Kind(
        "A nested record that is sometimes null or left out as a whole.",
        "`address` is a mapping of a city and a postcode. With `null_rate: 0.4`, about "
        "4 of 10 orders have no address (`null`).",
    ),
    "repeat": Kind(
        "The items of an order: a list in which each item is drawn on its own.",
        "`scores` is a list of 3 whole numbers from 1 to 5.",
    ),
    "attr": Kind(
        "A value the entity has carried since it started, such as a size the arrival gave it.",
        "Each order starts with a `size` attribute from its arrival, and the payload "
        "publishes it.",
    ),
    "var": Kind(
        "A value drawn once for the task and used in several places.",
        "`quantity` is drawn once for each order, so `first` and `second` are equal.",
    ),
    "param": Kind(
        "A live setting of the simulation, which a scenario step or an ingress update can "
        "change.",
        "`tax_rate` is the variable `tax_rate` of the simulation `Gen`, read when each "
        "order is published.",
    ),
    "entity": Kind(
        "A payload field that names the entity the record belongs to.",
        "`order_key` is the key of the order, such as `orders-1`.",
    ),
    "lookup": Kind(
        "A value from a record that another task already published, such as an existing "
        "customer.",
        "Three customers start at time 0. Each order picks one of them at random and "
        "publishes its `customer_id`.",
    ),
    "previous": Kind(
        "A value from the last finished record of the same task, such as the previous "
        "reading.",
        "`before` is the `reading` of the order before, and 0 for the first order.",
    ),
    "upstream": Kind(
        "A value from the record of the task that routed to this one.",
        "The task `order` routes to the task `invoice`, which publishes the amount of the "
        "order.",
    ),
    "aggregate": Kind(
        "A mean, sum, minimum, maximum or count over earlier records of another task.",
        "Three readings start at time 0. Each order publishes the mean of the last 3 "
        "levels.",
    ),
    "row": Kind(
        "A whole row of a CSV or Parquet file, such as a product from a price list.",
        "`product` is one row of `products.csv`, and `shuffle` gives every row once, in a "
        "random order.",
    ),
    "call": Kind(
        "A value that your own Python function computes.",
        "`total` is a price from 10 to 50 plus a tax of 10 per cent, added by `with_tax` "
        "in `call_helpers.py`.",
    ),
}

# The kind to take instead, where two are easily confused. A name in braces becomes a link
INSTEAD: Dict[str, str] = {
    "integer": "For a price or a weight, which has decimals, take {uniform} or {normal}.",
    "uniform": "For whole numbers, take {integer}. When values near the middle are more "
    "likely, take {normal}.",
    "normal": "It can give a number below 0. {sample} has `clip` to prevent that, and the "
    "distributions that are never negative.",
    "one_of": "When some values are more likely, take {weighted}. For several at once, "
    "take {pick}.",
    "weighted": "When all are equally likely, {one_of} is shorter.",
    "pick": "For one value, take {one_of}.",
    "now": "To write the time in another form, take {format_time}.",
    "expr": "For one step, such as a price times a quantity, {multiply} and its "
    "neighbours are enough, and they take a generator directly. For a choice between "
    "a few values, {when} and {switch} are easier to read.",
    "add": "For more than one step, {expr} is easier to read: `a + b * c`.",
    "subtract": "For more than one step, {expr} is easier to read: `a - b * c`.",
    "multiply": "For more than one step, {expr} is easier to read: `a * b + c`.",
    "divide": "For more than one step, {expr} is easier to read: `(a + b) / c`.",
    "min": "To keep a value between two limits, take `clamp` in {expr}.",
    "max": "To keep a value between two limits, take `clamp` in {expr}.",
    "when": "For more than two results, take {switch}.",
    "switch": "For one condition with two results, take {when}.",
    "attr": "For a value that only this task needs, take {var}.",
    "var": "For a value that later tasks need too, give the order an attribute and read "
    "it with {attr}.",
    "lookup": "For the record just before this one in the same task, take {previous}. "
    "For the task that this order came from, take {upstream}. For a file, take {row}.",
    "previous": "For a record of another task, take {lookup}.",
    "upstream": "For any other record of a task, take {lookup}.",
    "aggregate": "For one record and not a summary of several, take {lookup}.",
    "row": "For a record that the simulation made itself, take {lookup}.",
    "call": "Try {expr} first: it needs no Python file.",
}

_ROUND = "how many decimals to keep"
_PART = "a part of it, such as `address.city` or `lines.0`; without it, all of it"

# What each key of a kind does
KEYS: Dict[str, Dict[str, str]] = {
    "integer": {"bounds": "the smallest and the largest number; both can come"},
    "uniform": {
        "low": "the smallest value",
        "high": "the upper end, which never comes itself",
        "decimals": f"{_ROUND}; 0 gives a whole number",
    },
    "normal": {
        "mean": "the middle, where most values are",
        "std": "the spread: two in three values are within it on either side",
        "decimals": _ROUND,
    },
    "sample": {
        "dist": "the name of a distribution, such as `exponential`",
        "service": "the name of a service, to draw from its distribution as it is now",
        "rate": "how many in a second, for `exponential`",
        "mean": "the average",
        "std": "the spread",
        "low": "the lower end of the distribution",
        "value": "the number that `constant` always gives",
        "high": "the upper end of the distribution",
        "mode": "the most likely value, for `triangular`",
        "shape": "the form of the curve, such as for `gamma`",
        "scale": "how far the curve is stretched, such as for `gamma`",
        "p": "the probability, for a distribution that takes one",
        "values": "the values to draw from, for `empirical`",
        "weights": "how likely each of `values` is",
        "edges": "the ends of the bins of a histogram",
        "counts": "how many values fell into each bin",
        "clip": "`[low, high]`: a draw outside is moved to the nearer end",
        "decimals": _ROUND,
    },
    "boolean": {"p": "the chance of true, from 0 to 1"},
    "one_of": {"choices": "the list to pick from; an item can be a generator"},
    "weighted": {
        "options": "each value with its weight, such as `{north: 3, south: 1}`",
        "choices": "the same as a list, for values that are mappings or generators",
    },
    "pick": {
        "choices": "the list to pick from",
        "count": "how many to pick, all different",
    },
    "fake": {
        "method": "what to invent: `name`, `email`, `city` or any other method of Faker",
        "args": "values for the method, by position",
        "kwargs": "values for the method, by name",
        "locale": "the language and country, such as `de_DE`",
    },
    "uuid": {"version": "4 is random; 7 starts with the time, so ids sort by age"},
    "sequence": {
        "start": "the first number",
        "step": "how much to add each time",
        "loop_after": "start again after so many numbers",
        "format": 'text around the number, such as `"ord-{}"`',
    },
    "format": {
        "template": "the text, with names in braces, such as `{region}-{n}`",
        "names": "the values of these names; the vars of the task are known already",
    },
    "lower": {"value": "the text to change"},
    "upper": {"value": "the text to change"},
    "now": {"offset": "seconds or a duration to add, such as `1 h` or `-5 min`"},
    "format_time": {
        "time": "the time to write; without it, now",
        "format": "`iso`, `iso_utc`, `epoch_s`, `epoch_ms`, or a pattern such as `%Y-%m-%d`",
        "tz": "a time zone, such as `Europe/Paris`; without it, the one of the run",
    },
    "add": {
        "args": "the values to add; if the first is a time, the others are seconds",
        "decimals": _ROUND,
    },
    "subtract": {
        "args": "the first, less all others; if the first is a time, the others are "
        "seconds",
        "decimals": _ROUND,
    },
    "multiply": {"args": "the values to multiply", "decimals": _ROUND},
    "divide": {
        "args": "the first, divided by each of the others",
        "decimals": _ROUND,
    },
    "min": {"args": "the values to compare", "decimals": _ROUND},
    "max": {"args": "the values to compare", "decimals": _ROUND},
    "wave": {
        "base": "the middle, and the value at time 0",
        "amplitude": "how far it goes up and down from there",
        "period": "how long one cycle takes, such as `1 day`",
        "decimals": _ROUND,
    },
    "when": {
        "condition": "an [expression](../../build-a-model/ways-to-write-it/expressions.md), such as "
        "`quantity > 5`",
        "then": "the value if it is true",
        "else": "the value if it is not",
    },
    "switch": {
        "on": "the value to look at",
        "cases": "a result for each value, or a list of ranges",
        "default": "the result if no case fits",
    },
    "expr": {
        "expr": "the [expression](../../build-a-model/ways-to-write-it/expressions.md), which knows the "
        "vars of the task and the time `t`",
        "names": "more names for it, each with a value. A var that holds a row of a "
        "file gives one column with `{price: {gen: var, name: product, path: price}}`",
        "decimals": _ROUND,
    },
    "literal": {"value": "what to publish, exactly as written"},
    "object": {"fields": "the fields of the record, each a constant or a generator"},
    "repeat": {
        "times": "how many items; this can be drawn too",
        "value": "what to make for each item",
    },
    "attr": {"name": "the name of the attribute", "path": _PART},
    "var": {"name": "the name of the var", "path": _PART},
    "param": {
        "path": "the [path](../../run-live/"
        "change-values-live.md#find-the-path) of the setting, such as "
        "`Shop.variables.error_rate`",
        "field": "one key of it, if the setting is a mapping",
    },
    "entity": {},
    "lookup": {
        "task": "the task whose records to look in; its key `history` says how many it "
        "keeps, 1,000,000 by default",
        "path": _PART,
        "strategy": "which record: any, the oldest or the newest",
        "histogram": "make some records more likely, such as the newest",
        "latest_by": "keep only the newest record for each value of this field, such as "
        "each customer's latest address",
        "distinct": "never pick a record twice within one `repeat`",
    },
    "previous": {
        "path": _PART,
        "default": "the value for the first record, which has none before it",
    },
    "upstream": {"path": _PART},
    "aggregate": {
        "task": "the task whose records to look at; its key `history` says how many it "
        "keeps, 1,000,000 by default",
        "path": "the number to read in each record; `count` needs none",
        "last": "how many of the newest records to use",
        "function": "what to work out",
        "where": "an [expression](../../build-a-model/ways-to-write-it/expressions.md) that picks records, "
        "such as `lead_days == 3`",
    },
    "row": {
        "file": "a CSV or Parquet file",
        "where": "an [expression](../../build-a-model/ways-to-write-it/expressions.md) that picks rows",
        "weight": "the column that says how likely each row is",
        "order": "any row, in the order of the file, each once in a random order, or in "
        "the order of the file again and again",
        "on_end": "what to do when the rows run out, for `sequential` and `shuffle`; "
        "`stop` ends the run",
    },
    "call": {
        "function": "your function, such as `!python shop.price`; it gets the context "
        "first",
        "kwargs": "the values that it gets by name",
    },
}

# What each key of a part of a kind does
PART_KEYS: Dict[str, Dict[str, str]] = {
    "WeightedChoice": {
        "value": "the value",
        "weight": "how likely it is, compared with the others",
    },
    "SwitchRange": {
        "min": "the range starts here",
        "max": "and ends just before this",
        "value": "the result in this range",
    },
    "HistogramBin": {
        "bin": "the share of the records in this bin, from the oldest on",
        "frequency": "how often a draw falls into it",
    },
}

# What each key every kind accepts does
_MODIFIER_TEXT = {
    "null_rate": "The chance, from 0 to 1, that the value is `null` instead of a draw.",
    "unique": "When true, a draw that repeats an earlier value of this generator is drawn "
    "again, up to 1000 times, and the run stops with an error if no new value is found.",
    "omit_rate": "The chance, from 0 to 1, that the field of a mapping is left out.",
    "omit_when": "An expression. The field of a mapping is left out when it holds.",
}


def generator_models() -> Dict[str, str]:
    """Every `gen` kind of the JSON Schema, with the name of its model.

    Returns:
        Dict[str, str]: The kind, such as `one_of`, mapped to its model, such as
            `OneOf`, in the order of the schema.
    """
    found: Dict[str, str] = {}
    for model, node in blueprint_schema()["$defs"].items():
        gen = node.get("properties", {}).get("gen")
        if gen is None:
            continue
        kind = next(alt["const"] for alt in gen["anyOf"] if "const" in alt)
        found[kind] = model
    return found


def _reached(nodes: List[Any], defs: Dict[str, Any]) -> Set[str]:
    """The models that the schema nodes reach, through any depth of nesting."""
    found: Set[str] = set()
    queue = [name for node in nodes for name in models_in(node, defs)]
    while queue:
        name = queue.pop()
        if name not in found:
            found.add(name)
            for prop in defs[name]["properties"].values():
                queue += models_in(prop, defs)
    return found


def generator_only_models() -> Set[str]:
    """The models whose keys are on the Generators pages and not on YAML Keys.

    These are the model of every kind and the models only the kinds reach, such as
    `HistogramBin`. A model that a kind and another part of a blueprint both reach is on
    YAML Keys.

    Returns:
        Set[str]: The model names.
    """
    schema = blueprint_schema()
    defs = schema["$defs"]
    kinds = set(generator_models().values())
    elsewhere = _reached(list(schema["properties"].values()), defs)
    own = _reached([p for k in kinds for p in defs[k]["properties"].values()], defs)
    return kinds | (own - elsewhere)


def key_pages(model: str) -> List[str]:
    """The pages of the Generators section that must list the keys of a model.

    Args:
        model: A model of the generator kinds, such as `OneOf`, `HistogramBin`, or
            `Generator` for the keys every kind accepts.

    Returns:
        List[str]: The paths relative to the docs folder: the page of the kind for a
            kind's model, the page of every kind that reaches it for a model only the
            kinds reach, and the index page for `Generator`.

    Raises:
        KeyError: When the keys of the model are not on the Generators pages.
    """
    if model == "Generator":
        return ["generators/index.md"]
    defs = blueprint_schema()["$defs"]
    models = generator_models()
    pages = [
        _page_name(kind)
        for kind, kind_model in models.items()
        if model == kind_model
        or model in _reached(list(defs[kind_model]["properties"].values()), defs)
    ]
    if not pages or model not in generator_only_models():
        raise KeyError(model)
    return pages


def _group_of(kind: str) -> str:
    """The folder of the group that lists `kind`.

    Args:
        kind: The kind, such as `one_of`.

    Returns:
        str: The group's folder name, such as `choices`.
    """
    return next(slug for slug, group in GROUPS.items() if kind in group.kinds)


def _page_name(kind: str) -> str:
    """The path of a kind's page, relative to the docs folder.

    Args:
        kind: The kind, such as `format_time`.

    Returns:
        str: The path, such as `generators/time/format-time.md`.
    """
    return f"generators/{_group_of(kind)}/{kind.replace('_', '-')}.md"


def _instead(kind: str) -> List[str]:
    """The sentence that names the kind to take instead, with links, if there is one."""
    if kind not in INSTEAD:
        return []

    def link(found: "re.Match[str]") -> str:
        other = found[1]
        return f"[`{other}`](../{_page_name(other).removeprefix('generators/')})"

    return [re.sub(r"\{(\w+)\}", link, INSTEAD[kind]), ""]


def example_file(kind: str) -> Path:
    """A kind's example blueprint.

    Args:
        kind: The kind.

    Returns:
        Path: The file in `examples/generators/`.
    """
    return GENERATOR_EXAMPLES / f"{kind}.yaml"


def output_file(kind: str) -> Path:
    """The records a kind's example prints, as the page shows them.

    Args:
        kind: The kind.

    Returns:
        Path: The text file in `examples/generators/`.
    """
    return GENERATOR_EXAMPLES / f"{kind}_output.txt"


def model_part(kind: str, form: str) -> str:
    """The part of a Python example that its page shows: the model, without the lines
    that every example repeats.

    Args:
        kind: The kind.
        form: `builder` or `low_level`.

    Returns:
        str: The code between the marks of the `model` region, moved to the left.
    """
    path = GENERATOR_EXAMPLES / f"{kind}_{form}.py"
    found = re.search(
        r"^ *# --8<-- \[start:model\]\n(.*?)\n *# --8<-- \[end:model\]$",
        path.read_text(encoding="utf-8"),
        re.S | re.M,
    )
    assert found is not None, f"{path.name} has no region `model`"
    return textwrap.dedent(found[1]).strip("\n")


def _example_block(kind: str) -> List[str]:
    """The example in the three forms, as tabs of labelled blocks."""
    name = example_file(kind).name
    text = example_file(kind).read_text(encoding="utf-8").rstrip("\n")
    blocks = [("YAML", [f'```yaml title="examples/generators/{name}"', text, "```"])]
    for title, form in (("Builder", "builder"), ("Low-level", "low_level")):
        name = f"{kind}_{form}.py"
        blocks.append(
            (
                title,
                [
                    f'```python title="examples/generators/{name}:model"',
                    model_part(kind, form),
                    "```",
                    "",
                    f"This is the model without the lines round it. [`{name}`]"
                    f"({_FILES}{name}) is the whole file.",
                ],
            )
        )
    lines: List[str] = []
    for title, block in blocks:
        code = textwrap.indent("\n".join(block), "    ")
        lines += [f'=== "{title}"', "", code, ""]
    return lines


_FILES = "https://github.com/jaehyeon-kim/desflow/blob/main/examples/generators/"


# The kinds with keys that their example does not set: the section of `_MORE_FILE` that sets
# them, and the sentence before it
_MORE_FILE = "docs/snippets/yaml/generated_values.yaml"
_MORE = {
    "sample": (
        "sample",
        "With `service`, the value comes from a service of the model, here `packing`. "
        "`geometric` gives whole numbers, and `constant` always gives the same value:",
    ),
    "sequence": (
        "sequence",
        "`step` counts in larger steps, and `loop_after` starts the count again after so "
        "many numbers:",
    ),
    "uuid": ("uuid", "Version 7 starts with the time, so the ids sort by age:"),
    "format_time": (
        "format-time",
        "With `time` and `tz`, it writes another time, or the clock of another place:",
    ),
    "row": (
        "row",
        "`where` reads only the rows in stock, and `weight` names the column that says how "
        "likely each row is:",
    ),
}


def _section(name: str) -> List[str]:
    """A section of `_MORE_FILE` as a labelled block.

    Args:
        name: The name of the section.

    Returns:
        List[str]: The lines of the block.
    """
    found = re.search(
        rf"^ *# --8<-- \[start:{name}\]\n(.*?)\n *# --8<-- \[end:{name}\]$",
        (ROOT / _MORE_FILE).read_text(encoding="utf-8"),
        re.S | re.M,
    )
    assert found is not None, f"{_MORE_FILE} has no section `{name}`"
    code = textwrap.dedent(found[1])
    return [f'```yaml title="{_MORE_FILE}:{name}"', code, "```", ""]


def _keys_table(
    model: str, defs: Dict[str, Any], skip: Tuple[str, ...], text: Dict[str, str]
) -> List[str]:
    """The keys of a model in a table, without the keys in `skip`."""
    required = set(defs[model].get("required", []))
    rows = ["| Key | What it does | Type | Default |", "|---|---|---|---|"]
    for name, prop in defs[model]["properties"].items():
        if name in skip:
            continue
        if name == "gen":
            continue
        rows.append(
            f"| `{name}` | {text[name]} | {type_text(prop, defs, {})} | "
            f"{default_text(prop, name in required)} |"
        )
    return rows


def generator_page(kind: str) -> str:
    """The page of one kind, as Markdown.

    Args:
        kind: The kind, such as `one_of`.

    Returns:
        str: The page: when to use the kind and which to take instead, its example with the records it prints,
            what each key does, and its exact rules in a fold.
    """
    defs = blueprint_schema()["$defs"]
    model = generator_models()[kind]
    lines = [f"# {kind}", "", KINDS[kind].use, "", *_instead(kind), "## Example", ""]
    lines += [KINDS[kind].shows, ""]
    lines += _example_block(kind)
    output = output_file(kind).read_text(encoding="utf-8").rstrip("\n")
    lines += [_RUN_LINE, "", "```text", output, "```", ""]
    if kind in _MORE:
        section, sentence = _MORE[kind]
        lines += [sentence, "", *_section(section)]
    lines += ["## Keys", ""]
    table = _keys_table(model, defs, MODIFIERS, KEYS[kind])
    # A kind such as `entity` has no key of its own
    table = table + [""] if len(table) > 2 else []
    nested_lines: List[str] = []
    for key in defs[model]["properties"]:
        for nested in models_in(defs[model]["properties"][key], defs):
            if "gen" in defs[nested]["properties"]:
                continue
            nested_lines += [f"### {nested}", ""]
            for paragraph in paragraphs(defs[nested].get("description", "")):
                nested_lines += [paragraph, ""]
            nested_lines += _keys_table(nested, defs, (), PART_KEYS[nested]) + [""]
    accepts = (
        "`null_rate`, `unique`, `omit_rate` and `omit_when` work on "
        "[every kind](../index.md#keys-every-kind-accepts)."
    )
    if not table:
        accepts = f"`{kind}` has no key but `gen`. {accepts}"
    # A page explains `Value` only when one of its tables uses the word
    if any(re.search(r"\bValue\b", row) for row in table + nested_lines):
        accepts = (
            "A `Value` is a constant or [another generator]"
            f"(../index.md#what-a-generator-is). {accepts}"
        )
    lines += table + [accepts, ""] + nested_lines
    lines += ['??? note "Exact rules"', ""]
    for paragraph in paragraphs(defs[model]["description"]):
        lines += [f"    {paragraph}", ""]
    return "\n".join(lines)


_RUN_LINE = "Three orders come, one a minute, and every form prints:"


def generators_index() -> str:
    """The section page: what a generator is, which kind to use, the keys every kind
    accepts and how the examples run.

    Returns:
        str: The page, as Markdown.
    """
    defs = blueprint_schema()["$defs"]
    lines = [
        "# Generators",
        "",
        "A record needs values: an id, a name, a price, a time. A generator makes a new "
        "one each time. There are about 40 kinds, from a random number to a row of your "
        "own file. Find the one you need in the table below; each has a page with an "
        "example that you can run.",
        "",
        "## What a Generator Is",
        "",
        "Write a mapping with the key `gen` in place of a value:",
        "",
        "```text",
        "payload:",
        "  channel: web                               # always the same",
        "  quantity: {gen: integer, bounds: [1, 6]}   # a new number for each order",
        "```",
        "",
        "You can do this in a task's `payload`, in an arrival's `attributes`, and inside "
        "another generator.\n\n**In the Builder,** a task returns the same mapping in a "
        "[`Template`](../reference/api/values.md#desflow.values.Template), and a gap, a key or "
        "an attribute takes it in [`generator(...)`]"
        "(../reference/api/values.md#desflow.values.generator). A Builder task that "
        "`lookup`, `previous` or `aggregate` reads needs `history=`, the number of "
        "records to keep.\n\n**The low-level API has no generators.** You draw each value "
        "in Python, with the random numbers of a [`Sampler`]"
        "(../reference/api/environment.md#desflow.Sampler). Each page shows how, and gets the same values.",
        "",
        "**The same seed gives the same values.** Each generator has random numbers of "
        "its own, so a new field changes no other field. Only in a list, a new item "
        "changes the items after it.",
        "",
        "## Choose a Kind",
        "",
        "| Group | Kind | Use it for |",
        "|---|---|---|",
    ]
    for group in GROUPS.values():
        for kind in group.kinds:
            link = f"[`{kind}`]({_page_name(kind).removeprefix('generators/')})"
            lines.append(f"| {group.title} | {link} | {KINDS[kind].use} |")
    lines += [
        "",
        "## Keys Every Kind Accepts",
        "",
        "Real data has gaps. These four keys work on any kind:",
        "",
        "| Key | Type | Default | What it does |",
        "|---|---|---|---|",
    ]
    first = next(m for m in defs.values() if "gen" in m.get("properties", {}))
    for key in MODIFIERS:
        prop = first["properties"][key]
        lines.append(
            f"| `{key}` | {type_text(prop, defs, {})} | "
            f"{default_text(prop, False)} | {_MODIFIER_TEXT[key]} |"
        )
    lines += [
        "",
        "`omit_rate` and `omit_when` apply to a field of a mapping, such as a field of "
        "a `payload`. A blueprint that writes them on any other value is refused when "
        "it loads.",
        "",
        *_section("missing"),
        "## Run the Examples",
        "",
        "Copy the whole file of an example and run it. It needs no other service and "
        "ends at once:",
        "",
        '=== "YAML"',
        "",
        "    ```bash",
        "    desflow run integer.yaml",
        "    ```",
        "",
        '=== "Builder"',
        "",
        "    ```bash",
        "    python integer_builder.py",
        "    ```",
        "",
        '=== "Low-level"',
        "",
        "    ```bash",
        "    python integer_low_level.py",
        "    ```",
        "",
        'Three need a little more. `fake` needs `pip install "desflow[fake]"`. `row` '
        "reads [`products.csv`](https://github.com/jaehyeon-kim/desflow/blob/main/"
        "examples/generators/products.csv), and `call` uses [`call_helpers.py`]"
        "(https://github.com/jaehyeon-kim/desflow/blob/main/examples/generators/"
        "call_helpers.py). Save these beside the example.",
        "",
    ]
    return "\n".join(lines)


def generator_pages() -> Dict[str, str]:
    """The index page and the page of every kind.

    Returns:
        Dict[str, str]: Each page's path relative to the docs folder, in the order of
            the sidebar, with its Markdown.
    """
    pages = {"generators/index.md": generators_index()}
    for group in GROUPS.values():
        for kind in group.kinds:
            pages[_page_name(kind)] = generator_page(kind)
    return pages


def record_outputs() -> List[str]:
    """Writes `<kind>_output.txt` for each kind from a run of its YAML example.

    Returns:
        List[str]: The kinds whose file changed.
    """
    from blocks.capture import yaml_records

    changed: List[str] = []
    for kind in generator_models():
        text = "\n".join(yaml_records(f"examples/generators/{kind}.yaml")) + "\n"
        path = output_file(kind)
        if not path.exists() or path.read_text(encoding="utf-8") != text:
            path.write_text(text, encoding="utf-8")
            changed.append(kind)
    return changed
