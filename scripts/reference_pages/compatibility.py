"""The SimPy Compatibility page, from `tests/conformance/register.yaml` and
`tests/conformance/simpy_constructs.yaml`."""

import re
import tomllib
from pathlib import Path
from typing import Any, Dict, List


ROOT = Path(__file__).resolve().parents[2]
REGISTER = ROOT / "tests" / "conformance" / "register.yaml"
CONSTRUCTS = ROOT / "tests" / "conformance" / "simpy_constructs.yaml"
LOCK = ROOT / "uv.lock"
PAGE = ROOT / "docs" / "reference" / "simpy" / "simpy-compatibility.md"
# The section that explains each feature that is not native
EXCEPTIONS = "Where desflow Differs"
# The forms on Call Python from YAML, by the `form` of a gap
PYTHON_PAGE = "../../build-a-model/custom-logic-in-code/call-python-from-yaml.md"
PYTHON_FORMS: Dict[str, str] = {
    "computed": "write-a-process-for-simpy-behaviour",
    "held": "hold-a-resource-across-steps",
    "arrivals": "start-a-fixed-number-of-arrivals",
    "sub-process": "pass-arguments-to-a-sub-process-and-read-its-value",
    "wait-again": "wait-again-for-the-same-event-after-an-interrupt",
    "whole-flow": "wait-for-a-whole-flow-to-end",
}


def register() -> List[Dict[str, Any]]:
    """The entries of the compatibility register, in file order."""
    import yaml

    return yaml.safe_load(REGISTER.read_text(encoding="utf-8"))


def constructs() -> Dict[str, Any]:
    """The SimPy constructs and the gaps, as `simpy_constructs.yaml` holds them."""
    import yaml

    return yaml.safe_load(CONSTRUCTS.read_text(encoding="utf-8"))


def areas() -> List[str]:
    """The areas of the page, in SimPy's order."""
    return list(dict.fromkeys(c["area"] for c in constructs()["constructs"]))


def _anchor(area: str) -> str:
    """The id MkDocs gives an area's heading: its text in lower case, joined by
    hyphens."""
    return "-".join(area.lower().split())


def section_title(page: str) -> str:
    """The heading that a link to a page opens, such as `Take and Add`.

    Args:
        page: The page below `docs/`, with the anchor of a section.

    Raises:
        ValueError: If the page has no such section.
    """
    name, _, wanted = page.partition("#")
    text = (ROOT / "docs" / name).read_text(encoding="utf-8")
    text = re.sub(r"^```.*?^```", "", text, flags=re.MULTILINE | re.DOTALL)
    for title in re.findall(r"^#+ (.+?)\s*$", text, flags=re.MULTILINE):
        plain = re.sub(r"[^\w\s-]", "", title).strip().lower()
        if not wanted or re.sub(r"[-\s]+", "-", plain) == wanted:
            return str(title)
    raise ValueError(f"{page} names no section of the page")


def simpy_version() -> str:
    """The SimPy version in `uv.lock`, the one the conformance tests run against.

    It is named here once, read from the lock, so a Dependabot update of the lock
    changes the page with no edit.
    """
    lock = tomllib.loads(LOCK.read_text(encoding="utf-8"))
    return next(p["version"] for p in lock["package"] if p["name"] == "simpy")


def _gap_lines(ids: List[str], gaps: Dict[str, Any]) -> List[str]:
    """One line for each gap: what differs, and how to get SimPy's behaviour."""
    lines = []
    for gap in ids:
        info = gaps[gap]
        line = f"**What differs:** {info['text']}"
        if info.get("fixed"):
            line += f" Planned for {info['fixed']}."
        if info.get("key"):
            line += f" Set {info['key']} for SimPy's behaviour."
        if info.get("form"):
            link = f"{PYTHON_PAGE}#{PYTHON_FORMS[info['form']]}"
            line += f" [Write it as a SimPy process]({link})."
        lines.append(line)
    return lines


def status(
    construct: Dict[str, Any], entry: Dict[str, Any], gaps: Dict[str, Any]
) -> str:
    """The kind of a construct: `gap`, `difference` or `native`."""
    if construct.get("gaps"):
        return "gap"
    return "difference" if entry.get("status") == "difference" else "native"


def _item(
    construct: Dict[str, Any], entry: Dict[str, Any], gaps: Dict[str, Any]
) -> List[str]:
    """The entry for a SimPy feature: what it does in bold, with the page that explains
    it, then its form in SimPy and in each API as a list, with how desflow differs in a
    detail when the register says."""
    kind = status(construct, entry, gaps)
    lead = f"**{construct['description']}**"
    if entry.get("page"):
        lead += (
            f" Explained in [{section_title(entry['page'])}](../../{entry['page']})."
        )
    see = f"see [{EXCEPTIONS}](#{_anchor(EXCEPTIONS)})"
    if kind == "gap":
        lead += f" desflow does this in another way: {see}."
    elif kind == "difference":
        lead += f" Difference kept by design: {see}."
    lines = ["", lead, "", f"- SimPy: {construct['simpy']}"]
    lines += [
        f"- {label}: {entry[key]}"
        for label, key in (
            ("YAML", "yaml"),
            ("Builder", "builder"),
            ("Low-level", "low_level"),
        )
    ]
    # A native feature can still differ in a detail that its checks do not compare;
    # a gap or a difference gives its text under Where desflow Differs
    if kind == "native" and entry.get("differences"):
        lines.append(f"- Where desflow differs: {entry['differences']}")
    return lines


def _summary(rows: List[Dict[str, Any]], kinds: List[str]) -> List[str]:
    """The number of features and of each kind, with what the kind means."""
    version = simpy_version()
    native, gap, difference = (
        kinds.count("native"),
        kinds.count("gap"),
        kinds.count("difference"),
    )
    return [
        f"SimPy {version} has {len(rows)} features for a model:",
        "",
        f"- **Native: {native}.** A test runs a plain SimPy {version} model and the same "
        "model in desflow, and compares the event times, outcomes and balances.",
        f"- **{'Gap' if gap == 1 else 'Gaps'}: {gap}.** desflow gives other times, order "
        "or values than SimPy, or has no key for the feature.",
        f"- **{'Difference' if difference == 1 else 'Differences'} kept by design: "
        f"{difference}.** desflow behaves differently on purpose.",
    ]


def _exceptions(
    rows: List[Dict[str, Any]],
    by_id: Dict[str, Dict[str, Any]],
    gaps: Dict[str, Any],
) -> List[str]:
    """The entry of each feature that is not native, with the reason."""
    lines: List[str] = []
    for construct in rows:
        entry = by_id[construct["id"]]
        kind = status(construct, entry, gaps)
        if kind == "native":
            continue
        area = construct["area"]
        lines += [
            "",
            f"**{construct['description']}** In [{area}](#{_anchor(area)}).",
            "",
            f"- SimPy: {construct['simpy']}",
        ]
        if kind == "gap":
            lines += [f"- {line}" for line in _gap_lines(construct["gaps"], gaps)]
        else:
            lines.append(f"- **Difference kept by design:** {entry['differences']}")
    return lines


def compatibility_page() -> str:
    """The SimPy Compatibility page, as Markdown.

    It is `docs/reference/simpy/simpy-compatibility.md`, where each comment
    `<!-- compatibility: <part> -->` gives way to the summary, to the features that are
    not native or to the features of an area.
    """
    data = constructs()
    gaps = data["gaps"]
    by_id = {i: e for e in register() for i in e["inventory"]}
    rows = data["constructs"]
    parts = {
        "summary": _summary(rows, [status(c, by_id[c["id"]], gaps) for c in rows]),
        "exceptions": _exceptions(rows, by_id, gaps),
    }
    for area in areas():
        parts[area] = []
        for construct in rows:
            if construct["area"] == area:
                parts[area] += _item(construct, by_id[construct["id"]], gaps)
    page = PAGE.read_text(encoding="utf-8")
    for part, lines in parts.items():
        mark = f"<!-- compatibility: {part} -->"
        if page.count(mark) != 1:
            raise ValueError(f"{PAGE} needs the line {mark} once")
        page = page.replace(mark, "\n".join(lines).strip())
    return page
