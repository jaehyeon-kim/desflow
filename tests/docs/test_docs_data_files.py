"""Each data file that a page names is in the repository, or something writes it.

A page that names a data file which nobody can get stops its reader at the first command.
A file passes when it is in `docs/` or `examples/`, when the page has a sink, a script or
a command that writes it, or when `_WRITTEN` says what does.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
# A URL has its own rules, `pyarrow.parquet` is a module, and `%d.jsonl` a date
_NAME = re.compile(
    r"(?<![\w*{}<>$%/:.-])((?!pyarrow\.)[\w./-]*\w"
    r"\.(?:csv|parquet|xes|jsonocel|xmlocel|jsonl|xlsx))\b"
)
_WRITES = re.compile(
    r"(?:default_path[\"']?\s*[:=]\s*|>\s*|--out\s+|open\()[\"']?([\w./-]+)"
)
# The files that an experiment and a search write
_RESULTS = {
    "checks.csv", "comparisons.csv", "effects.csv", "results.csv",
    "results.partial.csv", "summary.csv", "trials.csv", "trials.partial.csv",
    "uncertainty.csv",
}  # fmt: skip
# What writes a file that its page names without the command
_WRITTEN: dict[str, set[str]] = {
    # A sink of the reader's own class, with a path of its own
    "build-a-model/custom-logic-in-code/call-python-from-yaml.md": {
        "changes.jsonl",
        "events.csv",
    },
    # A place in an object store, where the reader's own orders are
    "build-a-model/when-things-happen/replay-recorded-arrivals.md": {"orders.parquet"},
    # The parts of a file that a sink writes, with the code of a part
    "examples/complete-models/fast-forward-to-parquet.md": {"events_1a2b3c4d.parquet"},
    "generate-and-send-data/write-records-out/files-s3-and-cloud-storage.md": {
        "events_1a2b3c4d.parquet"
    },
    "learn/running-live/streaming-out.md": {"orders_1a2b3c4d.jsonl"},
    # The two sinks of the page, one file each
    "generate-and-send-data/related-records/join-across-sinks.md": {
        "customers.jsonl",
        "orders.jsonl",
    },
}
_HAVE = {
    path.name
    for folder in ("docs", "examples")
    for path in (ROOT / folder).rglob("*")
    if path.is_file()
}
_PAGES = sorted(
    path.relative_to(DOCS).as_posix()
    for path in DOCS.rglob("*.md")
    if "snippets" not in path.relative_to(DOCS).parts
)


def _missing(text, allowed=frozenset()):
    """The data files a text names that nobody can get."""
    known = _HAVE | _RESULTS | allowed
    known |= {Path(name).name for name in _WRITES.findall(text)}
    return sorted({n for n in _NAME.findall(text) if Path(n).name not in known})


@pytest.mark.parametrize("page", _PAGES)
def test_a_page_names_only_data_files_that_exist(page):
    text = (DOCS / page).read_text(encoding="utf-8")
    missing = _missing(text, _WRITTEN.get(page, set()))
    assert not missing, (
        f"{', '.join(missing)}: add the file to docs/assets/data and link to it, or say "
        "in _WRITTEN what writes it"
    )


def test_a_file_that_nobody_can_get_is_found():
    text = "Run `desflow fit pack_times.csv --activity pack` on `shop_log.csv`."
    assert _missing(text) == ["pack_times.csv"]
    assert _missing("desflow run shop.yaml --stdout > made.jsonl\nmade.jsonl") == []


def test_each_exception_is_still_needed():
    for page, names in _WRITTEN.items():
        text = (DOCS / page).read_text(encoding="utf-8")
        missing = {Path(name).name for name in _missing(text)}
        assert names <= missing, f"{page}: {names - missing} can go from _WRITTEN"
