"""Markdown on a page, such as a part of a report, has a preview and its source.

The hook of the site finds it, so a page cannot forget to mark it."""

import importlib.util
import re
from pathlib import Path

import pytest

pytest.importorskip("mkdocs_llmstxt")
ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
_SPEC = importlib.util.spec_from_file_location(
    "report_view", ROOT / "hooks" / "report_view.py"
)
assert _SPEC is not None and _SPEC.loader is not None
hook = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(hook)

TABLE = "| a | b |\n| --- | :-: |\n| 1 | 2 |"


def language_of(text):
    return re.match(r" *`+(\w*)", hook.on_page_markdown(text))[1]


@pytest.mark.parametrize("language", ["", "text", "markdown"])
def test_a_table_in_a_fence_gets_a_preview(language):
    assert language_of(f"```{language}\n{TABLE}\n```") == "report"
    assert (
        language_of(f'    ```{language} title="found.md"\n{TABLE}\n    ```') == "report"
    )


@pytest.mark.parametrize(
    "text",
    [
        "```text\n# Written by desflow\nsimulation: {factor: 0}\n```",
        "```text\n| Usage: desflow |\n```",
        f"```python\n{TABLE}\n```",
    ],
)
def test_other_text_stays_as_it_is(text):
    assert hook.on_page_markdown(text) == text


def test_the_frame_names_only_a_file_that_the_page_names():
    for given, shown in (({}, "Markdown"), ({"title": "found.md"}, "found.md")):
        options = {}
        assert hook.only_title("report", dict(given), options, {}, None)
        html = hook.view(TABLE, "report", "df-report", options, None)
        assert f"<span>{shown}</span>" in html
        assert "<table>" in html and "| 1 | 2 |" in html


@pytest.mark.parametrize(
    "page", sorted(DOCS.rglob("*.md")), ids=lambda page: str(page.relative_to(DOCS))
)
def test_every_markdown_table_in_a_fence_of_a_page_has_a_preview(page):
    text = hook.on_page_markdown(page.read_text(encoding="utf-8"))
    for fence in hook._FENCE.finditer(text):
        if fence["language"] in ("", "text", "markdown", "md"):
            assert not hook._TABLE.search(fence["body"]), fence["body"][:80]
