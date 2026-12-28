"""The title of a code block on the built site is the name of its file."""

import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location(
    "code_titles", ROOT / "hooks" / "code_titles.py"
)
assert _SPEC is not None and _SPEC.loader is not None
hook = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(hook)


@pytest.mark.parametrize(
    "title, shown",
    [
        ("docs/snippets/yaml/shop.yaml:arrivals", "shop.yaml"),
        ("examples/gallery/taxi_rides_builder.py", "taxi_rides_builder.py"),
        # A place that matters, and an output
        (".github/workflows/tests.yml", ".github/workflows/tests.yml"),
        ("reports/report.md", "reports/report.md"),
    ],
)
def test_a_title_is_the_name_of_the_file(title, shown):
    page = 'See `docs/shop.yaml`.\n\n    ```yaml title="{}" hl_lines="2"\n    a: 1\n    ```\n'
    assert hook.with_names(page.format(title)) == page.format(shown)


def test_no_page_shows_a_path_of_the_repository():
    for path in sorted((ROOT / "docs").rglob("*.md")):
        text = hook.with_names(path.read_text("utf-8"))
        left = re.findall(r'^ *`{3,}[^\n]*title="((?:docs|examples)/[^"]*)', text, re.M)
        assert not left, f"{path.relative_to(ROOT)}: {left}"
