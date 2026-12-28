"""Sidebar titles stay short, headings carry no step numbers, and figures are images.

A sidebar title names the subject in 30 characters or fewer, and the page has the same
title, unless it is listed in PAGE_TITLES. Headings are names, and the order of the sections
shows the steps, so a heading never starts with a number. A figure is a draw.io
diagram, never box characters in a text block. A page's folder is its place in
the sidebar.
"""

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MAX_TITLE = 30

# Kept on purpose: the first names both subjects of its page, and the example names
# both halves of its run.
LONG_TITLES_ALLOWED = {
    "Parquet History, Kafka Live",
}

# The pages whose title is longer than their name in the sidebar.
PAGE_TITLES = {
    "index.md": "desflow",
    "learn/what-is-des.md": "What Is Discrete-Event Simulation?",
    "get-started/local-services.md": "External Services and Simulation Server",
    "ai/plugin.md": "Plugin for AI Assistants",
}

FENCE = re.compile(r"^```.*?^```", re.S | re.M)
BOX_CHARACTERS = re.compile(r"[\u2500-\u257f]")
NUMBERED = re.compile(r"^#{1,6} \d", re.M)


def _nav_titles(items):
    for item in items:
        if isinstance(item, dict):
            title, value = next(iter(item.items()))
            yield title
            if isinstance(value, list):
                yield from _nav_titles(value)


def _long_titles(nav):
    return {t for t in _nav_titles(nav) if len(t) > MAX_TITLE}


def _pages_with_numbered_headings():
    pages = set()
    for page in (ROOT / "docs").rglob("*.md"):
        text = FENCE.sub("", page.read_text(encoding="utf-8"))
        if NUMBERED.search(text):
            pages.add(str(page.relative_to(ROOT)))
    return pages


def _pages_with_text_diagrams():
    return {
        str(page.relative_to(ROOT))
        for page in (ROOT / "docs").rglob("*.md")
        if any(
            BOX_CHARACTERS.search(b)
            for b in FENCE.findall(page.read_text(encoding="utf-8"))
        )
    }


def test_sidebar_titles_are_short(mkdocs_nav):
    assert _long_titles(mkdocs_nav) - LONG_TITLES_ALLOWED == set(), (
        f"Sidebar titles over {MAX_TITLE} characters. Shorten the nav title and keep "
        "the full name in the page's own title."
    )


def _nav_pages(items):
    for item in items:
        if isinstance(item, dict):
            title, value = next(iter(item.items()))
            if isinstance(value, list):
                yield from _nav_pages(value)
            else:
                yield title, value


def test_titles_match_the_sidebar(mkdocs_nav):
    """A page has one name: its title is its sidebar title, except the pages listed in
    PAGE_TITLES. A generated page takes its title from its generator."""
    differ = [
        f"{page}: {title!r}"
        for title, page in _nav_pages(mkdocs_nav)
        if (ROOT / "docs" / page).is_file()
        and (ROOT / "docs" / page).read_text(encoding="utf-8").split("\n")[0]
        != f"# {PAGE_TITLES.get(page, title)}"
    ]
    assert differ == [], "Give these pages their sidebar title: " + "; ".join(differ)


# Sections with an address of their own; the groups inside them are not folders
SECTION_FOLDERS = {
    "Learn": "learn",
    "Server": "server",
    "Command Line": "cli",
    "Integrations": "integrations",
    "AI Assistants": "ai",
    "Generators": "generators",
    "Reference": "reference",
    "About": "about",
}


def _slug(title):
    return re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")


def _nav_places(items, trail=()):
    """Each page of the sidebar with the titles of the sections it is in."""
    for item in items:
        title, value = (
            next(iter(item.items())) if isinstance(item, dict) else (None, item)
        )
        if isinstance(value, list):
            yield from _nav_places(value, (*trail, title))
        elif not value.startswith("http"):
            yield value, trail


def test_a_page_is_in_the_folder_of_its_sidebar_place(mkdocs_nav):
    """The address of a page says where the sidebar shows it. A page that moves in the
    sidebar moves its file too, and mkdocs.yml redirects the old address."""
    wrong = []
    for page, trail in _nav_places(mkdocs_nav):
        if not trail:
            continue
        folder = SECTION_FOLDERS.get(trail[0]) or "/".join(map(_slug, trail))
        if not page.startswith(f"{folder}/"):
            wrong.append(f"{page}: expected in {folder}/")
    assert wrong == []


def test_headings_do_not_start_with_a_number():
    assert _pages_with_numbered_headings() == set(), (
        "Headings that start with a number. Name the section instead."
    )


def test_figures_are_not_drawn_in_text():
    assert _pages_with_text_diagrams() == set(), (
        "A figure drawn with box characters. Draw it in draw.io under "
        "docs/assets/diagrams/ and export it with scripts/diagrams.py."
    )


def test_no_paragraph_turns_into_a_heading():
    """A line of --- right under a paragraph makes that paragraph a heading."""
    found = []
    for page in (ROOT / "docs").rglob("*.md"):
        lines = FENCE.sub("", page.read_text(encoding="utf-8")).split("\n")
        for before, line in zip(lines, lines[1:]):
            if (
                re.match(r"^(-{3,}|={3,})\s*$", line)
                and before.strip()
                and not before.lstrip().startswith(("|", "#"))
            ):
                found.append(f"{page.relative_to(ROOT)}: {before[:60]}")
    assert found == [], (
        "Put a blank line between the paragraph and the rule: " + "; ".join(found)
    )


def test_no_heading_or_label_starts_with_the():
    """The writing rules: a heading, or a bold label opening a list item, never starts with "The"."""
    found = []
    for page in (ROOT / "docs").rglob("*.md"):
        text = FENCE.sub("", page.read_text(encoding="utf-8"))
        for line in text.split("\n"):
            if re.match(r"^#{1,6} The ", line) or re.match(r"^\s*[*-] \*\*The ", line):
                found.append(f"{page.relative_to(ROOT)}: {line[:60]}")
    assert found == [], "; ".join(found)
