"""Each kind of page has its sections, its links and its code tabs.

The sidebar is at most three levels deep. A tutorial page and a page with steps have the
sections of their kind, and each other heading names what its section says. Only the
Learn pages, the tutorial and concept pages, end with key takeaways. Every tutorial page links the concept pages it
rests on, and every concept page links back to the tutorial. All desflow code sits
in YAML, Builder and Low-level tabs, so a reader who follows one way of writing finds
it on every page.

A page the 0.26.0 docs revision has not reached yet is listed in PENDING with the
batch that brings it into line. The test expects it to fail, and a page that passes
while still listed fails the test, so each batch removes its pages from the list.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
MAX_DEPTH = 3

CONCEPT_PAGES = [
    "learn/what-is-des.md",
    "learn/concepts/queueing-basics.md",
    "learn/concepts/a-simulation-study.md",
    "learn/concepts/output-analysis.md",
    "learn/concepts/readiness-and-reporting.md",
    "learn/concepts/common-mistakes.md",
]
TUTORIAL_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for p in (DOCS / "learn").glob("*/*.md")
    if p.parent.name != "concepts"
)
TASK_SECTIONS = (
    "build-a-model",
    "run-a-study",
    "generate-and-send-data",
    "run-live",
    "test-your-systems",
)
TASK_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for section in TASK_SECTIONS
    for p in (DOCS / section).rglob("*.md")
)
# The Complete Models, and those whose example reads an ingress while it runs.
RUNNABLE_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for p in (DOCS / "examples" / "complete-models").glob("*.md")
)
LIVE_PAGES = {
    "examples/complete-models/kafka-digital-twin.md",
    "examples/complete-models/redis.md",
    "examples/complete-models/postgresql.md",
    "examples/complete-models/orders-with-their-items.md",
}

TUTORIAL_SECTIONS = ["Key Takeaways", "Full Files"]
CONCEPT_PAGE_SECTIONS = ["Key Takeaways"]
# The sections only a Learn page has.
LEARN_SECTIONS = {"What You Will Learn", "Key Takeaways"}
# What Is DES? is a general introduction, so it has no Learn sections.
INTRO_PAGE = "learn/what-is-des.md"
# A page whose reader follows steps has these sections in this order; it then ends with
# Full Files, or with Example where a published example has its Quick Start. A page that
# describes several ways or a finished model names its sections after their subjects.
STEP_PAGE_SECTIONS = ["Before You Start", "Steps", "Check the Result"]
STEP_PAGES = [
    page
    for page in TASK_PAGES
    if "\n## Steps\n" in (DOCS / page).read_text(encoding="utf-8")
]
RUNNABLE_SECTIONS = ["What It Needs", "Run It"]
STEP_PAGE_ENDINGS = (
    ["Full Files"],
    ["Example"],
    ["Example", "Full Files"],
    # The steps give a test, and the section runs it in CI
    ["Run the Test on Every Change", "Full Files"],
)
# A heading names its subject, so that the page's table of contents and the search
# results say what is there. These say nothing on their own.
EMPTY_HEADINGS = {"What It Is", "How to Use It", "How It Works", "Stability and Limits"}

# Pages about one way of writing, pages about SimPy code, and lists.
NOT_TABBED = {
    # Compares the forms, so each case shows the ones it is about
    "build-a-model/ways-to-write-it/when-to-use-which-form.md",
    "build-a-model/ways-to-write-it/yaml-blueprints.md",
    "build-a-model/ways-to-write-it/builder-api.md",
    "build-a-model/ways-to-write-it/low-level-api.md",
    # Expressions are written in YAML, and the record format is one for every form
    "build-a-model/ways-to-write-it/expressions.md",
    "generate-and-send-data/write-records-out/record-format.md",
    # Commands that read a log or records and write a blueprint
    "build-a-model/build-from-your-data/discover-a-model.md",
    "build-a-model/custom-logic-in-code/call-python-from-yaml.md",
    "build-a-model/ways-to-write-it/set-up-your-editor.md",
    # For readers who do not program: two YAML files and one command
    "run-a-study/compare-designs/number-of-workers.md",
    "reference/simpy/simpy-compatibility.md",
    "reference/simpy/coming-from-simpy.md",
    "examples/simpy-examples/index.md",
}
NOT_TABBED_FOLDERS = ("reference/", "about/")
TABS = ["YAML", "Builder", "Low-level"]
# Files that are the same whatever form the reader works in: the program of OpenEnv, the
# Compose file of the server, and the blueprints with the `pattern` and `evaluation`
# blocks, which only a blueprint has. The tabs beside the blocks say so.
ONE_FORM_FILES = (
    "examples/openenv/",
    "docs/snippets/server/compose.yaml",
    "docs/snippets/yaml/slow_orders.yaml",
    "docs/snippets/yaml/smudged_labels.yaml",
    # A Python function in a blueprint: a task of the other forms is Python already
    "docs/snippets/full/yaml-advanced/",
    # Programs that serve every form: a dashboard, a loader and the checks of a page
    "examples/kafka_dashboard.py",
    "docs/snippets/guides/shop_from_records.py",
    # An experiment, and the log that `desflow discover` reads, are the same for every form
    "docs/snippets/yaml/packing_line.yaml",
    # The scripts choose the variant with an argument, and only YAML needs a second file
    "docs/snippets/yaml/priorities_fifo.yaml",
    "docs/snippets/yaml/serve_together_started.yaml",
)

# Page: the batch of the 0.26.0 docs revision that brings it into line.
PENDING: dict[str, dict[str, str]] = {
    "sections": {},
    "tutorial_links": {},
    "concept_links": {},
    "tabs": {},
}

_FENCE = re.compile(r'^( *)```(\w*)(?:.*?title="([^"]+)")?')
_TAB = re.compile(r'^( *)=== "([^"]+)"')
# A Python block that names one of these builds or runs a model in one form. Code that
# every form uses unchanged, such as a connector class, is shown once above the tabs.
_FORM_NAMES = re.compile(
    r"\b(SimulationContext|DynamicRealtimeEnvironment|SimParameter|from_yaml|"
    r"load_context|app|context|env)\b"
)
_BLUEPRINT_KEY = re.compile(
    r"^\s*(simulation|tasks|resources|arrivals|services|processes|stores):",
    re.M,
)


def _params(check, pages):
    return [
        pytest.param(
            page,
            id=page,
            marks=pytest.mark.xfail(
                strict=True, reason=f"Batch {PENDING[check][page]} of 0.26.0"
            ),
        )
        if page in PENDING[check]
        else pytest.param(page, id=page)
        for page in pages
    ]


def _text(page):
    return (DOCS / page).read_text(encoding="utf-8")


def _headings(text, level):
    """The headings of one level, outside code blocks."""
    text = re.sub(r"^ *```.*?^ *```", "", text, flags=re.S | re.M)
    return re.findall(rf"^{'#' * level} (.+?)\s*$", text, re.M)


def _links_to(page, targets):
    """The pages in targets that page links to."""
    found = set()
    for link in re.findall(r"\]\(([^)#\s]+)", _text(page)):
        resolved = (DOCS / page).parent.joinpath(link).resolve()
        try:
            name = resolved.relative_to(DOCS).as_posix()
        except ValueError:
            continue
        if name in targets:
            found.add(name)
    return found


def _depth(items, level=1):
    deepest = level
    for item in items:
        value = next(iter(item.values())) if isinstance(item, dict) else item
        if isinstance(value, list):
            # An index page opens its group and adds no level.
            deepest = max(deepest, _depth(value, level + 1))
    return deepest


def test_sidebar_is_at_most_three_levels_deep(mkdocs_nav):
    assert _depth(mkdocs_nav) <= MAX_DEPTH


@pytest.mark.parametrize("page", _params("sections", TUTORIAL_PAGES))
def test_tutorial_page_has_its_sections(page):
    missing = [s for s in TUTORIAL_SECTIONS if s not in _headings(_text(page), 2)]
    assert missing == []


@pytest.mark.parametrize("page", _params("sections", CONCEPT_PAGES))
def test_concept_page_has_its_sections(page):
    required = [] if page == INTRO_PAGE else CONCEPT_PAGE_SECTIONS
    missing = [s for s in required if s not in _headings(_text(page), 2)]
    assert missing == []


def test_only_learn_pages_have_what_you_will_learn_and_takeaways():
    learn = (set(TUTORIAL_PAGES) | set(CONCEPT_PAGES)) - {INTRO_PAGE}
    others = sorted(
        p.relative_to(DOCS).as_posix()
        for p in DOCS.rglob("*.md")
        if p.relative_to(DOCS).as_posix() not in learn
    )
    found = [p for p in others if LEARN_SECTIONS & set(_headings(_text(p), 2))]
    assert found == []


@pytest.mark.parametrize("page", _params("sections", TASK_PAGES))
def test_headings_name_their_subject(page):
    assert EMPTY_HEADINGS & set(_headings(_text(page), 2)) == set()


def test_only_the_simpy_examples_have_sources():
    """A SimPy example names SimPy's code and licence. Any other page names a source, or
    links a tool's documentation, in the sentence that needs it."""
    found = [
        page
        for page in (p.relative_to(DOCS).as_posix() for p in DOCS.rglob("*.md"))
        if "Sources" in _headings(_text(page), 2)
        and not page.startswith("examples/simpy-examples/")
    ]
    assert found == []


@pytest.mark.parametrize("page", _params("sections", STEP_PAGES))
def test_page_with_steps_has_its_sections(page):
    sections = _headings(_text(page), 2)
    assert sections[:3] == STEP_PAGE_SECTIONS
    assert tuple(sections[3:]) in {tuple(e) for e in STEP_PAGE_ENDINGS}


@pytest.mark.parametrize("page", sorted(set(TASK_PAGES) - set(STEP_PAGES)))
def test_page_without_steps_names_its_subjects(page):
    assert set(STEP_PAGE_SECTIONS) & set(_headings(_text(page), 2)) == set()


@pytest.mark.parametrize("page", _params("sections", RUNNABLE_PAGES))
def test_complete_model_page_has_its_sections(page):
    """What the model needs, how to run it, and last what it writes and its files."""
    sections = _headings(_text(page), 2)
    assert sections[:2] == RUNNABLE_SECTIONS
    assert sections[-2:] == ["What It Writes", "Full Files"]
    if page in LIVE_PAGES:
        assert "Change a Parameter Live" in sections


@pytest.mark.parametrize(
    "page",
    [
        page
        for page in STEP_PAGES
        if page.startswith(
            (
                "build-a-model/tasks-and-routes/",
                "build-a-model/resources-and-queues/",
                "build-a-model/when-things-happen/",
                "generate-and-send-data/fields-and-values/",
                "generate-and-send-data/related-records/",
            )
        )
    ],
)
def test_model_and_data_steps_are_one_section_each(page):
    """The Steps of these pages are `###` sections, one for each step, and not a
    numbered list that holds the steps before the first section. A numbered list stays
    legitimate inside a step."""
    text = re.sub(r"^ *```.*?^ *```", "", _text(page), flags=re.S | re.M)
    steps = text.split("\n## Steps\n", 1)[1].split("\n## ", 1)[0]
    first = re.search(r"^### ", steps, re.M)
    assert first, "no ### section in Steps"
    assert not re.search(r"^\d+\. ", steps[: first.start()], re.M), "steps in a list"


@pytest.mark.parametrize("page", _params("tutorial_links", TUTORIAL_PAGES))
def test_tutorial_page_links_a_concept_page(page):
    explained = {*CONCEPT_PAGES, "learn/studies/checking-a-model.md"} - {page}
    assert _links_to(page, explained), "link the concept pages it rests on"


@pytest.mark.parametrize("page", _params("concept_links", CONCEPT_PAGES))
def test_concept_page_links_the_tutorial_both_ways(page):
    assert _links_to(page, set(TUTORIAL_PAGES)), "explain from the tutorial's pages"
    linked_from = [t for t in TUTORIAL_PAGES if page in _links_to(t, {page})]
    assert linked_from, "no tutorial page links this concept page"


# Every hand-written page except Home, which every page reaches through the sidebar.
LINKED_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for p in DOCS.rglob("*.md")
    if p.relative_to(DOCS).parts[0] != "snippets" and p != DOCS / "index.md"
)


def test_every_page_has_a_link_to_it():
    """A page found only through the sidebar is cut off from the pages around it."""
    pages = set(LINKED_PAGES) | {"index.md"}
    linked = set()
    for page in pages:
        linked |= _links_to(page, pages - {page})
    assert sorted(set(LINKED_PAGES) - linked) == []


def _desflow_names(source):
    """The names a Python file imports from desflow, and the objects that hold them."""
    names = {"desflow", "app", "context", "env"}
    for group in re.findall(
        r"from desflow[\w.]* import \(?([^)]*?)\)?$", source, re.M | re.S
    ):
        names.update(n.strip() for n in group.split(",") if n.strip())
    return names


def _is_desflow_code(language, title, body):
    """A Python block that builds or runs a model, or a YAML block with a blueprint key.

    A labelled block is judged by what it shows, so a section of plain Python that
    reads the files a run wrote is not desflow code, and neither is a connector class
    that every form uses unchanged.
    """
    if title is not None and title.startswith(ONE_FORM_FILES):
        return False
    if language in {"python", "py", "python3"}:
        if title is None:
            return "desflow" in body
        path = ROOT / title.split(":")[0]
        # SimPy's own example files are SimPy code, whatever names they use
        if not path.is_file() or title.startswith("docs/snippets/simpy/"):
            return False
        names = _desflow_names(path.read_text(encoding="utf-8"))
        uses_desflow = any(re.search(rf"\b{re.escape(n)}\b", body) for n in names)
        return uses_desflow and bool(_FORM_NAMES.search(body))
    if language in {"yaml", "yml"}:
        if title is not None:
            path = ROOT / title.split(":")[0]
            body = path.read_text(encoding="utf-8") if path.is_file() else body
        return bool(_BLUEPRINT_KEY.search(body))
    return False


def _untabbed_desflow_code(text):
    """Line numbers of desflow code blocks outside a YAML, Builder, Low-level set."""
    lines = text.split("\n")
    found, open_tabs, i = [], [], 0  # open_tabs: (indent, title)
    while i < len(lines):
        line = lines[i]
        indent = len(line) - len(line.lstrip(" "))
        tab = _TAB.match(line)
        fence = _FENCE.match(line)
        if tab:
            open_tabs = [t for t in open_tabs if t[0] < indent]
            open_tabs.append((indent, tab.group(2)))
        elif fence:
            start, close = i, " " * indent + "```"
            i += 1
            while i < len(lines) and not lines[i].startswith(close):
                i += 1
            body = "\n".join(lines[start + 1 : i])
            open_tabs = [t for t in open_tabs if t[0] < indent]
            in_tabs = any(title in TABS for _, title in open_tabs)
            if not in_tabs and _is_desflow_code(fence.group(2), fence.group(3), body):
                found.append(start + 1)
        elif line.strip():
            open_tabs = [t for t in open_tabs if t[0] < indent]
        i += 1
    return found


TABBED_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for p in DOCS.rglob("*.md")
    if not p.relative_to(DOCS)
    .as_posix()
    .startswith(("snippets/",) + NOT_TABBED_FOLDERS)
    and p.relative_to(DOCS).as_posix() not in NOT_TABBED
)


@pytest.mark.parametrize("page", _params("tabs", TABBED_PAGES))
def test_desflow_code_is_in_tabs(page):
    assert _untabbed_desflow_code(_text(page)) == [], (
        "put desflow code in YAML, Builder and Low-level tabs; a tab that cannot "
        "show it says so in one line and links the form that can"
    )


# A command that takes a model, at the start of a line of a shell block
_MODEL_COMMAND = re.compile(
    r"^(?:\w+=\S+ )*desflow (?:run|check|test|explain|experiment|warmup)\b"
)
# Outside tabs on purpose: the same line runs every form
ONE_FORM_COMMANDS = {
    # Makes the sample log that the reader would bring
    (
        "build-a-model/build-from-your-data/packing-line.md",
        "desflow run packing_line.yaml",
    ),
    # Each makes the log that the next command reads
    ("cli/compare.md", "desflow run packing.yaml --stdout > packing.jsonl"),
    ("cli/discover.md", "desflow run packing_line.yaml"),
    ("cli/discover.md", "desflow run by_order.yaml --stdout > by_order.jsonl"),
    # Blueprints and builder files in one place, to show that they go together
    ("cli/check.md", "desflow check shop.yaml"),
    ("cli/check.md", "desflow check shop.py"),
    ("cli/check.md", "desflow check shop_low_level.py"),
    (
        "cli/check.md",
        "desflow check shop.yaml experiment/yaml/experiment_shop.yaml --var PACKERS=3",
    ),
    # The experiment file has one name, and names a model of any form
    ("integrations/index.md", "desflow experiment shop_check.yaml"),
}


def _untabbed_commands(page):
    """The commands with a model that stand outside YAML, Builder, Low-level tabs."""
    found, open_tabs, fence = [], [], None
    for line in _text(page).split("\n"):
        indent = len(line) - len(line.lstrip(" "))
        if fence is None and line.strip():
            open_tabs = [t for t in open_tabs if t[0] < indent]
            tab, start = _TAB.match(line), _FENCE.match(line)
            if tab:
                open_tabs.append((indent, tab.group(2)))
            elif start:
                fence = start.group(2)
        elif re.match(r"^ *```\s*$", line):
            fence = None
        elif fence == "bash" and not any(title in TABS for _, title in open_tabs):
            command = line.strip()
            if _MODEL_COMMAND.match(command) and (page, command) not in (
                ONE_FORM_COMMANDS
            ):
                found.append(command)
    return found


@pytest.mark.parametrize("page", TABBED_PAGES)
def test_a_command_with_a_model_is_shown_for_each_form(page):
    assert _untabbed_commands(page) == [], (
        "show the command for the YAML, the Builder and the Low-level form in tabs"
    )


def test_the_commands_outside_tabs_are_still_on_their_pages():
    assert [one for one in ONE_FORM_COMMANDS if one[1] not in _text(one[0])] == []


SIMPY_EXAMPLE_PAGES = sorted(
    p.relative_to(DOCS).as_posix()
    for p in (DOCS / "examples" / "simpy-examples").glob("*.md")
    if p.name != "index.md"
)
SIMPY_EXAMPLE_SECTIONS = [
    "System",
    "SimPy and desflow Side by Side",
    "Run It",
    "Compare the Output",
    "Full Files",
    "Sources",
]


def test_there_is_a_page_for_each_simpy_example():
    assert len(SIMPY_EXAMPLE_PAGES) == 7


@pytest.mark.parametrize("page", SIMPY_EXAMPLE_PAGES)
def test_simpy_example_page_has_its_sections(page):
    """A SimPy example page has these sections in order, and Full Files has a tab for
    each form and one for SimPy's own file."""
    text = _text(page)
    assert _headings(text, 2) == SIMPY_EXAMPLE_SECTIONS
    full = text.split("\n## Full Files\n", 1)[1].split("\n## ", 1)[0]
    assert re.findall(r'^    === "([^"]+)"', full, re.M) == [*TABS, "SimPy"]
