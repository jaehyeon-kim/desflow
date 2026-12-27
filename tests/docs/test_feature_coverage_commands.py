"""Every command and option runs on the Command Line page and has a reference page, a
place in the skill and a README line, and every command is used on a page that
teaches with it. feature_lists.py says how the features are read."""

import re

import pytest
from feature_lists import COMMANDS, DOCS, README, SKILL, SKILL_TEXT, gen_pages

_BASH = re.compile(r"^( *)```bash\n(.*?)\n\1```$", re.S | re.M)
# The commands of `desflow remote` need a server, so another page uses them, and
# test_docs_server.py runs that page
_REMOTE = "desflow remote "


def _run_lines():
    """The command lines of the Command Line pages, each split into words."""
    return [
        line.removeprefix("(umask 077; set -C; ").split()
        for page in sorted((DOCS / "cli").glob("*.md"))
        for _, block in _BASH.findall(page.read_text(encoding="utf-8"))
        for line in map(str.strip, block.splitlines())
        if line.startswith(("desflow", "(umask 077; set -C; desflow"))
    ]


def _path_of(words):
    """The command path a command line runs, such as `desflow examples get`."""
    path = "desflow"
    for word in words[1:]:
        if f"{path} {word}" not in COMMANDS:
            break
        path = f"{path} {word}"
    return path


def _groups():
    """The commands that only hold others, and print their help when run alone."""
    return {c for c in COMMANDS if any(o.startswith(f"{c} ") for o in COMMANDS)}


def test_every_remote_command_and_option_is_on_the_page_of_the_server():
    text = (DOCS / "server" / "from-a-terminal.md").read_text(encoding="utf-8")
    blocks = re.findall(r"^```bash title=\S+\n(.*?)\n```$", text, re.S | re.M)
    words = " ".join(blocks).replace("\\\n", " ").split("desflow remote ")
    used = {_path_of(["desflow", "remote", *line.split()]) for line in words}
    remote = {name for name in COMMANDS if name.startswith(_REMOTE)}
    assert remote - _groups() - used == set()
    # An option means the same in each command that has it, so one use is enough
    options = {option for name in remote for option in COMMANDS[name]}
    typed = {word for line in words for word in line.split()}
    assert options - typed == set()


@pytest.mark.parametrize(
    "command", sorted(c for c in COMMANDS if not f"{c} ".startswith(_REMOTE))
)
def test_every_command_and_option_runs_on_the_command_line_page(command):
    lines = [words for words in _run_lines() if _path_of(words) == command]
    assert lines, f"{command}: no command line on a page of docs/cli"
    used = {word.split("=")[0] for words in lines for word in words}
    missing = [name for name in COMMANDS[command] if name not in used]
    assert not missing, f"{command}: no command line uses {missing}"


@pytest.mark.parametrize("command", sorted(COMMANDS))
def test_every_command_has_a_reference_a_skill_line_and_a_readme_line(command):
    if command == "desflow":
        # Its help is on the Command Line page, which test_gen_pages.py checks
        assert "Usage: desflow [OPTIONS]" in gen_pages().cli_overview()
        return
    name = "-".join(command.split(" ")[1:])
    if command.startswith(_REMOTE):
        name = "remote"
    assert f"cli/{name}.md" in gen_pages().cli_pages()
    assert f"`{command}" in SKILL_TEXT, f"{command}: not in the skill"
    top = " ".join(command.split(" ")[:2])
    assert f"`{top}`" in README, f"{top}: not in the README"


def test_every_option_is_in_the_skill():
    """The skill's CLI reference lists every option of every command."""
    cli = (SKILL / "references" / "cli.md").read_text(encoding="utf-8")
    missing = [
        f"{command} {name}"
        for command, names in COMMANDS.items()
        for name in names
        if not re.search(
            rf"(?<![\w-]){re.escape(name)}\b",
            cli.split(f"## `{command}`\n")[1].split("\n## ")[0],
        )
    ]
    assert not missing, missing


# The sections whose pages use a command where its output answers the page's question
_TEACHING = (
    "learn/first-model",
    "learn/inputs",
    "learn/shop-logic",
    "learn/studies",
    "learn/running-live",
    "user-guide",
    "how-to",
    "integrations",
    "server",
    "ai",
    "gallery",
)


@pytest.mark.parametrize("command", sorted(COMMANDS.keys() - _groups() - {"desflow"}))
def test_every_command_is_used_beyond_the_command_line_page(command):
    """A command shown only on Command Line is easy to miss, so one other page of the
    tutorials, the User Guide, the How-To, Integrations, Server and AI Assistants pages
    or the examples uses it too."""
    used = re.compile(re.escape(command) + r"(?![\w-])")
    pages = [
        page
        for section in _TEACHING
        for page in (DOCS / section).rglob("*.md")
        if page != DOCS / "cli" / "index.md"
        and used.search(page.read_text(encoding="utf-8"))
    ]
    assert pages, f"{command}: used only on the Command Line page"
