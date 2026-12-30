"""The CLI pages, one per command, and the help of each command."""

import re
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple

# The Rich tags of the Examples lists, which the plain help would print as text
_MARKUP = re.compile(r"\[/?(?:bold|dim|underline|cyan| )+\]")


def _help_text(command: Any, name: str, parent: Any = None) -> Tuple[str, Any]:
    """The help Click prints for `command`, without Rich's boxes, and its context.

    The context is made as a run makes it, without running the command, so each
    option's default is resolved; the width is fixed so the page does not depend
    on the terminal that builds it.
    """
    command.rich_markup_mode = None
    # Before the wrapping, which could break a tag over two lines
    if command.epilog:
        command.epilog = _MARKUP.sub("", command.epilog)
    context = command.make_context(
        name, [], parent=parent, resilient_parsing=True, terminal_width=80
    )
    return _MARKUP.sub("", context.get_help()), context


def commands(command: Any, path: str, parent: Any = None) -> Iterator[Tuple[str, str]]:
    """Each command path under `command`, with its help, in the order help lists them.

    Args:
        command: The Click command or group.
        path: The command path, such as `desflow examples`.
        parent: The parent's Click context, or None for the top command.

    Yields:
        Tuple[str, str]: Each command path and its help text.
    """
    text, context = _help_text(command, path.split(" ")[-1], parent)
    yield path, text
    for name in getattr(command, "commands", {}):
        yield from commands(command.commands[name], f"{path} {name}", context)


# The folder of the pages, each written by hand up to its help
_PAGES = Path(__file__).resolve().parents[2] / "docs" / "cli"


def _pages(found: List[Tuple[str, str]]) -> List[Tuple[str, List[Tuple[str, str]]]]:
    """Each command directly below `desflow`, with it and the commands below it and
    their help."""
    pages: List[Tuple[str, List[Tuple[str, str]]]] = []
    for path, text in found:
        if path.count(" ") > 1:
            pages[-1][1].append((path, text))
        else:
            pages.append((path, [(path, text)]))
    return pages


def _group(command: Any) -> str:
    """The heading under which `desflow --help` lists a command."""
    return str(command.rich_help_panel)


def cli_overview() -> str:
    """The commands in the groups of `desflow --help`, and that help, as the Command
    Line page shows them. The page holds a copy, which `test_gen_pages.py` compares
    with this.
    """
    from typer.main import get_command

    from desflow.cli import app

    top: Any = get_command(app)
    groups = {name: _group(one) for name, one in top.commands.items()}
    found = list(commands(top, "desflow"))
    rows: Dict[str, List[str]] = {}
    for path, text in found[1:]:
        words = path.split(" ")[1:]
        if len(words) > 2:
            continue
        # A group or a command below another has its section on that one's page
        link = f"{words[0]}.md" + (f"#desflow-{'-'.join(words)}" if words[1:] else "")
        summary = text.split("\n\n")[1].strip()
        # A summary such as <dest>/<name>/ would read as HTML tags in a table
        cell = " ".join(summary.split()).replace("<", "&lt;").replace(">", "&gt;")
        rows.setdefault(groups[words[0]], []).append(f"| [`{path}`]({link}) | {cell} |")
    help_lines = [f"    {line}".rstrip() for line in found[0][1].split("\n")]
    return "\n".join(
        [
            "| Command | What it does |",
            "|---|---|",
            *(
                line
                for group, lines in rows.items()
                for line in (f"| **{group}** | |", *lines)
            ),
            "",
            '??? example "The help of `desflow`"',
            "",
            "    ```text",
            *help_lines,
            "    ```",
        ]
    )


def cli_pages() -> Dict[str, str]:
    """The CLI pages: `cli/<command>.md` for each command directly below `desflow`.

    Each is a page of `docs/cli/`, where the comment `<!-- help: <command> -->` gives
    way to that command's help, as Click prints it. A command that no comment names
    follows the group it is in, one heading level below it. The help of `desflow`
    itself is on the Command Line page, from `cli_overview`.
    """
    from typer.main import get_command

    from desflow.cli import app

    found = list(commands(get_command(app), "desflow"))
    pages: Dict[str, str] = {}
    for path, below in _pages(found[1:]):
        name = path.split(" ")[1]
        page = (_PAGES / f"{name}.md").read_text(encoding="utf-8")
        marked = {sub for sub, _ in below if f"<!-- help: {sub} -->" in page}
        if path not in marked:
            raise ValueError(f"docs/cli/{name}.md needs the line <!-- help: {path} -->")
        blocks: Dict[str, List[str]] = {}
        for sub, text in below:
            fence = ["```text", text, "```"]
            if sub in marked:
                blocks[sub] = fence
                continue
            group = next(
                m for m in sorted(marked, reverse=True) if f"{sub} ".startswith(f"{m} ")
            )
            level = "##" if group == path else "###"
            blocks[group] += ["", f"{level} {sub}", "", *fence]
        for sub, lines in blocks.items():
            mark = f"<!-- help: {sub} -->"
            if page.count(mark) != 1:
                raise ValueError(f"docs/cli/{name}.md needs the line {mark} once")
            page = page.replace(mark, "\n".join(lines))
        pages[f"cli/{name}.md"] = page
    return pages
