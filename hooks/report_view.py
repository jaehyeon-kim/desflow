"""Shows the Markdown in a fence as a Markdown viewer shows it, with real tables.

An experiment writes `report.md`, and other commands print or write Markdown too. The page
shows it in a frame, with a button that shows its text instead. Its headings are not
headings of the page, so the contents list and the search leave them out.

A page needs no mark for it: a `text` fence that holds a Markdown table becomes one, and so
does each `markdown` fence. The language `report` asks for it where no table tells. A
`title` names the file, or says that it is the output of a command.
"""

import hashlib
import html as escaping
import re

import markdown  # type: ignore[import-untyped]
from mkdocs_llmstxt import autoclean


_FENCE = re.compile(
    r"^(?P<indent> *)(?P<ticks>`{3,}|~{3,})(?P<space> *)(?P<language>(?:[\w-]+(?![\w-]*=))?)(?P<rest>[^\n]*)\n"
    r"(?P<body>.*?)^(?P=indent)(?P=ticks) *$",
    re.S | re.M,
)
# The line below the names of the columns
_TABLE = re.compile(r"^ *\|(?: *:?-+:? *\|)+ *$", re.M)


def with_reports(text):
    """The text of a page, with each fence that holds Markdown as a `report` fence.

    Args:
        text: The Markdown of the page.
    """

    def marked(fence):
        language = fence["language"]
        if language in ("markdown", "md") or (
            language in ("", "text") and _TABLE.search(fence["body"])
        ):
            head = f"{fence['indent']}{fence['ticks']}report {fence['rest'].strip()}\n"
            return f"{head}{fence['body']}{fence['indent']}{fence['ticks']}"
        return fence[0]

    return _FENCE.sub(marked, text)


def on_page_markdown(markdown, **kwargs):
    """Marks the Markdown on a page before the page is built.

    Args:
        markdown: The Markdown of the page.
        kwargs: What else MkDocs gives, which is not used.
    """
    return with_reports(markdown)


def only_title(language, inputs, options, attrs, md):
    """Takes the `title` of a fence, and refuses any other option."""
    options["title"] = inputs.pop("title", "Markdown")
    return not inputs


def view(source, language, css_class, options, md, **kwargs):
    """The frame of one fence, in the form pymdownx.superfences calls it."""
    html = markdown.markdown(source, extensions=["tables"])
    html = re.sub(r"<h[1-6]>", '<p class="df-report__heading">', html)
    html = re.sub(r"</h[1-6]>", "</p>", html)
    name = "report-" + hashlib.sha256(source.encode()).hexdigest()[:8]
    # Two radio buttons and CSS switch the view, so it needs no script
    choices = "".join(
        f'<input type="radio" name="{name}" id="{name}-{view}"{checked}>'
        f'<label for="{name}-{view}">{view.capitalize()}</label>'
        for view, checked in (("preview", " checked"), ("source", ""))
    )
    return (
        f'<div class="df-report"><div class="df-report__bar">'
        f"<span>{escaping.escape(options['title'])}</span>"
        f'{choices}</div><div class="df-report__body">{html}</div>'
        f'<div class="df-report__source" data-search-exclude><pre><code>'
        f"{escaping.escape(source)}\n</code></pre></div></div>"
    )


def on_config(config):
    """Adds the `report` fence to the fences the pages can use.

    Args:
        config: The MkDocs config.

    Returns:
        The config, with the fence set.
    """
    options = config.mdx_configs.setdefault("pymdownx.superfences", {})
    fence = {
        "name": "report",
        "class": "df-report",
        "format": view,
        "validator": only_title,
    }
    options["custom_fences"] = [*options.get("custom_fences", []), fence]
    return config


def preprocess(soup, output):
    """Prepares a page for its Markdown copy, which mkdocs-llmstxt makes for AI tools:
    of a report only the text stays, and each code tab begins with its name.

    Args:
        soup: The page.
        output: The path of the copy.
    """
    for part in soup.select(".df-report__bar, .df-report__body"):
        part.decompose()
    for tabs in soup.select(".tabbed-set"):
        labels = tabs.select_one(".tabbed-labels").find_all("label", recursive=False)
        content = tabs.select_one(".tabbed-content")
        blocks = content.find_all("div", class_="tabbed-block", recursive=False)
        for label, block in zip(labels, blocks, strict=True):
            name = soup.new_tag("strong")
            name.string = label.get_text() + ":"
            line = soup.new_tag("p")
            line.append(name)
            block.insert(0, line)
    autoclean(soup)
