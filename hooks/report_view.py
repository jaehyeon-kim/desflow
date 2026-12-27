"""Shows a `report` fence as a Markdown viewer shows the file, with real tables.

An experiment writes `report.md`. A page holds a part of it in a fence of the language
`report`, so scripts/record_blocks.py can still write it from a run, and the page shows it
in a frame, with a button that shows the text of the file instead. Its headings are not headings of the page, so the contents list and the search
leave them out.
"""

import hashlib
import html as escaping
import re

import markdown  # type: ignore[import-untyped]
from mkdocs_llmstxt import autoclean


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
        f'<div class="df-report"><div class="df-report__bar"><span>report.md</span>'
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
    fence = {"name": "report", "class": "df-report", "format": view}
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
