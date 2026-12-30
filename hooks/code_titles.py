"""Shows only the name of a file as the title of a code block.

In the Markdown of a page a title is the path in the repository, with the section after a
colon, such as `docs/snippets/yaml/shop.yaml:arrivals`. The tests of the docs compare the
block with that file. A reader saves it as `shop.yaml` and has no use for the rest.
"""

import re

_TITLE = re.compile(
    r"^(?P<fence> *(?:`{3,}|~{3,})[^\n]*?title=\")"
    r"(?:docs|examples|tests|scripts)/(?:[^\"/\n]+/)*(?P<name>[^\"/:\n]+)(?::[^\"\n]*)?\"",
    re.M,
)


def with_names(text):
    """The text of a page, with the name of the file as the title of each code block.

    Args:
        text: The Markdown of the page.
    """
    return _TITLE.sub(r'\g<fence>\g<name>"', text)


def on_page_markdown(markdown, **kwargs):
    """Shortens the titles before the page is built.

    Args:
        markdown: The Markdown of the page.
        kwargs: What else MkDocs gives, which is not used.
    """
    return with_names(markdown)
