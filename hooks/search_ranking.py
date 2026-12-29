"""Ranks the pages of the site's search, and adds words that readers type.

The search counts how often a word stands in a section, so a long generated page or an
old changelog entry comes before the page that explains the subject. `RANK` lowers such
pages. `WORDS` gives a page words that a reader types and the page seldom uses. The
results show them as labels under the page's title. A page with a word comes first in
every search that has it, so a word must be right for that page on its own: "mining",
not "process mining", which would put the page first for "process" too.
"""

from mkdocs.exceptions import PluginError

# The start of a page's path, and its weight. A page that is not listed has 1.
RANK = {
    "about/changelog.md": 0.2,
    "about/upgrading-to-1.0.md": 0.3,
    "about/compatibility.md": 0.5,
    "ai/": 0.7,
    "examples/": 0.6,
    "reference/api/": 0.1,
    "reference/simpy/simpy-compatibility.md": 0.2,
}

WORDS = {
    "ai/plugin.md": ["Claude"],
    "build-a-model/build-from-your-data/packing-line.md": ["mining"],
    "generate-and-send-data/related-records/change-state-over-time.md": ["SCD"],
    "generate-and-send-data/related-records/link-orders-to-customers.md": ["foreign"],
    "build-a-model/when-things-happen/opening-hours-and-rush-times.md": ["shift"],
    "learn/concepts/queueing-basics.md": ["Erlang"],
    "server/api.md": ["Swagger", "OpenAPI"],
    "server/browser-ui.md": ["animation"],
    "server/backup-upgrade-monitoring.md": ["webhook"],
    "build-a-model/build-from-your-data/discover-a-model.md": ["conformance"],
    "run-a-study/compare-designs/run-experiments.md": ["sensitivity"],
    "run-a-study/compare-designs/search-and-calibrate.md": ["optimize", "calibrate"],
    "run-live/speed-and-pacing.md": ["factor"],
}


def on_nav(nav, config, files):
    """Stops the build when a page or folder named above does not exist.

    Args:
        nav: The site's navigation.
        config: The MkDocs config.
        files: The files of the site.

    Returns:
        The navigation, unchanged.

    Raises:
        PluginError: If an entry of `RANK` or `WORDS` matches no page.
    """
    paths = [file.src_uri for file in files.documentation_pages()]
    unknown = [n for n in RANK if not any(path.startswith(n) for path in paths)]
    for name in [*unknown, *(name for name in WORDS if name not in paths)]:
        raise PluginError(f"hooks/search_ranking.py names no page: {name}")
    return nav


def on_page_markdown(markdown, page, config, files):
    """Gives a page its weight and its words, which the search plugin reads.

    Args:
        markdown: The page's text.
        page: The page.
        config: The MkDocs config.
        files: The files of the site.

    Returns:
        The text, unchanged.
    """
    path = page.file.src_uri
    for start, weight in RANK.items():
        if path.startswith(start):
            page.meta["search"] = {"boost": weight, **(page.meta.get("search") or {})}
    if path in WORDS:
        page.meta["tags"] = WORDS[path]
    return markdown
