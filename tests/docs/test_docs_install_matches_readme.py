"""The README and the docs Installation page give the same install commands.

GitHub and PyPI show the README, and the docs show the Installation page, so a reader
sees one or the other. The uv commands, the pip commands and the sentence on extras
must be the same in both. Only the Installation page has the table of extras.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _commands(text):
    """Every non-comment line of the bash blocks in the install section, and the extras line."""
    section = text[text.index("nstall") :]
    lines = []
    for block in re.findall(r"```bash\n(.*?)\n *```", section, re.S):
        lines += [line.strip() for line in block.split("\n") if line.strip()]
    extras = re.search(
        r"Connectors and input fitting are optional extras[^\n]*", section
    ).group(0)
    return lines, extras.rstrip(":.")


def test_readme_and_docs_install_the_same_way():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    docs = (ROOT / "docs" / "get-started" / "installation.md").read_text(
        encoding="utf-8"
    )
    readme = readme[readme.index("## Installation") :]
    readme = readme[: readme.index("\n## ")]
    # The Installation page runs an example between the install and the extras
    install = docs[docs.index("## Install the Package") : docs.index("Check that the")]
    extras = docs[docs.index("## Add Connectors and Tools") :]
    docs = install + extras[: extras.index("| Extra |")]
    assert _commands(readme) == _commands(docs)
