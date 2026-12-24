"""Stores each image of the older docs versions once, in a folder they share.

mike gives every version of the docs its own folder, so an image that did not change
between versions is published once per version. GitHub Pages packs the site with
`tar --dereference`, so a symlink would be published as a full copy too. This script
moves each image of every version except the one aliased `latest` to
`shared-images/<hash>.<ext>` at the root of the site, named by a hash of its content,
and rewrites the links to it in that version's pages. An unchanged image keeps its
hash, so all versions link to one file; a changed image gets a new hash, so each
version still shows its own.

The `latest` version keeps its images in place, because pages outside it (the 404 page
at the root) link to `/desflow/latest/...`. It is rewritten when the next version
replaces it as `latest`.

It then deletes each shared image that no version names any more, and fails when the
site that Pages would publish is larger than `LIMIT_MB`.

    python scripts/pages_images.py <gh-pages worktree> [--compress]

With `--compress`, each PNG it stores is shrunk with pngquant (`--quality 70-95`),
which must be installed. The `latest` version keeps its images as they are.

An image stays in place when any page of the site links to it by an absolute or root
path, when a page of another version links to it by a relative path, or when a page of
its version still names it after the rewrite, such as a link the rewrite could not
read. Links and file suffixes are matched without regard to case, and a
percent-encoded link is decoded before it is resolved.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote

SHARED = "shared-images"
# GitHub Pages publishes at most 1 GB
LIMIT_MB = 800
IMAGE_SUFFIXES = (".png", ".gif", ".jpg", ".jpeg", ".webp")
# Pages, the Markdown copies of pages, and llms-full.txt link to images
PAGE_SUFFIXES = (".html", ".md", ".txt", ".css")
# Files searched for an image's name before the image is deleted
TEXT_SUFFIXES = (*PAGE_SUFFIXES, ".json", ".js", ".xml", ".map")
# Measured on the 1.0.0rc2 charts and diagrams: 20.7 MB to 6.8 MB
PNGQUANT_OPTIONS = ("--quality", "70-95", "--skip-if-larger")
# pngquant exits with 98 when the result would be larger and 99 when the quality
# would fall below 70; the file is then left as it was
PNGQUANT_KEPT = (0, 98, 99)
# A link in an attribute, a srcset, a CSS url() or a Markdown image
_LINK = re.compile(
    r"(?<=[\"'(\s=,])([^\"'()\s<>,]{1,300}\.(?:png|gif|jpe?g|webp))(?=[?#\"')\s,])",
    re.IGNORECASE,
)
# Any text that ends like an image file name, for the check before deleting. A file
# name may hold a space, a parenthesis or a comma, so the text runs back to a slash or
# a quote and `_spellings` lists the names it may end with.
_NAME = re.compile(r"[^\"'<>/\\]{1,300}\.(?:png|gif|jpe?g|webp)\b", re.IGNORECASE)
_NAME_STARTS = " (),=`}"
_IMAGE_END = re.compile(r"\.(?:png|gif|jpe?g|webp)\b")
# The name `_store` gives an image
_SHARED_NAME = re.compile(r"[0-9a-f]{16}\.(?:png|gif|jpe?g|webp)")


def _is_relative(link):
    return "://" not in link and not link.startswith(("/", "data:"))


def _resolve(page, link):
    return Path(os.path.normpath(page.parent / unquote(link)))


def _versions_to_rewrite(site):
    versions = json.loads((site / "versions.json").read_text())
    return [v["version"] for v in versions if "latest" not in v["aliases"]]


def _files(folder, suffixes):
    return [
        p for p in folder.rglob("*") if p.suffix.lower() in suffixes and p.is_file()
    ]


def _images(folder):
    return {
        p
        for p in folder.rglob("*")
        if p.suffix.lower() in IMAGE_SUFFIXES and p.is_file() and not p.is_symlink()
    }


def _absolute_links(site):
    """Returns every link to an image by an absolute or root path, on any page."""
    return {
        unquote(link)
        for page in _files(site, PAGE_SUFFIXES)
        for link in _LINK.findall(page.read_text(errors="ignore"))
        if not _is_relative(link)
    }


def _relative_links(site):
    """Returns each relative link to an image as the page and the file it reaches."""
    return [
        (page, _resolve(page, link))
        for page in _files(site, PAGE_SUFFIXES)
        for link in _LINK.findall(page.read_text(errors="ignore"))
        if _is_relative(link)
    ]


def _pinned(site, version, absolute_links, relative_links):
    """Returns the images of a version that a page links to by an absolute path, or
    that a page of another version links to by a relative path."""
    marker = f"/{version}/"
    folder = site / version
    by_root = {
        Path(os.path.normpath(folder / link.split(marker, 1)[1]))
        for link in absolute_links
        if marker in link
    }
    from_outside = {
        target
        for page, target in relative_links
        if folder in target.parents and folder not in page.parents
    }
    return by_root | from_outside


def _spellings(text):
    """Returns the file names that the text may hold, in lower case: what runs from the
    start of the text, or from each character that may separate a name from other
    words, to each place where an image suffix ends."""
    text = unquote(text).lower()
    starts = [0] + [at + 1 for at, char in enumerate(text) if char in _NAME_STARTS]
    ends = [match.end() for match in _IMAGE_END.finditer(text)]
    return {text[at:end] for end in ends for at in starts if at < end}


def _names_left(folder):
    """Returns the image file names the version's files still mention, in lower case."""
    return {
        spelling
        for page in _files(folder, TEXT_SUFFIXES)
        for name in _NAME.findall(page.read_text(errors="ignore"))
        for spelling in _spellings(name)
    }


def _compress(png):
    """Shrinks a PNG in place with pngquant, keeping it when pngquant cannot shrink it."""
    result = subprocess.run(
        ["pngquant", *PNGQUANT_OPTIONS, "--force", "--output", str(png), str(png)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode not in PNGQUANT_KEPT:
        raise RuntimeError(f"pngquant failed on {png}: {result.stderr.strip()}")


def _store(site, image, compress):
    """Copies an image into the shared folder under its hash and returns the copy.

    The hash is of the image as the version holds it, so the same image from two
    versions gets one copy whether or not that copy was compressed.
    """
    digest = hashlib.sha256(image.read_bytes()).hexdigest()[:16]
    shared = site / SHARED / f"{digest}{image.suffix.lower()}"
    if not shared.exists():
        shared.parent.mkdir(exist_ok=True)
        shutil.copyfile(image, shared)
        if compress and shared.suffix == ".png":
            _compress(shared)
    return shared


def _rewrite_page(page, moved):
    text = page.read_text(errors="ignore")

    def _swap(match):
        link = match.group(1)
        target = _resolve(page, link) if _is_relative(link) else None
        if target not in moved:
            return link
        # A link in a page uses "/" on every system, and relpath uses "\\" on Windows
        return Path(os.path.relpath(moved[target], page.parent)).as_posix()

    new = _LINK.sub(_swap, text)
    if new != text:
        page.write_text(new)


def rewrite_version(site, version, pinned, compress=False):
    """Moves one version's images to the shared folder and rewrites its links.

    Args:
        site: The root of the gh-pages worktree.
        version: The version folder to rewrite.
        pinned: The images that stay in place because a page links to them by an
            absolute or root path.
        compress: Whether to shrink each PNG it stores with pngquant.

    Returns:
        The images kept in place because a file of the version still names them.
    """
    folder = site / version
    images = _images(folder) - pinned
    moved = {image: _store(site, image, compress) for image in sorted(images)}
    for page in _files(folder, PAGE_SUFFIXES):
        _rewrite_page(page, moved)
    named = _names_left(folder)
    kept = sorted(image for image in moved if image.name.lower() in named)
    for image in moved.keys() - set(kept):
        image.unlink()
    return kept


def rewrite_site(site, compress=False):
    """Rewrites every version except the one aliased `latest`.

    Args:
        site: The root of the gh-pages worktree.
        compress: Whether to shrink each PNG it stores with pngquant.

    Returns:
        The images kept in place because a file of their version still names them.
    """
    absolute_links = _absolute_links(site)
    relative_links = _relative_links(site)
    kept = []
    for version in _versions_to_rewrite(site):
        pinned = _pinned(site, version, absolute_links, relative_links)
        kept += rewrite_version(site, version, pinned, compress)
    return kept


def delete_unused(site):
    """Deletes the shared images that no file of a version names, which a version that
    was removed has left.

    Args:
        site: The root of the gh-pages worktree.

    Returns:
        The names of the deleted images.
    """
    images = {path.name: path for path in (site / SHARED).glob("*")}
    used = set()
    for page in _files(site, TEXT_SUFFIXES):
        used.update(_SHARED_NAME.findall(page.read_text(errors="ignore")))
    unused = sorted(images.keys() - used)
    for name in unused:
        images[name].unlink()
    return unused


def published_sizes(site):
    """Returns the bytes Pages publishes for each entry at the root of the site. A
    symlink counts as the copy it is published as.

    Args:
        site: The root of the gh-pages worktree.
    """
    sizes = {}
    for entry in site.iterdir():
        if entry.name == ".git":
            continue
        files = [entry] if entry.is_file() else entry.resolve().rglob("*")
        sizes[entry.name] = sum(p.stat().st_size for p in files if p.is_file())
    return sizes


def _main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("site", type=Path, help="the gh-pages worktree")
    parser.add_argument(
        "--compress", action="store_true", help="shrink each stored PNG with pngquant"
    )
    args = parser.parse_args()
    for image in rewrite_site(args.site, args.compress):
        print(f"kept, still named by its version: {image}", file=sys.stderr)
    print(f"deleted {len(delete_unused(args.site))} shared images no version uses")
    sizes = published_sizes(args.site)
    total = sum(sizes.values()) / 1024**2
    print(f"the site is {total:.0f} MB")
    if total > LIMIT_MB:
        print(f"that is more than the limit of {LIMIT_MB} MB:", file=sys.stderr)
        for name in sorted(sizes, key=sizes.__getitem__, reverse=True):
            print(f"  {name}: {sizes[name] / 1024**2:.0f} MB", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_main())
