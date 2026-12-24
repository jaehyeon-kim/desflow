#!/usr/bin/env bash
# Builds this version of the docs and pushes it to gh-pages as `latest`. Run by the
# docs deploy of pipeline.yml, from a checkout with the full history, because mike
# pulls the gh-pages branch.
set -euo pipefail

# Configure Git for the bot commit
git config --global user.name "jaehyeon-kim"
git config --global user.email "1023748+jaehyeon-kim@users.noreply.github.com"

# The version string from pyproject.toml
VERSION=$(grep -m 1 '^version = ' pyproject.toml | cut -d '"' -f 2)
echo "Extracted version: $VERSION"

# The deploys of two pipeline.yml runs wait for each other in the docs-deploy
# group, but in the order they started, not by commit, and GitHub cancels the deploy
# that waits in the group when a newer one joins it. A run whose commit is no longer
# the head of main would replace newer docs as `latest`, and the head's own deploy may
# have been cancelled, so this run deploys the head of main instead. That head has not
# passed this run's checks, so it is built in strict mode first, as the head's own run
# would have done.
git fetch --quiet origin main
if [ "$(git rev-parse FETCH_HEAD)" != "$(git rev-parse HEAD)" ]; then
  echo "$(git rev-parse --short HEAD) is not the head of main ($(git rev-parse --short FETCH_HEAD)), so the head's docs are deployed."
  git checkout --quiet --detach FETCH_HEAD
  VERSION=$(grep -m 1 '^version = ' pyproject.toml | cut -d '"' -f 2)
  echo "Extracted version: $VERSION"
  DISABLE_MKDOCS_2_WARNING=true NO_MKDOCS_2_WARNING=1 \
    uv run --all-extras mkdocs build --strict --site-dir "$RUNNER_TEMP/strict-site"
fi

# The docs are deployed per minor version only, so a patch release replaces its
# minor's docs instead of adding a copy of the site: 1.0.1 replaces 1.0. No patch
# version is listed on the site.
DOCS_VERSION=$(echo "$VERSION" | cut -d . -f 1,2)
echo "Docs version: $DOCS_VERSION"

# Remove every patch name of this minor from gh-pages: a version of this minor
# deployed under its full version, and an alias of the minor other than
# `latest`. mike delete removes a version with its aliases, or only the alias
# it is given.
for old in $(uv run mike list --json | uv run python -c '
import json, sys
minor = sys.argv[1]
for v in json.load(sys.stdin):
    if v["version"] == minor:
        for a in v["aliases"]:
            if a != "latest":
                print(a)
    elif ".".join(v["version"].split(".")[:2]) == minor:
        print(v["version"])
' "$DOCS_VERSION"); do
  uv run mike delete "$old"
done

# Keep the docs of the newest 6 minor versions, this one included, because GitHub
# Pages publishes at most 1 GB. The docs of an older one can be built from its tag.
for old in $(uv run mike list --json | uv run python -c '
import json, sys
def key(name):
    return [int(part) for part in name.split(".")[:2]]
names = {v["version"] for v in json.load(sys.stdin)} | {sys.argv[1]}
print("\n".join(sorted(names, key=key, reverse=True)[6:]))
' "$DOCS_VERSION"); do
  uv run mike delete "$old"
done

# Deploy the minor version and tag it as 'latest'
uv run --all-extras mike deploy --update-aliases "$DOCS_VERSION" latest

# Set 'latest' as the default landing page when navigating to the root URL
uv run mike set-default latest

# GitHub Pages answers every missing path under the site with the 404.html
# at the root of gh-pages, but mike writes one into each version folder
# only. Copy this version's page to the root. Its links point at latest/,
# so it renders at any depth.
git worktree add "$RUNNER_TEMP/gh-pages" gh-pages
cp "$RUNNER_TEMP/gh-pages/$DOCS_VERSION/404.html" "$RUNNER_TEMP/gh-pages/404.html"
# Assistants look for llms.txt at the root of the site. Its links already
# point at latest/, so the copy works from there.
cp "$RUNNER_TEMP/gh-pages/$DOCS_VERSION/llms.txt" "$RUNNER_TEMP/gh-pages/llms.txt"
cp "$RUNNER_TEMP/gh-pages/$DOCS_VERSION/llms-full.txt" "$RUNNER_TEMP/gh-pages/llms-full.txt"
# Each version folder holds its own copy of every image. Store the images of
# the versions other than latest once, in a folder they share, so the site
# stays under the 1 GB that Pages publishes, and shrink their PNGs. The script fails,
# and nothing is pushed, when the site is still larger than 800 MB.
sudo apt-get update -q && sudo apt-get install -y --no-install-recommends pngquant
uv run python scripts/pages_images.py "$RUNNER_TEMP/gh-pages" --compress
git -C "$RUNNER_TEMP/gh-pages" add -A
git -C "$RUNNER_TEMP/gh-pages" diff --cached --quiet || git -C "$RUNNER_TEMP/gh-pages" commit -m "Root 404 page and llms.txt from $DOCS_VERSION, and shared images of the older versions"
# mike commits to the local gh-pages branch (after updating it from the remote),
# so everything above goes out in one push and starts one Pages build.
git -C "$RUNNER_TEMP/gh-pages" push origin gh-pages
