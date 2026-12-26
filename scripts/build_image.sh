#!/usr/bin/env bash
# Builds the server's image from a wheel of this commit, for the platform of this machine.
#
#   scripts/build_image.sh <tag> [wheel]
#
# Without a wheel it builds one. publish.yml passes the wheel that it then uploads to
# PyPI, so the image never waits for PyPI and holds the same files.
set -euo pipefail

tag=$1
wheel=${2:-}
root=$(cd "$(dirname "$0")/.." && pwd)
context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT

if [ -n "$wheel" ]; then
  cp "$wheel" "$context/"
else
  uv build --quiet --directory "$root" --wheel --out-dir "$context"
fi
uv export --quiet --directory "$root" --frozen --no-dev --extra all --no-emit-project \
  --no-hashes --output-file "$context/requirements.txt" > /dev/null
docker build --file "$root/docker/server/Dockerfile" --tag "$tag" "$context"
