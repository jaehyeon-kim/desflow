#!/usr/bin/env bash
# Copies the prepared Python of this suite and the data into the run's workspace, then points its
# scripts at the copy. `make_suite.py` writes the prepared copy's path into python-path,
# beside the case folders; claude plugin eval runs this script by its full path, from
# the workspace, before the sandbox starts.
set -eu
prepared=$(cat "$(dirname "$0")/../python-path")
cp -R "$prepared" py
grep -l "$prepared/" py/bin/* | xargs sed -i '' "s|$prepared/|$PWD/py/|g"
cp "$(dirname "$0")/warehouse.jsonocel" .
