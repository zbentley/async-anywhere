#!/usr/bin/env bash

set -euo pipefail

# https://stackoverflow.com/questions/59895
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )

pushd "$SCRIPT_DIR"/..
git status
version=$(uv version | grep -oP '(?<=async-anywhere )v?(.*)$')
if [[ -n "$version" ]]; then
  echo "found version: $version"
  git tag -a v$version -m v$version -f
  echo "push with: git push --force origin v$version"
else
  echo "no version found; doing nothing"
fi
