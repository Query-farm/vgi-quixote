#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
base=$(cat upstream/quixote-revision)
# Include committed changes and new files already added to the index.
patch=$(mktemp)
trap 'rm -f "$patch"' EXIT
git -C .quixote diff --check "$base"
git -C .quixote diff "$base" -- CMakeLists.txt include/quixote/table_provider.h \
    include/quixote/provider_sql.h src/table_provider.cc src/provider_sql.cc \
    tests/native/table_provider_test.cc docs/development-progress.md >"$patch"
git -C .quixote apply --reverse --check "$patch"
cat "$patch" > upstream/table-provider.patch
