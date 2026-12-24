#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ ! -d .quixote ]; then
    git clone --filter=blob:none --no-checkout https://github.com/kenn-io/quixote.git .quixote
fi
if [ "${1:-}" = --fork ]; then
    shift
    revision=$(cat upstream/fork-revision)
    dir=build/fork
    upstream=OFF
    tests=provider_test
    patch="$PWD/upstream/table-provider.patch"
    src="$PWD/build/fork-$revision-$(git hash-object "$patch")"
else
    dir=build/native
    if [ "${1:-}" = --upstream ]; then
        shift
        dir=build/upstream
    fi
    revision=$(cat upstream/quixote-revision)
    upstream=ON
    tests="table_source_test catalog_function_test scalar_function_test"
    src="$PWD/build/quixote-$revision"
fi
# Extract the exact pin without changing a developer's Quixote checkout.
if [ ! -d "$src" ]; then
    if ! git -C .quixote cat-file -e "$revision^{commit}" 2>/dev/null; then
        git -C .quixote fetch --no-tags https://github.com/kenn-io/quixote.git "$revision"
    fi
    mkdir -p build
    tmp=$(mktemp -d "$PWD/build/engine.XXXXXX")
    trap 'rm -rf "$tmp"' EXIT
    git -C .quixote archive "$revision" > "$tmp/source.tar"
    mkdir "$tmp/src"
    tar -xf "$tmp/source.tar" -C "$tmp/src"
    if [ "$upstream" = OFF ]; then
        (cd "$tmp/src" && patch -s -p1 < "$patch")
    fi
    mv "$tmp/src" "$src"
fi
VGI_BUILD_DIR="$dir" ./scripts/configure-native.sh -Dengine="$src" -DVGI_UPSTREAM="$upstream" "$@"
cmake --build "$dir" --target vgi-sql $tests vgi-test vgi-stall-test --parallel "${JOBS:-5}"
