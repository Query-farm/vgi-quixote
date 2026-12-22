#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
revision=$(cat upstream/quixote-revision)
if [ ! -d .quixote ]; then
    git clone --filter=blob:none --no-checkout https://github.com/kenn-io/quixote.git .quixote
    git -C .quixote checkout --detach "$revision"
fi
if [ "${1:-}" = --upstream ]; then
    shift
    catalog=$(cat upstream/catalog-revision)
    for commit in "$revision" "$catalog"; do
        if ! git -C .quixote cat-file -e "$commit^{commit}" 2>/dev/null; then
            git -C .quixote fetch --no-tags https://github.com/kenn-io/quixote.git "$commit"
        fi
    done
    # Merge in Git's object database. Never apply the provider patch or change the checkout.
    tree=$(git -C .quixote merge-tree --write-tree "$revision" "$catalog") || {
        echo "Unable to merge Quixote $revision with catalog PR $catalog: $tree" >&2
        exit 1
    }
    src="$PWD/build/catalog-$tree"
    if [ ! -d "$src" ]; then
        mkdir -p build
        tmp=$(mktemp -d "$PWD/build/catalog.XXXXXX")
        trap 'rm -rf "$tmp"' EXIT
        git -C .quixote archive "$tree" > "$tmp/source.tar"
        mkdir "$tmp/src"
        tar -xf "$tmp/source.tar" -C "$tmp/src"
        mv "$tmp/src" "$src"
    fi
    VGI_BUILD_DIR=build/upstream ./scripts/configure-native.sh -Dengine="$src" -DVGI_UPSTREAM=ON "$@"
    cmake --build build/upstream --target vgi-sql table_source_test catalog_function_test vgi-test vgi-stall-test \
        --parallel "${JOBS:-5}"
    exit
fi
patch="$PWD/upstream/table-provider.patch"
if ! git -C .quixote merge-base --is-ancestor "$revision" HEAD; then
    echo "Update .quixote to include upstream commit $revision before building" >&2
    exit 1
fi
if ! git -C .quixote apply --check --reverse "$patch" 2>/dev/null; then
    if [ "$(git -C .quixote rev-parse HEAD)" != "$revision" ]; then
        echo "Expected Quixote $revision or a checkout with the provider patch" >&2
        exit 1
    fi
    git -C .quixote apply "$patch"
fi
VGI_BUILD_DIR=build/native ./scripts/configure-native.sh -Dengine="$PWD/.quixote" -DVGI_UPSTREAM=OFF "$@"
cmake --build build/native --target vgi-sql provider_test vgi-test vgi-stall-test --parallel "${JOBS:-5}"
