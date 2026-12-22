#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ -z "${VGI_TEST_WORKER:-}" ]; then
    if [ "$(uname -s)" = Darwin ]; then
        export CFLAGS="${CFLAGS:-} -D_DARWIN_C_SOURCE"
    fi
    worker_src="${VGI_C_SOURCE_DIR:-../vgi-c}"
    if ! grep -Fqx '#define VGI_PROTOCOL_VERSION "3.4.0"' "$worker_src/include/vgi/generated/protocol.h"; then
        echo "Expected the VGI 3.4.0 reference worker in $worker_src" >&2
        exit 1
    fi
    cmake -S "$worker_src" -B build/worker -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DVGI_BUILD_TESTS=OFF
    cmake --build build/worker --target vgi-example-worker --parallel "${JOBS:-5}"
    VGI_TEST_WORKER="$PWD/build/worker/example-worker/vgi-example-worker"
fi
if [ "${1:-}" = --upstream ]; then
    shift
    dir=build/upstream
    ./scripts/build.sh --upstream "-DVGI_TEST_WORKER=$VGI_TEST_WORKER"
else
    dir=build/native
    ./scripts/build.sh "-DVGI_TEST_WORKER=$VGI_TEST_WORKER"
fi
exec ctest --test-dir "$dir" --output-on-failure --no-tests=error "$@"
