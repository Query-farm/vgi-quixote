#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
rpc=${VGI_RPC_SOURCE_DIR:-"$PWD/../vgi-rpc-c++"}
if [ "$(uname -s)" = Darwin ]; then
  llvm=${LLVM_PREFIX:-/opt/homebrew/opt/llvm}
  export CC="$llvm/bin/clang" CXX="$llvm/bin/clang++"
  export CXXFLAGS="-nostdinc++ -isystem $llvm/include/c++/v1"
  export LDFLAGS="-L$llvm/lib/c++ -Wl,-rpath,$llvm/lib/c++"
fi
if [ -f "$rpc/vcpkg/scripts/buildsystems/vcpkg.cmake" ] && [ -d "$rpc/build/vcpkg_installed" ]; then
 set -- "-DCMAKE_TOOLCHAIN_FILE=$rpc/vcpkg/scripts/buildsystems/vcpkg.cmake" "-DVCPKG_INSTALLED_DIR=$rpc/build/vcpkg_installed" -DVCPKG_MANIFEST_MODE=OFF "$@"
fi
cmake -S . -B "${VGI_BUILD_DIR:-build/native}" -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE="-O2 -g0 -DNDEBUG" -DVGI_RPC_SOURCE_DIR="$rpc" "$@"
