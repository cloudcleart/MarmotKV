#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

# On macOS, if stale C headers exist under /usr/local/include, Apple Clang searches
# /usr/local/include before Xcode SDK libc++ headers, breaking C++17 builds (librocksdb-sys).
if [[ "$(uname -s)" == "Darwin" ]]; then
  export CPPFLAGS=""
  export LDFLAGS=""
  export CC="/usr/bin/clang"
  export CXX="/usr/bin/clang++"
  SDK_PATH="$(xcrun --show-sdk-path)"
  CLANG_RES_DIR="$("$CXX" --print-resource-dir)"
  if [[ -f /usr/local/include/math.h || -f /usr/local/include/stddef.h ]]; then
    export CXXFLAGS="-nostdinc -isystem ${SDK_PATH}/usr/include/c++/v1 -isystem ${CLANG_RES_DIR}/include -isystem ${SDK_PATH}/usr/include"
  fi
fi

ENGINE="${ENGINE:-all}"
CONFIG="${CONFIG:-benchmark/configs/smoke.toml}"
EXTRA_ARGS=("$@")

echo "==> Building release benchmark binary..."
cargo build --release -p benchmark

echo "==> Running benchmark: engine=${ENGINE}, config=${CONFIG}"
cargo run --release -p benchmark -- \
  --engine "${ENGINE}" \
  --config "${CONFIG}" \
  ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
