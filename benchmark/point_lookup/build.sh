#!/usr/bin/env bash
# Build from an isolated source tree with the same benchmark harness as this checkout.
set -euo pipefail
src=$1
benches=(memtable_read point_lookup block_cache)
for name in "${benches[@]}"; do
    cp "mini-lsm/benches/$name.rs" "$src/mini-lsm/benches/"
    if ! grep -Fqx "name = \"$name\"" "$src/mini-lsm/Cargo.toml"; then
        printf '\n[[bench]]\nname = "%s"\nharness = false\n' "$name" >> "$src/mini-lsm/Cargo.toml"
    fi
done
cd "$src"
# Prevent a shared Cargo target directory from reusing another revision's executable.
export CARGO_TARGET_DIR="$PWD/target"
cargo build --locked --release -p benchmark --no-default-features --features marmotkv
for name in "${benches[@]}"; do
    cargo bench --locked -p mini-lsm --no-default-features --bench "$name" --no-run --message-format=json |
        python3 -c 'import json, sys, shutil
for item in list(map(json.loads, sys.stdin)):
    if item.get("executable") and item["target"]["name"] == sys.argv[1]:
        shutil.copy(item["executable"], "target/release/" + sys.argv[1])
        break
else:
    sys.exit("missing bench executable")' "$name"
done
