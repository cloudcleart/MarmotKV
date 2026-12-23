#!/usr/bin/env bash
# Build from an isolated source tree with the same benchmark harness as this checkout.
set -euo pipefail
src=$1
cp mini-lsm/benches/{point_lookup,memtable_read}.rs "$src/mini-lsm/benches/"
if ! grep -q 'name = "point_lookup"' "$src/mini-lsm/Cargo.toml"; then
    printf '\n[[bench]]\nname = "point_lookup"\nharness = false\n' >> "$src/mini-lsm/Cargo.toml"
fi
cd "$src"
cargo build --locked --release -p benchmark --no-default-features --features marmotkv
for name in memtable_read point_lookup; do
    cargo bench --locked -p mini-lsm --no-default-features --bench "$name" --no-run --message-format=json |
        python3 -c 'import json, sys, shutil
for item in list(map(json.loads, sys.stdin)):
    if item.get("executable") and item["target"]["name"] == sys.argv[1]:
        shutil.copy(item["executable"], "target/release/" + sys.argv[1])
        break
else:
    sys.exit("missing bench executable")' "$name"
done
