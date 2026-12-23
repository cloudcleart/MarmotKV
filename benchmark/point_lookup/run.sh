#!/usr/bin/env bash
# Run from the repository root. Pass two release directories and a fresh output directory.
set -euo pipefail
mode=$1
output=$4
mkdir -p "$output"
for round in 1 2 3 4 5; do
    order="v0 v1"
    if (( round % 2 == 0 )); then order="v1 v0"; fi
    for version in $order; do
        bin=$2
        if [[ $version == v1 ]]; then bin=$3; fi
        dest="$output/$version-$round"
        echo "$mode $version $round"
        case "$mode" in
            workload)
                "$bin/benchmark" --config benchmark/configs/smoke.toml \
                    --benchmarks ycsb-a,ycsb-b,ycsb-c,ycsb-e,ycsb-f,twitter-c48,twitter-c52 \
                    --num-entries 100000 --num-operations 100000 --scan-operations 10000 \
                    --output-dir "$dest" > "$dest.log" 2>&1
                ;;
            large)
                "$bin/benchmark" --config benchmark/configs/smoke.toml \
                    --benchmarks ycsb-c,twitter-c52 \
                    --num-entries 1000000 --num-operations 1000000 \
                    --output-dir "$dest-large" > "$dest-large.log" 2>&1
                ;;
            micro)
                "$bin/memtable_read" > "$dest.mem"
                "$bin/point_lookup" > "$dest.point"
                "$bin/block_cache" > "$dest.cache"
                ;;
            *) exit 2 ;;
        esac
    done
done
