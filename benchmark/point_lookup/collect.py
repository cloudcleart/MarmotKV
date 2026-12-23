"""Validate paired runs and preserve raw samples alongside per-version medians."""
import csv
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

runs, output = map(Path, sys.argv[1:])
metrics = ("ops_per_sec", "avg_us", "p50_us", "p95_us", "p99_us", "allocations")
workloads = set("ycsb-a ycsb-b ycsb-c ycsb-e ycsb-f twitter-c48 twitter-c52".split())
micro = set("""memtable_1 memtable_4 mem_hit mem_miss l0_newest l0_oldest l0_overlap
l0_miss level1 level2 snapshot_64 first_pass second_pass value_16 value_256 value_4096""".split())
suffixes = [".mem", ".point"]
# Historical Phase 0–2 runs have no block-cache benchmark.
if any(runs.glob("*.cache")):
    suffixes.append(".cache")
    micro.update("single_1 hot_1 hot_4 hot_8 pressure_1 pressure_4 pressure_8".split())
samples = defaultdict(list)
checks = {}
read_counts = {}
raw = []
points = []


def save(name, rows):
    with (output / name).open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


for number in range(1, 6):
    for version in ("v0", "v1"):
        base = runs / f"{version}-{number}"
        tag = dict(version=version, round=number)
        for suffix, expected in (("", workloads), ("-1m", {"ycsb-c", "twitter-c52"})):
            directory = base if not suffix else runs / f"{version}-{number}-large"
            path, = directory.glob("*/raw.csv")
            with path.open() as f:
                rows = list(csv.DictReader(f))
            if len(rows) != len(expected) or {r["workload"] for r in rows} != expected:
                raise ValueError(f"incomplete workload: {base}")
            for row in rows:
                name = row["workload"] + suffix
                if row["validation_status"] != "PASSED" or row["errors"] != "0":
                    raise ValueError(f"failed validation: {base} {name}")
                check = tuple(row[k] for k in ("sequence_digest", "operations", "hits", "misses", "scanned_entries"))
                if checks.setdefault(name, check) != check:
                    raise ValueError(f"mismatched workload: {base} {name}")
                raw.append({**tag, "case": name, **row})
                samples[name, version].append(row)

        seen = set()
        for suffix in suffixes:
            for line in base.with_suffix(suffix).read_text().splitlines():
                if not line.startswith(("readers=", "case=")):
                    continue
                row = dict(word.split("=") for word in line.split())
                name = row["case"] if "case" in row else "memtable_" + row["readers"]
                if name in seen:
                    raise ValueError(f"duplicate case: {base} {name}")
                seen.add(name)
                row["ops_per_sec"] = row["ops/s"]
                reads = row["reads"] if suffix != ".mem" else row.get("reads", "300000")
                if int(reads) <= 0 or read_counts.setdefault(name, reads) != reads:
                    raise ValueError(f"mismatched read count: {base} {name}")
                point = dict(**tag, case=name, reads=reads)
                point.update({key: row.get(key, "") for key in metrics})
                points.append(point)
                samples[name, version].append(point)
        if seen != micro:
            raise ValueError(f"unexpected cases: {base} {seen ^ micro}")

summary = []
for (name, version), rows in sorted(samples.items()):
    record = dict(case=name, version=version)
    for key in metrics:
        values = [float(row[key]) for row in rows if row.get(key)]
        record[key] = round(median(values), 3) if values else ""
    summary.append(record)

output.mkdir(parents=True, exist_ok=True)
save("workloads.csv", raw)
save("micro.csv", points)
save("medians.csv", summary)
