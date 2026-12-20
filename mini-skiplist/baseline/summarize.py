"""Print medians for one complete skip list benchmark run."""
import csv
import sys
from pathlib import Path
from statistics import median

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent


def read(name):
    with (root / name).open() as source:
        return list(csv.DictReader(source))


def med(rows, field):
    if sorted(int(row["run"]) for row in rows) != [1, 2, 3, 4, 5]:
        raise ValueError(f"Expected five samples for {field}")
    return median(int(row[field]) for row in rows)


timing = read("timing.csv")
memory = read("memory.csv")
sizes = (10_000, 100_000, 1_000_000)
has_p99 = bool(timing) and "insert_p99_ns" in timing[0]
if has_p99:
    print("| 条目数 | 插入顺序 | 写入 均/P99 (ns) | 随机命中 均/P99 (ns) | 全表遍历 ms | 整表销毁 ms |")
    print("|---:|:---|---:|---:|---:|---:|")
    for n in sizes:
        for order, label in [("sorted", "顺序"), ("random", "随机")]:
            rows = [r for r in timing if int(r["n"]) == n and r["order"] == order]
            ins_avg = med(rows, "insert_ns") / n
            ins_p99 = med(rows, "insert_p99_ns")
            get_avg = med(rows, "get_ns") / n
            get_p99 = med(rows, "get_p99_ns")
            scan = med(rows, "iter_ns") / 1e6
            drop = med(rows, "drop_ns") / 1e6
            print(
                f"| {n:,} | {label} | {ins_avg:.1f} / {ins_p99:.0f} | {get_avg:.1f} / {get_p99:.0f} | {scan:.3f} | {drop:.3f} |"
            )
else:
    print("| 条目数 | 插入顺序 | 写入平均 ns/次 | 随机命中平均 ns/次 | 全表遍历 ms | 整表销毁 ms |")
    print("|---:|:---|---:|---:|---:|---:|")
    for n in sizes:
        for order, label in [("sorted", "顺序"), ("random", "随机")]:
            rows = [r for r in timing if int(r["n"]) == n and r["order"] == order]
            ins_avg = med(rows, "insert_ns") / n
            get_avg = med(rows, "get_ns") / n
            scan = med(rows, "iter_ns") / 1e6
            drop = med(rows, "drop_ns") / 1e6
            print(f"| {n:,} | {label} | {ins_avg:.1f} | {get_avg:.1f} | {scan:.3f} | {drop:.3f} |")

print("\n| 条目数 | 存活堆内存 MiB | 字节/条 | 分配及重分配次数 |")
print("|---:|---:|---:|---:|")
for n in sizes:
    rows = [r for r in memory if int(r["n"]) == n]
    live = med(rows, "live_bytes")
    calls = med(rows, "allocation_calls")
    print(f"| {n:,} | {live / 2**20:.3f} | {live / n:.2f} | {calls:,} |")
