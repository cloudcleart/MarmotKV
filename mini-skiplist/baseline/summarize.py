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
print("| 条目数 | 插入顺序 | 写入 万条/s | 随机命中 ns/次 | 全表遍历 ms | 整表销毁 ms |")
print("|---:|:---|---:|---:|---:|---:|")
for n in sizes:
    for order, label in [("sorted", "顺序"), ("random", "随机")]:
        rows = [r for r in timing if int(r["n"]) == n and r["order"] == order]
        rate = n * 1e5 / med(rows, "insert_ns")
        get = med(rows, "get_ns") / n
        scan = med(rows, "iter_ns") / 1e6
        drop = med(rows, "drop_ns") / 1e6
        print(f"| {n:,} | {label} | {rate:.1f} | {get:.1f} | {scan:.3f} | {drop:.3f} |")

print("\n| 条目数 | 存活堆内存 MiB | 字节/条 | 分配及重分配次数 |")
print("|---:|---:|---:|---:|")
for n in sizes:
    rows = [r for r in memory if int(r["n"]) == n]
    live = med(rows, "live_bytes")
    calls = med(rows, "allocation_calls")
    print(f"| {n:,} | {live / 2**20:.3f} | {live / n:.2f} | {calls:,} |")
