# MarmotKV 点查回归报告 · Phase 6

**8 线程热点读吞吐达到原来的 7.31 倍，P99 从 139.58 降至 9.38 μs。** 首次遍历与部分 YCSB 负载的尾延迟仍有回退。

## 关键结果

优化前 `8597d9e` → 优化后 `15a7269`，使用默认 Moka。macOS arm64，8 核，Rust 1.89.0，Release。每个场景交替运行 5 轮，表中取各版中位数，变化按未舍入值计算。

| 场景 | 吞吐（万次/秒） | 吞吐变化 | P99（μs） | P99 变化 |
|---|---:|---:|---:|---:|
| MemTable，4 线程 | 392.25 → 586.09 | +49.4% | 3.33 → 1.21 | -63.8% |
| 热点 SST，8 线程 | 43.99 → 321.53 | +630.9% | 139.58 → 9.38 | -93.3% |
| 缓存压力，8 线程 | 38.01 → 87.10 | +129.1% | 184.08 → 51.79 | -71.9% |
| 4 KiB 首次遍历 | 25.50 → 28.69 | +12.5% | 4.54 → 7.58 | +67.0% |
| 4 KiB 重复遍历 | 28.25 → 189.34 | +570.2% | 4.00 → 2.42 | -39.6% |
| YCSB-C，10 万 | 37.00 → 71.12 | +92.2% | 4.75 → 6.21 | +30.7% |
| YCSB-C，100 万 | 21.93 → 29.59 | +35.0% | 17.887 → 15.295 | -14.5% |
| Twitter C52，100 万 | 173.81 → 224.31 | +29.1% | 2.75 → 1.17 | -57.6% |
| YCSB-E，1 万 | 5.78 → 5.54 | -4.2% | 37.34 → 49.34 | +32.1% |

- **首次遍历的 P99** 在 5 轮中均升高，重复遍历均降低。测试未清空系统页缓存。热点集为 256 块，容量压力集为 4096 块，两者缓存均配置为 1024 块。
- **10 万条 YCSB-C 的 P99** 每轮都升高，A/B/F 的 P99 中位数也升高了 17%–24%。百万条 YCSB-C 虽然 P99 中位数下降，但仅 2 轮更低，结束时 L0 文件数在 0–2 之间，尚不能认定尾延迟稳定改善。Twitter C52 前 20% 用于预热。

## 回归结论

- 工作区 190 项测试和 8 项文档测试通过，格式检查、Check 与 Clippy 通过。跳表额外通过 Loom 8 项和 Miri 61 项。
- Moka、quick_cache 分别搭配默认写入、并行写入和组提交，6 组各通过 117 项测试。[并发测试](../../mini-lsm/tests/point_read_concurrency.rs) 共通过 30 次，覆盖普通与事务读、覆盖写、删除、刷盘、压缩和重开。
- 23 个专项场景、9 个负载与规模组合共 320 条记录。90 条负载记录全部校验通过，同场景的请求摘要、操作数、命中、未命中和扫描条数一致。

[查看 Phase 0–5 实验记录](HISTORY.md)

<details>
<summary>复测方法</summary>

在仓库根目录按[基准说明](../README.zh-CN.md)准备 Tranco、Twitter C48 和 C52。以下命令使用当前的基准程序，分别从两个提交构建引擎。原始数据、可执行文件与汇总表都在临时目录。按 `v0`、`v1` 目录区分版本，运行器的 Git 字段来自调用目录。

```bash
set -euo pipefail
suite=benchmark/point_lookup
d=$(mktemp -d)
for v in v0 v1; do
    ref=8597d9e
    if [[ $v == v1 ]]; then ref=15a7269; fi
    mkdir "$d/$v"
    git archive "$ref" | tar -x -C "$d/$v"
    bash "$suite/build.sh" "$d/$v"
done
for mode in micro workload large; do
    bash "$suite/run.sh" "$mode" "$d/v0/target/release" "$d/v1/target/release" "$d/runs"
done
python3 "$suite/collect.py" "$d/runs" "$d/results"
cat "$d/results/medians.csv"
```

并发测试每组完整回归时执行一次，再单独运行四次。测试同时覆盖普通和可串行化模式。

```bash
cargo test --locked --workspace --all-targets
for f in default quick-cache parallel-write parallel-write,quick-cache group-commit group-commit,quick-cache; do
    cargo test --locked -p mini-lsm --features "$f"
    for i in 1 2 3 4; do
        cargo test --locked -p mini-lsm --features "$f" --test point_read_concurrency
    done
done
```

本机编译 RocksDB 时采用[仓库的 macOS 头文件设置](../scripts/run_benchmark.sh)，并链接同版本 10.4.2 的本地静态库。跳表检查按 [CI 配置](../../.github/workflows/skiplist-miri.yml) 运行，固定的 nightly-2025-02-28 还需在 Miri 的 `RUSTFLAGS` 中追加 `-Zcrate-attr=feature(let_chains)`。

</details>
