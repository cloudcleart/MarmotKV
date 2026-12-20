# LockFreeSkipList 接入存储引擎后的性能对照

2026-12-20，macOS arm64，8 个逻辑核心，Rust 1.89.0，Release 优化。基线为 `7abee84` 的 Crossbeam SkipMap，候选为当前工作区版本，包含 LockFreeSkipList、MemTable 直接点查、事务写集延迟初始化、下界并发修复及 Value 布局修复。两个版本均通过 MiniLsm 公开接口执行。

每个版本各跑 5 轮，每轮使用新的临时数据库。奇数轮先跑基线，偶数轮先跑候选。每轮统计单次操作的平均耗时与 P99（99% 的操作在该时间内完成），再分别取 5 轮的中位数。单位为微秒（μs），越低越好。变化率按（LockFree / Crossbeam − 1）× 100% 计算，负值表示耗时缩短。

本次比较的是两个完整引擎版本。读路径和事务初始化同时发生变化，因此不能将全部差异归因于跳表。

## 活跃 MemTable 读

预写 40,000 组 8 字节键和 8 字节值，开启 WAL，禁用压缩合并。测试在计时前断言活跃表非空、不可变表和 SST 数均为 0。每种并发度合计执行 300,000 次固定种子的随机命中查询，逐条检查值。单次耗时只计 get 调用，不含结果校验。

| 读线程 | Crossbeam 平均 | LockFree 平均 | 平均耗时变化 | Crossbeam P99 | LockFree P99 | P99 变化 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1.080 | 0.544 | -49.6% | 1.459 | 0.792 | -45.7% |
| 4 | 2.370 | 1.313 | -44.6% | 4.208 | 3.042 | -27.7% |

单线程和四线程的平均耗时、P99 均在 5 轮中持续低于基线。四线程 P99 波动较大，基线为 4.042–12.667 μs，候选为 2.458–6.500 μs。本组不涉及多写者竞争。

## 引擎混合负载和刷盘后读取

使用仓库 smoke 配置，单线程，种子 42，Zipf θ = 0.99，16 MiB MemTable，128 MiB 块缓存，Leveled Compaction，开启 WAL，关闭逐次同步。YCSB 使用 Tranco 域名，主组 10 万条，扫描组 1 万次请求，其余各 10 万次。Twitter c48 回放前 10 万条，前 20% 用于预热。另测 4 万条预加载、30 万次读取。共 60 次运行均通过校验，同一负载的请求摘要、命中数、未命中数和扫描条数一致。

| 负载 | Crossbeam 平均 | LockFree 平均 | 平均耗时变化 | Crossbeam P99 | LockFree P99 | P99 变化 |
|---|---:|---:|---:|---:|---:|---:|
| YCSB Load 写入 | 1.739 | 1.791 | +3.0% | 10.791 | 10.879 | +0.8% |
| YCSB A 读更新 | 3.362 | 1.731 | -48.5% | 10.583 | 9.879 | -6.7% |
| YCSB C 纯读，10 万条 | 4.356 | 3.634 | -16.6% | 7.211 | 6.459 | -10.4% |
| YCSB C 纯读，4 万条 | 3.819 | 3.452 | -9.6% | 6.375 | 5.795 | -9.1% |
| YCSB E 短扫描与插入 | 26.793 | 26.063 | -2.7% | 53.055 | 50.655 | -4.5% |
| Twitter c48 | 1.298 | 1.002 | -22.8% | 6.711 | 5.167 | -23.0% |

YCSB C 预加载后已刷盘，10 万条组有 2 个 L0 文件，4 万条组有 1 个，两组活跃表均为空。两组纯读的平均耗时均降低。YCSB Load 是唯一两项中位数均升高的负载，5 轮中有 4 轮平均耗时高于基线。Load 耗时只涵盖前台操作，后台排空另行计时。

本次没有测 RSS。MemTable 冻结仍按逻辑键值字节数触发。Arena 的历史值会保留到最后一个持有者释放跳表，长事务反复覆盖同一键时需要关注内存峰值。

## 单独复测 Value 布局改动

沿用上面的活跃 MemTable 基准。基线为已修复 `lower_bound_by`、仍使用 `#[repr(align(2))]` 的留存二进制，候选使用 `#[repr(C, align(2))]`。两版交替执行 20 轮，分别取中位数，单位为 μs。此组独立于上面的五轮对照。

| 读线程 | 修复前平均 | 修复后平均 | 平均耗时变化 | 修复前 P99 | 修复后 P99 | P99 变化 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 0.544 | 0.544 | 0.0% | 0.833 | 0.833 | 0.0% |
| 4 | 1.272 | 1.283 | +0.9% | 2.500 | 2.6035 | +4.1% |

四线程 P99 在 20 轮中有 12 轮升高。预写使用唯一内部键，主要读取内联初始值，无法从这组数据判断外部 Value 覆盖写的成本。

## 复现

在仓库根目录准备好 benchmark/datasets 下的 Tranco 和 Twitter c48 数据。基线版本需复制本次新增的 mini-lsm/benches/memtable_read.rs 文件及 mini-lsm/Cargo.toml 末尾的 [[bench]] 声明。两个版本按上述轮次顺序执行以下命令，保留各轮独立输出。

```sh
cargo bench --locked -p mini-lsm --no-default-features --bench memtable_read
cargo build --locked --release -p benchmark --no-default-features --features marmotkv
out=$(mktemp -d)
target/release/benchmark --config benchmark/configs/smoke.toml \
  --benchmarks ycsb-load,ycsb-a,ycsb-c,ycsb-e,twitter-c48 \
  --num-entries 100000 --num-operations 100000 --scan-operations 10000 \
  --output-dir "$out/main"
target/release/benchmark --config benchmark/configs/smoke.toml \
  --benchmarks ycsb-c --num-entries 40000 --num-operations 300000 \
  --scan-operations 10000 --output-dir "$out/read"
```

<details>
<summary>历史记录 · 首次接入时的五轮结果（μs）</summary>

当时尚未优化点查和事务初始化。该组与本次复测的机器负载不同，请在各组内比较。

| 读线程 | Crossbeam 平均 | LockFree 平均 | 平均耗时变化 | Crossbeam P99 | LockFree P99 | P99 变化 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 0.663 | 0.688 | +3.8% | 0.917 | 0.917 | 0.0% |
| 4 | 1.524 | 1.435 | -5.8% | 2.833 | 3.667 | +29.4% |


| 负载 | Crossbeam 平均 | LockFree 平均 | 平均耗时变化 | Crossbeam P99 | LockFree P99 | P99 变化 |
|---|---:|---:|---:|---:|---:|---:|
| YCSB Load 写入 | 1.148 | 1.186 | +3.3% | 7.211 | 7.211 | 0.0% |
| YCSB A 读更新 | 2.226 | 2.269 | +1.9% | 6.959 | 7.043 | +1.2% |
| YCSB C 纯读，10 万条 | 2.728 | 3.066 | +12.4% | 5.167 | 8.375 | +62.1% |
| YCSB C 纯读，4 万条 | 2.581 | 2.621 | +1.5% | 4.503 | 4.211 | -6.5% |
| YCSB E 短扫描与插入 | 17.229 | 17.320 | +0.5% | 39.615 | 39.263 | -0.9% |
| Twitter c48 | 1.016 | 1.000 | -1.6% | 4.791 | 4.335 | -9.5% |

</details>
