# MarmotKV 性能基线分析报告（Controlled 90 组实测）

> **原则声明**：本报告严格区分 **【实测数据】**（来自真实基准运行产生的 CSV 与快照）、**【代码分析结论】**（经源码核实的确切执行路径与参数差异）以及 **【待验证性能假设】**（需通过 Profiling 工具实证的推论）。所有图表均由真实 CSV 直接生成，未包含任何估算或模拟数据。

---

## 1. 实验环境与配置摘要 【实测数据】

- **Run ID**：`20261212_035446_controlled`
- **结果目录**：[benchmark/results/20261212_035446_controlled/](results/20261212_035446_controlled/)
  - 原始 90 组数据：[raw.csv](results/20261212_035446_controlled/raw.csv)
  - 汇总统计数据：[summary.csv](results/20261212_035446_controlled/summary.csv)
  - 引擎真实生效配置：[engine_configs.json](results/20261212_035446_controlled/engine_configs.json)
  - 运行环境快照：[environment.json](results/20261212_035446_controlled/environment.json)
- **硬件与系统**：Apple M1（8 核 ARM64）、8.0 GiB 物理内存、macOS Darwin 27.2.0
- **工具链与构建**：`rustc 1.89.0` / `cargo 1.89.0`、`--release` 优化构建
- **引擎版本**：
  - MarmotKV：`0.2.0`（本地仓库自研实现）
  - Fjall：`2.11.2`（`lsm-tree 2.10.4`）
  - RocksDB：`0.24.0`（`librocksdb-sys 0.17.3+10.4.2`）
- **数据集与控制参数**（`controlled.toml`）：
  - `N = 1,000,000`、`M = 1,000,000`、`scan_ops = 10,000`、`L = 100`、`key = 16B`、`value = 128B`（逻辑数据量 ≈ 144 MB，含内部时间戳/元数据 ≈ 160 MB）
  - `block_size = 4 KiB`、`memtable_size = 16 MiB`、`block_cache_size = 128 MiB`、`compression = disabled`、`kv_separation = disabled`、`compaction = leveled`、`bloom = 10 bits/key`、`wal = enabled`、`sync_per_write = false`、`threads = 1`、`seed = 42`
  - **执行规模**：`3 Engines × 6 Workloads × 5 Repetitions = 90 组`，每轮轮换引擎顺序，**全部 90/90 通过正确性校验（`PASSED`，0 Errors）**。

---

## 2. 核心实测结果总览 【实测数据】

### 2.1 吞吐量、带宽与延迟全表（5 轮有效中位数 + 合并直方图 Pooled P99）

| Workload | Engine | OPS (Median) | OPS CV | MB/s (Median) | Avg (µs) | P50 (µs) | P95 (µs) | P99 中位数 (µs) | P99 合并 (µs) | Max 最大值 (µs) | 写后排空耗时 (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **fillseq** | **MarmotKV** | **547,741.5** | 14.59% | **78.87** | 1.72 | **1.00** | **1.54** | 17.55 | 18.13 | 67,633.2 | **0.679** |
| | Fjall | 205,132.2 | 22.78% | 29.54 | 4.78 | 3.92 | 6.38 | **12.13** | **12.75** | 34,308.1 | 0.160 |
| | RocksDB | 115,642.8 | 7.41% | 16.65 | 8.53 | 7.38 | 12.75 | 22.51 | 22.75 | **20,725.8** | **0.019** |
| **fillrandom** | **MarmotKV** | **338,806.1** | 17.56% | **48.79** | 2.83 | **2.00** | **4.13** | 17.92 | 19.76 | 46,825.5 | **1.169** |
| | Fjall | 153,950.9 | 24.67% | 22.17 | 6.38 | 5.21 | 8.58 | **15.29** | **14.54** | 91,488.3 | 0.162 |
| | RocksDB | 94,525.8 | 20.37% | 13.61 | 10.45 | 9.38 | 15.01 | 26.51 | 25.84 | **11,141.1** | **0.024** |
| **overwrite** | **MarmotKV** | **311,503.9** | 29.42% | **44.86** | 3.09 | **2.12** | **4.29** | 19.68 | 23.14 | 132,775.9 | **2.157** |
| | Fjall | 140,451.2 | 10.54% | 20.22 | 6.99 | 5.71 | 9.29 | **19.38** | **18.43** | 30,375.9 | 0.536 |
| | RocksDB | 94,346.9 | 10.22% | 13.59 | 10.47 | 9.29 | 15.67 | 31.26 | 36.06 | **24,641.5** | **0.026** |
| **readrandom** | **MarmotKV** | 122,257.3 | 8.87% | 17.61 | 8.05 | 7.13 | 10.42 | 14.63 | 15.42 | 66,289.7 | - |
| | **Fjall** | **262,682.3** | 16.67% | **37.83** | **3.69** | **2.33** | 10.63 | 18.30 | 18.02 | **10,592.3** | - |
| | RocksDB | 225,614.3 | **3.31%** | 32.49 | 4.30 | 3.67 | **7.71** | **10.67** | **10.42** | 17,006.6 | - |
| **readmissing** | **MarmotKV** | 506,128.2 | **3.92%** | 8.10 | 1.88 | 1.67 | 2.33 | 8.42 | 8.34 | **5,074.9** | - |
| | **Fjall** | **2,411,791.5** | 19.98% | **38.59** | **0.35** | **0.25** | **0.50** | **0.83** | **0.92** | 6,246.4 | - |
| | RocksDB | 1,076,107.5 | 20.04% | 17.22 | 0.84 | 0.75 | 1.00 | 3.67 | 3.50 | 12,861.4 | - |
| **scanrandom** | **MarmotKV** | **29,787.7** | 16.21% | **428.94** | **33.45** | **31.89** | **41.50** | **65.86** | **87.61** | 5,525.5 | - |
| | Fjall | 17,367.4 | 19.10% | 250.09 | 57.42 | 51.81 | 83.39 | 144.38 | 156.03 | **3,803.1** | - |
| | RocksDB | 17,226.1 | 57.06% | 248.06 | 57.88 | 53.22 | 79.68 | 147.84 | 509.95 | 229,113.9 | - |

*(注：`scanrandom` 的 `Entries/s` 中位数分别为：MarmotKV **2,978,772.5 entries/s**、Fjall **1,736,744.0 entries/s**、RocksDB **1,722,613.6 entries/s**。)*

### 2.2 相对性能比例（严格区分优劣方向）

- **吞吐比例** = `MarmotKV OPS / Baseline OPS`（**> 1.0× 表示 MarmotKV 吞吐更高**）
- **P99 延迟比例** = `MarmotKV P99 / Baseline P99`（**< 1.0× 表示 MarmotKV 尾延迟更低**）

| Workload | MarmotKV vs Fjall (OPS) | MarmotKV vs RocksDB (OPS) | MarmotKV vs Fjall (P99) | MarmotKV vs RocksDB (P99) | 可比性评级 |
|---|---:|---:|---:|---:|---|
| `fillseq` | **2.67×**（前台） | **4.74×**（前台） | 1.45×（更差） | 0.78× | 部分可比（WAL 缓冲 + 后台积压） |
| `fillrandom` | **2.20×**（前台） | **3.58×**（前台） | 1.17×（更差） | 0.68× | 部分可比（WAL 缓冲 + 后台积压） |
| `overwrite` | **2.22×**（前台） | **3.30×**（前台） | 1.02×（持平偏高） | 0.63× | 部分可比（WAL 缓冲 + 后台积压） |
| `readrandom` | **0.47×**（慢 2.15×） | **0.54×**（慢 1.85×） | 0.80× | 1.37×（更差） | 高度可比 |
| `readmissing` | **0.21×**（慢 4.77×） | **0.47×**（慢 2.13×） | **10.11×（显著更差）** | **2.30×（更差）** | 高度可比 |
| `scanrandom` | **1.72×** | **1.73×** | **0.46×** | **0.45×** | 部分可比（MarmotKV 索引常驻缓存外） |

### 2.3 可视化图表

![Throughput OPS](results/20261212_035446_controlled/charts/01_throughput_ops.png)

![Logical Bandwidth MB/s](results/20261212_035446_controlled/charts/02_bandwidth_mbs.png)

![Latency Distribution P50/P95/P99](results/20261212_035446_controlled/charts/03_latency_quantiles.png)

![Relative Performance vs Fjall](results/20261212_035446_controlled/charts/04_relative_vs_fjall.png)

![Relative Performance vs RocksDB](results/20261212_035446_controlled/charts/05_relative_vs_rocksdb.png)

---

## 3. 核心问题逐项深度分析

### Q1 & Q2：MarmotKV 的整体性能表现及与 Fjall / RocksDB 的差距

综合 6 类负载，MarmotKV 呈现出高度分化的性能画像：

1. **点查路径显著落后（最真实、最核心的短板）**：
   - `readmissing`：仅 **506.1k ops/s**，是 Fjall（2.41M ops/s）的 **21%**、RocksDB（1.08M ops/s）的 **47%**；P99 延迟达到 **8.42 µs**，比 Fjall（0.83 µs）高出 **10.1×**。
   - `readrandom`：仅 **122.3k ops/s**，是 Fjall（262.7k ops/s）的 **47%**、RocksDB（225.6k ops/s）的 **54%**；P50 延迟 **7.13 µs**，显著高于 Fjall（2.33 µs）与 RocksDB（3.67 µs）。
2. **范围扫描表现亮眼（1.72×–1.73× 领先）**：
   - `scanrandom`：达到 **29,788 scans/s**（**2.98M entries/s**、**428.94 MB/s**），P50 = 31.89 µs、P99 = 65.86 µs，全面领先 Fjall（17.4k scans/s，P99 = 144.4 µs）和 RocksDB（17.2k scans/s，P99 = 147.8 µs）。
3. **写路径前台 API 吞吐高，但存在“WAL 缓冲红利 + 后台排空欠账”**：
   - 仅看前台 API 吞吐，`fillseq` / `fillrandom` / `overwrite` 分别领先 Fjall 2.20×–2.67×、领先 RocksDB 3.30×–4.74×。
   - **但若计入写后后台 Flush/Compaction 排空时间**（`elapsed + post_drain_seconds`）：
     - 以 `overwrite`（Rep 1 实测）为例：MarmotKV 前台耗时 `3.610s`、后台排空耗时 **`2.157s`**（结束瞬间残留 `imm=3` 个未刷盘不可变 MemTable 且 `compaction_pending=true`），端到端整体吞吐从 `277k ops/s` 降至 **`173k ops/s`**（5 轮中位口径下由 `311.5k` 降至约 `186k ops/s`）；
     - 同期 Fjall 后台排空仅 `0.536s`（端到端 ~`130k ops/s`），RocksDB 几乎零积压，排空仅 `0.026s`（`imm=0`）。

### Q3：哪些 Workload 的差距最大？

按“公平可比且劣势最显著”排序：

1. **`readmissing`（最大差距）**：吞吐仅 Fjall 的 **0.21×**、RocksDB 的 **0.47×**；P99 延迟是 Fjall 的 **10.11×**、RocksDB 的 **2.30×**。即便 10-bit Bloom Filter 过滤掉了几乎全部磁盘 I/O，MarmotKV 单次空查仍耗时 `1.67 µs`（P50），而 Fjall 仅需 `0.25 µs`。
2. **`readrandom`（第二大差距）**：吞吐仅 Fjall 的 **0.47×**、RocksDB 的 **0.54×**；P50 延迟（7.13 µs）约是 Fjall（2.33 µs）的 3.1×、RocksDB（3.67 µs）的 1.9×。

### Q4：吞吐量与尾延迟之间是否存在明显权衡？

**存在非常清晰的权衡，且在实测数据中双向体现**：

1. **写负载（高前台吞吐 vs 显著更差的 P99/Max 尾延迟尖峰与高抖动）**：
   - 【实测数据】在 `fillseq` 中，MarmotKV 的 P50 仅 `1.00 µs`（仅为 Fjall `3.92 µs` 的 1/4），但 **P99 飙升至 `17.55 µs`（是 P50 的 17.5×，反超 Fjall 的 `12.13 µs` 达 1.45×）**，最大单次写延迟在 `fillseq` 达到 **67.6 ms**，在 `overwrite` 达到 **132.8 ms**（RocksDB 同场景 Max 仅 `24.6 ms`），且 `overwrite` 吞吐变异系数 `CV = 29.42%`（远高于 Fjall 的 `10.54%` 和 RocksDB 的 `10.22%`）。
   - 【代码分析结论】两重机制共同导致了该尖峰：
     1. 常规写入落入 8 KiB 用户态 `BufWriter`（[wal.rs:26,126](../mini-lsm/src/db/wal.rs#L26)），每约 50 次写入触发一次 `write()` 系统调用；
     2. 每当 MemTable 达到 `16 MiB`，前台写线程在 `try_freeze` → `force_freeze_memtable`（[write.rs:156-184](../mini-lsm/src/db/write.rs#L156-L184)）中**同步执行** `old_memtable.sync_wal()` + `MANIFEST sync_all()` + `sync_dir()` 三次磁盘同步，直接将毫秒级磁盘 fsync 延迟暴露给单次前台 `put()`。
2. **点查负载（`readrandom` 的 P99 与 Max 差异）**：
   - 【实测数据】MarmotKV 在 `readrandom` 上 P99 中位数（`14.63 µs`）略低于 Fjall（`18.30 µs`），但 **P50（`7.13 µs`）与 Avg（`8.05 µs`）是 Fjall 的 2–3×**，且 Max 延迟高达 **`66.3 ms`**（Fjall 为 `10.6 ms`，RocksDB 为 `17.0 ms`）。
   - 【代码分析结论】说明 MarmotKV 点查的绝大多数开销并非偶然 I/O 尖峰，而是**每次调用都会支付的固定 CPU / 锁 / 内存分配底噪**；同时 8 GiB 物理内存环境下缓存未命中时的块读与校验在偶发 OS I/O 调度下放大了 Max 尖峰。
3. **RocksDB 在 `scanrandom` 中的尾延迟现象**：
   - 【实测数据】RocksDB `scanrandom` 的 `P99(med) = 147.8 µs`，但 **`P99(pool) = 510.0 µs`**、`Max = 229.1 ms`、`CV = 57.06%`。这直观印证了本框架坚持区分“每轮 P99 中位数”与“合并样本 P99”的必要性：单轮长尾尖峰会被每轮中位数平滑，却会在 Pooled P99 中立即暴露。

### Q5：当前性能瓶颈诊断（严格区分代码事实与待验证假设）

#### A. 经源码核实的确定性瓶颈 【代码分析结论】

1. **点查路径过重（直接解释 `readmissing` 落后 4.77× 与 `readrandom` 落后 2.15×）**：
   - `LsmStorageInner::get`（[read.rs:58-61](../mini-lsm/src/db/read.rs#L58-L61)）每次点查均创建完整 `Transaction`：两次加锁 `mvcc.ts.lock()`（注册/注销 watermark reader）+ 堆分配 `Arc<SkipMap<Bytes, Bytes>>` 作为 `local_storage`（即使空事务只读一次！）。
   - `LsmStorageInner::get_with_ts`（[read.rs:63-134](../mini-lsm/src/db/read.rs#L63-L134)）**没有专用点查快速路径**，而是为单次点查构建整套迭代器树：`MemTable::scan`（`SkipMap::range` + `ouroboros` 自引用结构 + 拷贝 `KeyBytes` 上下界）→ `Vec<Box<MemTableIterator>>` → `MergeIterator` → `TwoMergeIterator` → `SstConcatIterator` → `LsmIterator`！
   - 即便 Bloom Filter 100% 拒绝了所有 SST（`readmissing`），仍完整执行了上述 Transaction 创建、Watermark 维护、MemTable 范围扫描与多层堆分配迭代器组装。
2. **WAL 语义差异与前台同步 Freeze 尖峰**：
   - [wal.rs:108-128](../mini-lsm/src/db/wal.rs#L108-L128) 中每次 `put_batch` 分配两个临时 `Vec<u8>`（`body` 和 `batch`），并写入 `BufWriter<File>` 而不 `flush()`；Freeze 时在前台线程同步执行 3 次 `sync_all`。
3. **固定 50ms 轮询且无写背压**：
   - [write.rs:257-276](../mini-lsm/src/db/write.rs#L257-L276) 和 [compaction.rs:481-506](../mini-lsm/src/db/compaction.rs#L481-L506) 中后台 Flush 与 Compaction 线程均采用 `50ms` 定时 ticker，每个 tick 最多刷 1 个 MemTable 或执行 1 次 Compaction；且前台 `try_freeze` 无任何写限速/停写保护，导致持续写入时 `imm_memtables` 积压（实测结束时残留 `imm=3`、`post_drain_seconds` 达 `2.16s`）。
4. **范围扫描为何反超 Fjall 与 RocksDB（含公平性说明）**：
   - 预加载稳态后 MarmotKV 全部 9 个 SST 位于单一底层 `L4`（`L0=0`），`scanrandom` 直接走零拷贝切片迭代（`&[u8]`），无 Fjall 2.11 迭代器的每条 `KvPair` 拥有权包装开销，也无 RocksDB 每条穿越 C++ FFI 边界的开销。
   - **但需同时注明**：MarmotKV 的 `BlockMeta` 与 `Bloom` 常驻 `SsTable` 堆内存而不计入 128 MiB `BlockCache` 预算，使其在 `scanrandom` 中有效数据块缓存命中率高于共享缓存配额的 Fjall。

#### B. 尚未实测证实的性能假设 【待验证性能假设】

以下推论需要通过下一步 CPU/内存/I/O Profiling 验证，暂不作为定论：

1. *假设 1*：在 `readrandom` 中，`moka::sync::Cache` 的并发哈希与维护开销 + `Block::decode` 时的 `Vec<u8>`/`Vec<u16>` 拷贝及每次块读 CRC32 计算，可能是除 `Transaction`/`LsmIterator` 之外的第二大 CPU 热点。
2. *假设 2*：在 `fillrandom` / `overwrite` 中，跨 MemTable 写入路径上 `crossbeam_skiplist::SkipMap` 的随机插入缓存未命中（L1/L2 cache miss）与每次 `put_batch` 内部两次 `Vec` 堆分配（`wal.rs`）共同贡献了大部分 CPU 耗时。
3. *假设 3*：`readrandom` 偶发 `66.3 ms` Max 延迟可能源于 8 GiB 宿主机上 OS Page Cache 回收/SSD 随机读排队，而非锁竞争（单线程场景下无多线程写锁争用）。

---

### Q6：下一步优先进行的 Profiling 清单

在修改任何存储引擎核心算法之前，建议按以下顺序采集精准 Profile 证据：

1. **CPU 火焰图（最高优先级）**：
   - 针对 `readmissing` 与 `readrandom` 运行 `cargo flamegraph` 或 macOS Instruments **Time Profiler**，精确量化 `Transaction::new`、`mvcc.ts.lock()`、`MemTable::scan`、`LsmIterator::new`、`moka::Cache::try_get_with` 与 `SsTableIterator::seek` 各自占用的 CPU 百分比。
2. **堆内存分配 Profile**：
   - 使用 macOS Instruments **Allocations**（或 `dhat-rs`），统计单次 `get()` 与 `put()` 的堆分配次数与字节数，定位高频小对象分配点（如 `Transaction::local_storage`、`Vec<Box<...>>`、`wal.rs` 临时 `Vec`）。
3. **系统调用与尾延迟根因追踪**：
   - 在 `fillseq` / `overwrite` 上使用 Instruments **System Trace**（或 `fs_usage`），将 `> 1ms` 的写延迟尖峰与 `fsync` / `fcntl(F_FULLFSYNC)` / `write` 系统调用时间轴对齐，验证 `67ms` / `132ms` Max 延迟的精确来源。
4. **Block Cache 命中率与物理 I/O 统计**：
   - 在 `readrandom` 与 `scanrandom` 中统计 `read_block_cached` 命中率及实际 `pread` 次数，验证假设 1 与假设 3。

---

### Q7：最值得优先尝试的优化方向（按预期收益/复杂度排序）

| 优先级 | 优化方向 | 预期改善目标 | 依据来源 |
|---|---|---|---|
| **P0** | **实现专用点查快速路径 `point_get`**：绕过 `LsmIterator` / `MergeIterator` / `TwoMergeIterator` / `ouroboros`，直接按 MemTable → Imm MemTables → L0 → Lower Levels（每层二分定位单个 SST）顺序查键，命中即返回 | 预计大幅缩小 `readmissing`（当前 0.21× Fjall）与 `readrandom`（当前 0.47× Fjall）差距 | 【代码分析结论】 |
| **P0** | **消除单次 `MiniLsm::get()` 的 `Transaction` 与 `SkipMap` 分配**：非事务单键读直接读取当前 `latest_commit_ts`（无需构造 `local_storage: Arc<SkipMap>`，甚至可通过原子读取或轻量读快照避免高频 `mvcc.ts` 互斥锁） | 直接削减每次 `get` 的锁与堆分配底噪 | 【代码分析结论】 |
| **P1** | **消除 WAL `put_batch` 临时双 `Vec` 分配 & 显式支持可配置的 WAL Flush 模式**：复用单缓冲区序列化记录；允许用户配置每写 OS Page Cache `flush()`（对齐 Fjall/RocksDB 进程崩溃持久化语义） | 降低写路径分配开销，并使写性能对比达到严格同级持久化语义 | 【代码分析结论】+【待验证假设 2】 |
| **P1** | **将 Flush / Compaction 调度从 50ms 轮询改为条件变量/Channel 事件驱动，并引入可控 Write Stall 背压与异步 Freeze 持久化** | 消除 `overwrite` 高达 `2.16s` 的后台排空积压与 `67–132 ms` 的前台 Freeze 尾延迟尖峰 | 【实测数据】+【代码分析结论】 |
| **P2** | **Block Cache 与 SST 块解码优化**：避免解码 `Block` 时多余字节拷贝，将 `BlockCache` 改为按真实字节加权（`moka::weigher`），并评估按块/按页零拷贝读取 | 提升 `readrandom` 缓存命中路径吞吐并使内存预算更精确 | 【待验证假设 1】 |

---

## 4. 总结

本阶段已成功建立起一套可复现、可审计、三引擎横向对标的存储引擎评测基础设施，并通过 18 组 Smoke 与 90 组 Controlled 实测获得了可信的性能基线。数据清晰表明：**当前 `marmotkv` 最具价值的性能优化入口不在写吞吐，而在点查路径（`readmissing` 与 `readrandom`）的固定 CPU/分配开销，以及写路径的后台调度与尾延迟控制。**
