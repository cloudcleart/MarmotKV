# MarmotKV 真实公开数据集性能分析报告

> **评测日期**：2026-12-14  
> **Git Commit**：`9670f63d1a05`（Release 构建，无引擎算法修改）  
> **测试环境**：Apple M1（8 cores, aarch64），8 GiB RAM，macOS Darwin 27.2.0，`rustc 1.89.0`  
> **对标引擎**：MarmotKV `0.2.0`（本地 `mini-lsm`） vs Fjall `2.11.2` vs RocksDB `0.24.0`（`librocksdb 10.4.2`）  
> **评测配置**：Controlled 模式（`block_size=4 KiB`、`memtable=16 MiB`、`block_cache=128 MiB`、`compression=disabled`、`kv_separation=disabled`、`compaction=leveled`、`wal=true`、`sync_per_write=false`、`bloom=10 bits/key`、`threads=1`、`seed=42`、`repetitions=3` 轮换引擎顺序）

本报告严格区分三类信息：
- **【实测数据】**：直接来自 `raw.csv` / `summary.csv` 的真实统计量（全部 90 组正式测试 100% `PASSED`，零数据错误）。
- **【代码分析结论】**：基于已阅读的本地源码（`mini-lsm`、`fjall 2.11.2`、`rocksdb`）得出的确定性机制分析。
- **【待验证性能假设】**：合理但尚未通过 CPU 火焰图 / 计数器实证的性能归因，作为下一步 Profiling 的优先输入。

---

## 一、核心结论速览

**【实测数据】** 在替换掉早期的均匀分布合成测试后，两套真实公开数据集（**Suite 1：Tranco Top 1M + YCSB A–F** 共 63 组；**Suite 2：Twitter 生产缓存 Trace 回放** 共 27 组）揭示了更加贴近生产环境的立体画像：

1. **真实热点访问下，MarmotKV 的点查差距显著收窄，但核心瓶颈依然清晰**：
   - 在 **YCSB-C（100% Zipfian 热点读）** 中，MarmotKV 达到 **251.2k ops/s**（为 Fjall 的 **0.49×**、RocksDB 的 **0.57×**），P99 延迟 **7.29 µs**（优于 Fjall 的 7.71 µs），但 P50（3.67 µs）仍是 Fjall（1.25 µs）的 **2.94×**。
   - 在 **YCSB-D（95% 读最新 / 5% 插入）** 中，最新数据集中在 Active MemTable，MarmotKV 跃升至 **358.3k ops/s**（Fjall 的 **0.80×**、RocksDB 的 **0.75×**）。
2. **倒排域名短范围扫描（YCSB-E）成为 MarmotKV 的亮眼优势项**：
   - MarmotKV 达到 **43.4k scans/s（2.11M entries/s，477.6 MB/s）**，**超越 Fjall 17%**（37.0k scans/s，1.80M entries/s），且 P99 尾延迟仅 **42.2 µs**（不到 Fjall 87.8 µs 的一半），接近 RocksDB（50.3k scans/s，P99 44.3 µs）。
3. **高冷读 / 小工作集生产缓存回放（Twitter c52 & c48）全面反超 RocksDB**：
   - **`twitter-c52`（92% 读 / 7% 写 / 1% 删，89.2% 读未命中）**：MarmotKV 达到 **1,135.1k ops/s**（P95 **1.25 µs** 全场最低，P99 **3.04 µs**），**领先 RocksDB 1.26×**（900.2k ops/s），达到 Fjall（1,271.4k ops/s）的 **0.89×**。
   - **`twitter-c48`（53% 读 / 47% 写，小对象高频换出）**：MarmotKV 达到 **474.8k ops/s**，**领先 RocksDB 1.40×**（339.0k ops/s），达到 Fjall（549.9k ops/s）的 **0.86×**。
4. **大对象持续重写入（Twitter c12，~80% 写，总逻辑数据 960 MB）暴露后台压实与无反压的致命短板**：
   - MarmotKV 前台吞吐 **111.6k ops/s（133.9 MB/s）** 表面与 Fjall（113.7k ops/s）持平，但测试结束时仍积压 `imm=4, L0=10..12` 且需额外 **7.44 s** 才能排空后台（计入排空后的真实整体吞吐骤降至 **54.8k ops/s**，仅 RocksDB 188.8k ops/s 的 **0.29×**）；同时 P99 飙升至 **41.1 µs**，Max 延迟达 **72.8–94.6 ms**。
5. **YCSB-F（50% 读 / 50% 读改写）差距最大**：
   - MarmotKV 仅 **88.4k ops/s**（Fjall 的 **0.41×**、RocksDB 的 **0.51×**），P99 延迟 **37.6 µs**（Fjall 的 **2.64×**），单次 RMW 同时叠加了点查事务开销与 MemTable 冻结同步 `fsync` 尖峰。

---

## 二、Suite 1：Tranco Top 1M + YCSB A–F 实测结果

**【实测数据】** 原始目录：[benchmark/results/tranco_ycsb_controlled](results/tranco_ycsb_controlled)（63/63 `PASSED`，1,000,000 条倒排域名，平均 Key 13 B / Value 212 B）。

### 2.1 吞吐量与带宽汇总（3 轮中位数）

| Workload | MarmotKV OPS | Fjall OPS | RocksDB OPS | MarmotKV / Fjall | MarmotKV / RocksDB | MarmotKV 后台排空 (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **YCSB-Load** (100% Insert) | **498,942** (113.0 MB/s) | 241,847 (54.8 MB/s) | 203,400 (46.1 MB/s) | **2.06×** *(注1)* | **2.45×** *(注1)* | **1.575 s** *(F: 0.144 s / R: 0.443 s)* |
| **YCSB-A** (50R / 50U) | 172,086 (41.9 MB/s) | **267,795** (65.3 MB/s) | 255,173 (62.2 MB/s) | 0.64× | 0.67× | 1.041 s *(F: 0.160 s / R: 0.162 s)* |
| **YCSB-B** (95R / 5U) | 227,209 (55.3 MB/s) | **403,631** (98.2 MB/s) | 387,268 (94.2 MB/s) | 0.56× | 0.59× | 0.108 s *(F: 0.552 s / R: 0.013 s)* |
| **YCSB-C** (100% Read) | 251,210 (61.2 MB/s) | **509,580** (124.1 MB/s) | 438,541 (106.8 MB/s) | 0.49× | 0.57× | 0.000 s |
| **YCSB-D** (95R / 5I Latest) | 358,282 (84.2 MB/s) | 446,572 (104.9 MB/s) | **477,141** (112.1 MB/s) | 0.80× | 0.75× | 0.120 s *(F: 0.596 s / R: 0.019 s)* |
| **YCSB-E** (95S / 5I, 20k ops) | 43,441 *(2.11M ent/s)* | 37,028 *(1.80M ent/s)* | **50,274** *(2.44M ent/s)* | **1.17×** | 0.86× | 0.072 s *(F: 0.530 s / R: 0.002 s)* |
| **YCSB-F** (50R / 50RMW) | 88,390 (32.3 MB/s) | **214,009** (78.2 MB/s) | 172,556 (63.0 MB/s) | 0.41× | 0.51× | 1.107 s *(F: 0.160 s / R: 0.140 s)* |

> **注 1（YCSB-Load 公平性口径）**：MarmotKV 在 `ycsb-load` 中受益于 8 KiB 用户态 `BufWriter` WAL 缓冲（非每条 `write()` 系统调用）以及无前景写入反压，前台耗时仅 2.00 s，但测试结束时积压 `imm=3, L0=2, compaction_pending=true`，需额外 1.575 s 完成排空。若按**前台 + 排空总耗时**计算整体吞吐，三引擎分别为：**MarmotKV 279.4k ops/s** vs **Fjall 233.7k ops/s** vs **RocksDB 186.6k ops/s**（仍领先但差距大幅收敛至 1.20× / 1.50×）。

### 2.2 延迟分位数汇总（单位：µs；区分 `P99(med)` 与合并 `P99(pool)`）

| Workload | Engine | P50 | P95 | P99 (med) | P99 (pool) | Max (max across 3 reps) | CV (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ycsb-load` | MarmotKV | **1.04** | **2.50** | **8.21** | **8.50** | 55,148.5 | 7.37 |
| `ycsb-load` | Fjall | 2.58 | 5.33 | 10.21 | 16.51 | 115,998.7 | 30.40 |
| `ycsb-load` | RocksDB | 4.13 | 6.58 | 9.84 | 10.50 | **15,638.5** | 4.58 |
| `ycsb-a` | MarmotKV | 3.42 | 14.88 | 21.34 | 20.88 | 46,006.3 | 3.63 |
| `ycsb-a` | Fjall | **2.33** | 7.92 | 12.26 | 12.50 | 44,662.8 | 3.31 |
| `ycsb-a` | RocksDB | 3.92 | **6.54** | **9.96** | **9.42** | **4,800.5** | 3.74 |
| `ycsb-b` | MarmotKV | 4.17 | 6.08 | **7.67** | **7.88** | 13,787.1 | 2.35 |
| `ycsb-b` | Fjall | **1.33** | 7.33 | 10.58 | 10.09 | **4,118.5** | 10.66 |
| `ycsb-b` | RocksDB | 1.54 | **5.58** | 8.96 | 9.09 | 43,876.4 | 19.11 |
| `ycsb-c` | MarmotKV | 3.67 | 5.33 | 7.29 | 7.13 | 4,436.0 | 5.51 |
| `ycsb-c` | Fjall | **1.25** | 6.17 | 7.71 | 7.63 | **2,168.8** | 3.33 |
| `ycsb-c` | RocksDB | 1.79 | **4.00** | **4.92** | **5.25** | 4,407.3 | 9.18 |
| `ycsb-d` | MarmotKV | 1.71 | 5.71 | 7.67 | 11.96 | 13,926.4 | 30.62 |
| `ycsb-d` | Fjall | 1.08 | 7.21 | 10.01 | 9.96 | 25,493.5 | 5.22 |
| `ycsb-d` | RocksDB | **1.00** | **5.21** | **7.00** | **7.29** | **1,096.7** | 6.37 |
| `ycsb-e` | MarmotKV | 23.09 | **36.38** | **42.24** | **52.86** | **2,447.4** | 23.40 |
| `ycsb-e` | Fjall | 23.76 | 57.18 | 87.81 | 94.40 | 2,517.0 | 9.69 |
| `ycsb-e` | RocksDB | **18.80** | 37.76 | 44.32 | 56.13 | 6,512.6 | 12.36 |
| `ycsb-f` | MarmotKV | 8.80 | 18.80 | 37.63 | 39.94 | 31,572.0 | 13.55 |
| `ycsb-f` | Fjall | **2.83** | **10.38** | **14.26** | **15.38** | **26,411.0** | 10.44 |
| `ycsb-f` | RocksDB | 4.83 | 11.42 | 25.42 | 112.51 | 329,252.9 | 48.20 |

### 2.3 Suite 1 可视化图表

![Tranco+YCSB Throughput OPS](results/tranco_ycsb_controlled/charts/01_throughput_ops.png)

![Tranco+YCSB Bandwidth MB/s](results/tranco_ycsb_controlled/charts/02_bandwidth_mbs.png)

![Tranco+YCSB Latency Quantiles](results/tranco_ycsb_controlled/charts/03_latency_quantiles.png)

![Tranco+YCSB Relative vs Fjall](results/tranco_ycsb_controlled/charts/04_relative_vs_fjall.png)

![Tranco+YCSB Relative vs RocksDB](results/tranco_ycsb_controlled/charts/05_relative_vs_rocksdb.png)

---

## 三、Suite 2：Twitter 生产缓存 Trace 回放实测结果

**【实测数据】** 原始目录：[benchmark/results/twitter_trace_controlled](results/twitter_trace_controlled)（27/27 `PASSED`，每集群 200k 预热 + 800k 正式回放 + 全量 Oracle 校验）。

### 3.1 三个真实集群的数据画像（基于 800,000 计时请求）

| 集群 | 唯一 Key 数 | 平均 Key / Value | 读命中 / 未命中（命中率） | 逻辑数据总量 | 工作负载特征 |
| --- | ---: | ---: | ---: | ---: | --- |
| **`twitter-c52`** | 255,333 | 22 B / 127 B | 79,470 / 657,289（**10.8%**） | 34.79 MB | 92% 读、极高冷读未命中率、极小工作集（仅 1 个 L0 SST） |
| **`twitter-c48`** | 757,740 | 44 B / 69 B | 16,245 / 404,845（**3.9%**） | 62.78 MB | 53% 读 / 47% 写、高基数小对象高频换出 |
| **`twitter-c12`** | 797,001 | 44 B / 1,013 B | 154,891 / 3,312（**97.9%**） | **960.17 MB** | 20% 读 / 80% 大对象写入（单值最高 20 KiB+），重度写放大 |

### 3.2 吞吐量、延迟与后台排空汇总（3 轮中位数）

| Workload | Engine | OPS (med) | MB/s | P50 (µs) | P95 (µs) | P99 (med) | P99 (pool) | Max (µs) | Post-Drain (s) | 排空后总 OPS | CV (%) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `twitter-c52` | MarmotKV | 1,135,150 | 49.36 | 0.71 | **1.25** | 3.04 | 3.04 | **837.1** | 0.099 | 995,700 | 1.93 |
| `twitter-c52` | Fjall | **1,271,408** | **55.29** | **0.54** | 2.12 | **2.88** | **2.88** | 9,789.4 | 0.160 | **1,013,800** | 2.27 |
| `twitter-c52` | RocksDB | 900,233 | 39.15 | 0.75 | 3.83 | 4.50 | 5.04 | 853.5 | **0.013** | 886,800 | 4.17 |
| `twitter-c48` | MarmotKV | 474,751 | 37.25 | **1.25** | 5.17 | 8.29 | 8.21 | 37,060.6 | 0.550 | 357,900 | 3.26 |
| `twitter-c48` | Fjall | **549,924** | **43.15** | 1.79 | **2.96** | **6.29** | **6.25** | 25,968.6 | 0.459 | **418,100** | 1.76 |
| `twitter-c48` | RocksDB | 338,992 | 26.60 | 2.96 | 5.17 | 7.79 | 7.88 | **9,306.1** | **0.013** | 337,200 | 3.14 |
| `twitter-c12` | MarmotKV | 111,594 | 133.94 | **1.00** | 16.09 | 41.09 | 39.26 | 94,634.0 | **7.442** | 54,754 | 14.40 |
| `twitter-c12` | Fjall | 113,694 | 136.46 | 2.38 | 10.84 | 23.05 | 23.50 | **77,987.8** | 1.538 | 93,300 | 4.45 |
| `twitter-c12` | RocksDB | **188,842** | **226.65** | 3.92 | **9.67** | **17.63** | **18.96** | 121,569.3 | **0.008** | **188,476** | 4.48 |

### 3.3 Suite 2 可视化图表

![Twitter Trace Throughput OPS](results/twitter_trace_controlled/charts/01_throughput_ops.png)

![Twitter Trace Bandwidth MB/s](results/twitter_trace_controlled/charts/02_bandwidth_mbs.png)

![Twitter Trace Latency Quantiles](results/twitter_trace_controlled/charts/03_latency_quantiles.png)

![Twitter Trace Relative vs Fjall](results/twitter_trace_controlled/charts/04_relative_vs_fjall.png)

![Twitter Trace Relative vs RocksDB](results/twitter_trace_controlled/charts/05_relative_vs_rocksdb.png)

---

## 四、深入原因剖析：代码级证据与性能权衡

### 1. 为什么 MarmotKV 在 `ycsb-c` / `ycsb-b` / `ycsb-f` 落后，却在 `twitter-c52` 跑出 113.5 万 OPS？

- **【代码分析结论】** 在 [mini-lsm/src/db/read.rs](../mini-lsm/src/db/read.rs#L58-L63) 中，MarmotKV 每次 `get()` 都会调用 `mvcc().new_txn()` 创建一个完整事务（2 次 `mvcc.ts.lock()` + 分配 `Arc<SkipMap>` 局部写集），随后在 `get_with_ts()` 中需要逐层查找 MemTable、immutable MemTables 与各层 SSTable。
- **【实测数据对比】**
  - 在 **`twitter-c52`** 中，工作集极小（仅 `active_mem=9.2 MiB + L0=1`，L1–L4 全空），89.2% 的读请求直接被 Active MemTable 查空 + 单个 L0 SST 的 10-bit Bloom Filter 拦截，省去了 Block Cache 查找、Block 解码和多层迭代，且没有 RocksDB 跨 C++ FFI 的固定开销，因此跑出 **1.14M ops/s（P50 0.71 µs）**，超过 RocksDB 26%。
  - 在 **`ycsb-c`**（100 万 Key，~15 个 SST 分布在 L0/L3/L4）中，所有 100 万次读请求均为命中读，必须穿透 Block Cache 解码 4 KiB Block 并走完整 `Transaction` + `LsmIterator` 路径，因此 P50 从 0.71 µs 抬升至 **3.67 µs**（是 Fjall 1.25 µs 的 **2.94×**）。
  - 在 **`ycsb-f`**（50% Read + 50% Read-Modify-Write）中，每次 RMW 需要先做一次完整点查（~4 µs）再做一次写入（并频繁触发 MemTable 冻结），双重叠加使 MarmotKV 跌至 **88.4k ops/s（0.41× Fjall）**。

### 2. 为什么 MarmotKV 在 `ycsb-e` 短范围扫描中反超 Fjall 17%？

- **【实测数据】** `ycsb-e` 中 MarmotKV 达到 **43.4k scans/s（2.11M entries/s，P99 42.2 µs）**，领先 Fjall（37.0k scans/s，P99 87.8 µs）。
- **【代码分析结论】**
  1. 一次 `ycsb-e` 扫描平均读取 ~48.6 条连续倒排域名记录（平均每次扫描搬运 ~11 KB 数据），原本按次分摊的 `new_txn()` 固定开销被 48 次条目迭代充分摊薄。
  2. MarmotKV 的 `BlockIterator` 对 4 KiB 原始有序块顺序推进，配合 `MergeIterator` 二叉堆合并，在 Tranco 倒排域名这种高度局部聚集（同一 TLD/主域名紧密相邻于同一个或相邻 2 个 Data Block）的场景下顺序遍历效率极高。

### 3. 为什么 `twitter-c12` 重写入下 MarmotKV 出现 7.44 秒后台积压与 94 ms 尾延迟尖峰？

- **【实测数据】** `twitter-c12` 80 万次计时操作写入了 **960.17 MB** 逻辑数据（每轮触发约 50–60 次 16 MiB MemTable 冻结）。MarmotKV 结束时 `imm=4, L0=10..12, L3=23..28, L4=13..14, compaction_pending=true`，排空耗时 **7.442 s**（超过前台执行时间 7.169 s 本身！），P99 **41.1 µs**，Max **94.6 ms**；相比之下 RocksDB 前台跑出 **188.8k ops/s** 且排空仅 **0.008 s**。
- **【代码分析结论】**
  1. **前台同步 `fsync` 阻塞**：[mini-lsm/src/db/write/flush.rs](../mini-lsm/src/db/write/flush.rs#L87) 中 `force_freeze_memtable()` 在前台写线程直接执行 `wal.sync_all()` + `MANIFEST sync_all()` + `sync_dir()`。在 `twitter-c12` 高频冻结（每 ~16 MiB 一次，共 ~60 次）下，直接制造了 41 µs 的 P99 与 72–94 ms 的 Max 延迟毛刺。
  2. **单线程 50 ms 轮询调度**：[mini-lsm/src/db/compaction.rs](../mini-lsm/src/db/compaction.rs) 硬编码 1 个 Flush 线程 + 1 个 Compaction 线程，采用 50 ms 定时轮询而非事件唤醒（Condvar/Channel），大对象高写放大场景下单个线程完全追不上前台写入速度。
  3. **缺少写入反压**：当 `imm` 堆积到 4 个、L0 堆积到 12 个时，前台依然全速写入，导致读放大（`twitter-c12` 中 20% 读请求需扫描 10+ 个 L0 SST）进一步恶化，拖累 P95/P99。

### 4. 吞吐量与尾延迟的权衡观察

- **【实测数据】** MarmotKV 呈现出鲜明的 **"低 P50、高 Max"** 特征：
  - 在 `twitter-c12` 中，MarmotKV 的 P50 延迟仅 **1.00 µs**（全场最低，远优于 Fjall 2.38 µs 和 RocksDB 3.92 µs），因为 8 KiB 用户态 `BufWriter` 让 50% 的写入几乎无系统调用；
  - 但 P99 反超至 **41.1 µs**（RocksDB 仅 17.6 µs），Max 达 **94.6 ms**，说明延迟分布高度双峰化——常规写入极快，但每次冻结/刷盘引发剧烈抖动。

---

## 五、下一步 Profiling 计划与优化路线图

**【待验证性能假设】** 以下假设需在修改核心引擎前，先通过 `cargo flamegraph`（macOS DTrace / Instruments Time Profiler）和内部计数器定量验证：

1. **优先 Profiling 动作**：
   - 针对 `ycsb-c` 采集 CPU 火焰图，精确拆分 `new_txn()` 锁与分配、`moka` Block Cache 哈希查找/锁竞争、`BlockIterator::seek_to_key` 二分与前缀解码、`Bytes` 拷贝各自占比。
   - 针对 `twitter-c12` 采集锁等待与 I/O 火焰图，验证 7.44 s 排空耗时中有多少花在 50 ms ticker 空转、单线程 SST 编码/CRC32 计算、以及 L0→L3/L4 Leveled 写放大。

2. **按 ROI 排序的优化方向**：

| 优先级 | 优化方向 | 目标受益场景 | 预期机制与收益（待实测验证） |
| :---: | --- | --- | --- |
| **P0** | **无事务单点查快路径（Lock-free Read Snapshot）** | `ycsb-a/b/c/d/f`、`twitter-c52` | 读取原子 `read_ts`（`AtomicU64`）并直接点查 MemTable → SST，跳过 `Transaction` 创建、`mvcc.ts.lock()` 和 `LsmIterator` 堆构造；预期将 `ycsb-c` P50 从 3.67 µs 压至 1.5 µs 以内，点查吞吐提升 1.8–2.5× |
| **P0** | **解耦 `force_freeze_memtable` 的前台 `fsync` + 事件驱动后台调度** | `ycsb-a/f/load`、`twitter-c12/c48` | 将 WAL/MANIFEST `sync_all()` 下沉至后台 Flush 线程，并用 `Condvar` / Channel 替代 50 ms 轮询、支持可配置多 Flush/Compaction Worker；预期消除 50–95 ms Max 毛刺并将 `twitter-c12` 排空耗时缩短 50%+ |
| **P1** | **增加可配置 L0 / Immutable MemTable 写入反压（Write Stall）** | `twitter-c12`、`ycsb-load` | 限制未刷盘 `imm` 与 L0 数量，避免读放大失控并使前台吞吐与后台压实达成稳态平衡 |
| **P1** | **SSTable 点查专用快路径 & Block Cache 优化** | `ycsb-b/c/f` | 为点查提供免构造迭代器的直接 `Block::get(key)` 查找，并评估以更低开销的 `quick_cache` + `FxHash` 替代 `moka` |
| **P2** | **WAL 批量组提交与可选刷盘语义对齐** | 写密集 & 持久化场景 | 在保证崩溃一致性的前提下通过 Group Commit 兼顾 OS Page Cache / `fsync` 语义与高写入吞吐 |
