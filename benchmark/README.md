# MarmotKV Storage Engine Benchmark Framework

面向自研嵌入式 LSM-Tree 存储引擎 **MarmotKV**（本地 Crate [`mini-lsm`](../mini-lsm)）的可扩展、可复现、可量化性能基准测试框架，支持与现代 Rust LSM 存储引擎 **Fjall** 和工业级存储引擎 **RocksDB** 进行标准化对比评测。

---

## 1. 整体架构

框架作为独立 Crate (`benchmark`) 位于当前 Cargo Workspace 下，保持**严格单向依赖**：`benchmark` 依赖各存储引擎，而 MarmotKV 核心引擎不依赖任何 Benchmark 代码。各存储引擎通过 Cargo Features 隔离，支持仅编译 `marmotkv` 基准测试而无需拉起 Fjall 或 C++ RocksDB。

```text
TOML Config + CLI Overrides (config.rs, main.rs)
                      │
                      ▼
        BenchmarkRunner (runner.rs) ──► EnvironmentInfo (env_info.rs)
         │          │           │
         ▼          ▼           ▼
   WorkloadPlan  KvEngine   MetricsCollector (HdrHistogram, ns)
  (generator.rs) (trait)        │
         │          │           ▼
         │   ┌──────┼──────┐  Summary & Reporters
         │   ▼      ▼      ▼  (console.rs, csv.rs, report.rs)
         │ MarmotKV Fjall RocksDB            │
         │ (adapters + EngineDiagnostics)   ▼
         │                    benchmark/results/<run_id>/
         └──────────────────► raw.csv, summary.csv, report.md,
                              config.toml, environment.json,
                              engine_configs.json, charts/*.{png,svg}
```

### 目录与模块职责

| 路径 | 职责 |
|---|---|
| `benchmark/src/config.rs` | TOML 配置解析、CLI 参数模型、非法参数强校验 |
| `benchmark/src/env_info.rs` | 采集 OS、CPU、架构、物理内存、Rust/Cargo 版本、Git Commit 与构建模式 |
| `benchmark/src/engine/mod.rs` | 统一 `KvEngine` Trait、流式 `ScanVisitor` 与扩展 `EngineDiagnostics` Trait |
| `benchmark/src/engine/factory.rs` | `EngineFactory`：基于 Feature 门控创建/打开指定存储引擎 |
| `benchmark/src/engine/marmotkv.rs` | `MarmotKvEngine` 适配器与有效参数/积压采集 |
| `benchmark/src/engine/fjall.rs` | `FjallEngine` 适配器（Fjall `2.11.2`） |
| `benchmark/src/engine/rocksdb.rs` | `RocksDbEngine` 适配器（`rocksdb 0.24.0` / RocksDB `10.4.2`） |
| `benchmark/src/workload/generator.rs` | Big Endian Key 编解码、SplitMix64 确定性 Value 生成、`ChaCha8Rng` 操作序列与 FNV-1a 摘要 |
| `benchmark/src/workload/{fill,overwrite,read,scan}.rs` | 六种基础 Workload 执行与正确性校验逻辑 |
| `benchmark/src/metrics/{collector,result}.rs` | HdrHistogram 延迟统计、吞吐/带宽计算、多轮汇总（区分每轮分位中位数与合并直方图分位数） |
| `benchmark/src/reporter/{console,csv,report}.rs` | 对齐控制台表格、`raw.csv`、`summary.csv` 与 Markdown 报告输出 |
| `benchmark/src/runner.rs` | 15 步测试生命周期调度、引擎轮换执行、独立临时目录 RAII 清理 |
| `benchmark/configs/{smoke,default,controlled,large}.toml` | 四套标准化评测配置文件 |
| `benchmark/scripts/run_benchmark.sh` | 一键构建与运行脚本（含 macOS C++ SDK 头文件环境处理） |
| `benchmark/scripts/plot.py` | Anthropic 工程博客风格 Matplotlib 图表生成脚本（PNG + SVG） |
| `benchmark/tests/integration.rs` | 14 项单元测试与集成测试，覆盖编码、随机性、三引擎语义一致性、错误传播与清理 |

---

## 2. 统一存储引擎接口

核心业务层（`runner` 与 `workload`）仅依赖 `dyn KvEngine`，不感知任何具体引擎实现：

- `put(key, value)` / `delete(key)`：单条写入与删除。
- `get(key) -> Result<Option<Vec<u8>>>`：三个引擎统一返回自有 `Vec<u8>`，消除零拷贝切片与所有权语义不一致带来的偏差。
- `scan(start_key, limit, visitor: ScanVisitor<'_>) -> Result<usize>`：流式回调消费，避免构造完整 KV 数组。
- `sync()` / `close()`：持久化与优雅关闭。
- `EngineDiagnostics`（可选扩展接口）：提供版本信息、`EffectiveEngineConfig` 参数审计、`stabilize(timeout)` 后台稳态等待与 `backlog_snapshot()` 积压快照。

---

## 3. 六种基础 Workload 定义

设 $N$ 为数据库中不同 Key 数量，$M$ 为测试操作次数，$L$ 为单次范围扫描条数：

| Workload | 前置状态 | 操作序列 | 统计口径（逻辑字节） | 正确性校验 |
|---|---|---|---|---|
| `fillseq` | 空库 | 按 Key 递增顺序写入 $N$ 条唯一记录 | `Key + Value` | 写错误数为 0；全表扫描验证共 $N$ 条升序 Key 且 Value 完整 |
| `fillrandom` | 空库 | 固定种子 Fisher-Yates 洗牌生成 $N$ 个唯一 Key 的随机排列并各写一次（不混入覆盖写） | `Key + Value` | 写错误数为 0；全表扫描验证共 $N$ 条唯一 Key 且 Value 完整 |
| `overwrite` | 预加载 $N$ 条 + 稳态化 | 在 $0..N$ 中均匀随机选 Key 覆盖写 $M$ 次（允许重复选中），每次递增 Version 生成可校验新 Value | `Key + Value` | 写错误数为 0；全表扫描验证 Key 总数仍为 $N$ 且每个 Key 等于其最新版本 Value |
| `readrandom` | 预加载 $N$ 条 + 稳态化 | 在已有 Key 中均匀随机读取 $M$ 次 | `Key + 返回 Value` | 预期命中率 **100%**；任何未命中、错误或 Value 校验失败即判定 `FAILED` |
| `readmissing` | 预加载 $N$ 条 + 稳态化 | 在 $[0, 2(N-1)]$ 范围内均匀随机查询 $M$ 次奇数 Key（严格落于现有 Key Range 内） | `Key` | 预期命中率 **0%**；任何误命中或错误即判定 `FAILED` |
| `scanrandom` | 预加载 $N$ 条 + 稳态化 | 在 $[0, N-L]$ 随机选起始 Key，每次向后扫描 $L$ 条，执行 `scan_operations` 次 | 返回的所有 `Key + Value` | 验证每次返回恰好 $L$ 条、Key 严格递增连续且 Value 完整；同时输出 Scan OPS 与 Entries/s |

---

## 4. 数据生成与可复现性规则

- **Key 编码**：固定长度（默认 16 Bytes，要求 $\ge 8$）Big Endian 编码（高位零填充 + 8 字节大端无符号整数），确保数值顺序与字典序完全一致：
  - 已存在 Key：`raw = 2 * i`（$i \in [0, N)$）
  - 不存在 Key：`raw = 2 * i + 1`（$i \in [0, N-1)$），严格位于最小与最大已存在 Key 之间。
- **Value 生成**：基于 `(raw_key, seed, version, value_size)` 通过确定性 SplitMix64 流填充高熵伪随机字节，避免重复字节导致压缩率偏差；无需在内存中预分配全量 Value（避免大规模测试时 Benchmark 自身吃满内存），且任何位置均可在 $O(1)$ 空间内原地校验。
- **可复现性**：使用确定性 `ChaCha8Rng`（独立 Domain Salt 区分各 Workload），所有引擎共享完全一致的 `WorkloadPlan` 操作序列，并计算 64-bit FNV-1a `sequence_digest` 写入日志与 `raw.csv`。

---

## 5. 指标定义与测量开销说明

- **Throughput (OPS)**：`Total Operations / Elapsed Seconds`（使用整个正式测试阶段墙钟时间）。
- **Logical Bandwidth (MB/s)**：`Total Logical Bytes / Elapsed Seconds / 1,000,000`（明确区分于物理磁盘 I/O 吞吐）。
- **Scan Entries/s**：`Scanned Entries / Elapsed Seconds`。
- **Latency (µs)**：使用 `std::time::Instant` 在单次操作边界记录纳秒延迟，写入自动扩容的 `HdrHistogram`（3 位有效数字，初始范围 `[1ns, 60s]`），输出 Avg / P50 / P95 / P99 / Max（单位 µs）。
- **多轮分位数口径**：
  - `p99_us_median`（`P99(med)`）：先计算每轮各自的 P99，再取 5 轮 P99 的中位数；
  - `pooled_p99_us`（`P99(pool)`）：将所有有效轮次的 `HdrHistogram` 合并后计算的整体 P99；
  - 两者在 `summary.csv`、`report.md` 与控制台表格中严格分列，绝不混淆。
- **不可避免的测量开销说明**：
  1. 单次操作计时区间仅包围 `engine.put/get/scan` 调用，不含操作序列生成、预加载、写后校验与结果落盘；但外层总墙钟时间 `elapsed_seconds` 包含单次约 10–20 ns 的 Key/Value 复用缓冲区填充、`Instant::now()` 读取与 `HdrHistogram::record` 开销。
  2. `scanrandom` 在流式 `visitor` 内执行原地 Key 解码与 SplitMix64 校验（无堆分配，每条约 15 ns，100 条约 1.5 µs，占 30–60 µs 扫描延迟的 ~3–5%，且三个引擎承担完全相同的校验开销）。
  3. 数据校验失败（`validation_status != PASSED` 或 `errors > 0`）的轮次会被明确标记并从汇总性能统计中剔除。

---

## 6. 测试生命周期

每组 `(Engine, Workload, Repetition)` 均在独立临时目录中执行以下 15 步生命周期，绝不在 Workload 间复用未重置的数据库状态：

1. **Parse Config**（解析 TOML + CLI 覆盖并严格校验）
2. **Generate Workload**（生成确定性操作序列与 `sequence_digest`）
3. **Create Database**（创建仅属于本轮的隔离 `TempDir` 并打开引擎）
4. **Preload Data**（`overwrite`/`readrandom`/`readmissing`/`scanrandom` 预加载 $N$ 条数据，不计时）
5. **Stabilize Background Tasks**（Flush 活跃 MemTable 并等待后台 Flush/Compaction 稳态，不计时）
6. **Optional Warmup**（可选读预热，不计时）
7. **Reset Metrics**（初始化干净的 `MetricsCollector` 与 `HdrHistogram`）
8. **Start Measurement**
9. **Execute Workload**（计入所有前台请求及后台任务引起的阻塞/等待）
10. **Stop Measurement**（记录前台 API 吞吐量与延迟）
11. **Verify Correctness**（不计时；验证数据完整性与命中/扫描约束）
12. **Collect Statistics**（采集 `backlog_after_run` 快照；写负载额外测量 `post_drain_seconds` 后台排空耗时，严格独立于前台 `elapsed_seconds`）
13. **Report Results**（输出控制台表格、`raw.csv`、`summary.csv`、`report.md`、`config.toml`、`environment.json`、`engine_configs.json`）
14. **Close Database**
15. **Cleanup**（RAII 自动仅清理 Benchmark 自身创建的临时目录，即使中途报错也能安全回收）

多轮重复测试时，各引擎严格串行执行，并在每轮轮换引擎顺序（Rep 1: `[MarmotKV, Fjall, RocksDB]` → Rep 2: `[Fjall, RocksDB, MarmotKV]` → Rep 3: `[RocksDB, MarmotKV, Fjall]` ...），以降低温度、OS Page Cache 及执行顺序带来的系统性偏差。

---

## 7. 测试公平性与参数审计

`controlled.toml` 旨在尽可能对齐三引擎可配置项，同时对**底层语义无法完全对齐的差异**绝不掩盖，均记录于每次运行的 `engine_configs.json` 中并将 `controlled` 对比显式标注为 `partially_comparable`：

| 参数 / 机制 | MarmotKV (`0.2.0`) | Fjall (`2.11.2`) | RocksDB (`0.24.0` / `10.4.2`) | 对齐结论 |
|---|---|---|---|---|
| **Block Size** | `4 KiB` | `4 KiB` | `4 KiB` | 完全对齐 |
| **MemTable / SST Target Size** | `16 MiB`（两者耦合为 `target_sst_size`） | `16 MiB`（`max_memtable_size` + Leveled `target_size`） | `16 MiB`（`write_buffer_size` + `target_file_size_base`） | 对齐 |
| **Write Buffer 数量上限** | `num_memtable_limit = 4`（仅触发后台 Flush，**无前台写背压**） | `max_write_buffer_size = 64 MiB`（4×16 MiB，**有写限速/停写背压**） | `max_write_buffer_number = 4`（**有写限速/停写背压**） | 部分可比（背压差异显著影响写爆发与积压） |
| **Block Cache** | `32,768` 块（`128 MiB / 4 KiB`；按解码块数计数，`BlockMeta` 与 Bloom 常驻堆内存） | `128 MiB`（`quick_cache` 共享缓存数据块与索引块） | `128 MiB`（LRU Cache 缓存数据块） | 部分可比（MarmotKV 索引/Bloom 不占缓存配额） |
| **Compression** | `disabled`（仅块内首 Key 前缀压缩；不支持其他压缩） | `None`（显式关闭默认 LZ4） | `None`（显式关闭默认 Snappy） | 对齐 |
| **KV Separation** | `disabled`（不支持） | `disabled`（`TreeType::Standard`） | `disabled`（BlobDB 关闭） | 对齐 |
| **Bloom Filter** | `1% FPR`（硬编码 `~10 bits/key`，FarmHash32） | `10 bits/key` | `10 bits/key`（Full Filter） | 对齐 |
| **Compaction** | Dynamic Leveled (`l0_trigger=4, base=64MiB, mult=10, levels=4`) | Leveled (`l0_threshold=4, target=16MiB, ratio=10`) | Dynamic Leveled (`l0_trigger=4, base=64MiB, mult=10`) | 对齐 |
| **Background Threads** | 硬编码 `1 flush + 1 compaction`（**50ms 固定轮询**） | `1 flush + 1 compaction`（事件唤醒） | `max_background_jobs = 2`（事件唤醒） | 线程数对齐，调度延迟不同 |
| **WAL & Put 持久化语义** | **8 KiB 用户态 `BufWriter`**，单次 `put` 不 `flush()`；但 MemTable Freeze 时前台同步 `wal.sync_all + MANIFEST fsync + dir fsync` | `manual_journal_persist=false`，每次 `insert` 均 `PersistMode::Buffer`（`write()` 至 **OS Page Cache**） | `disable_wal=false, sync=false, manual_wal_flush=false`，每次 `put` 均 `write()` 至 **OS Page Cache** | **关键差异（部分可比）**：MarmotKV 单次 `put` 省去了每写系统调用，但 Freeze 时前台承受整套 `fsync` 尾延迟尖峰 |
| **Transaction / MVCC** | MVCC 始终开启（Snapshot Isolation）；每次 `get` 创建 `Transaction` 与 `LsmIterator` | 非事务 `Keyspace`（单操作 SeqNo） | 非事务 `DB`（单操作 SeqNo） | 架构差异（直接体现在点查开销） |
| **Unsupported Config 处理** | 请求压缩/KV分离/非10-bit Bloom 时**显式报错拒绝** | 请求 `wal=false`/`compaction=none` 时**显式报错拒绝** | 请求未启用选项时**显式报错拒绝** | 严禁静默忽略 |

> **关于 Fjall 版本选择**：本地工具链为 `rustc 1.89.0`，`fjall 3.x` 要求 `rustc >= 1.90.0`，因此本框架固定使用兼容 Rust 1.89 的最新稳定版 `fjall 2.11.2`（底层 `lsm-tree 2.10.4`），并在 `Cargo.lock` 与 `engine_configs.json` 中完整记录。

---

## 8. 编译与运行命令

### 仅编译运行 MarmotKV（无需 Fjall / RocksDB C++ 编译）

```bash
cargo run --release -p benchmark --no-default-features --features marmotkv -- \
  --engine marmotkv \
  --config benchmark/configs/smoke.toml
```

### 运行全部三个引擎（推荐通过包装脚本，自动处理 macOS SDK 头文件环境）

```bash
# 快速功能验证（3 Engines x 6 Workloads = 18 组）
ENGINE=all CONFIG=benchmark/configs/smoke.toml benchmark/scripts/run_benchmark.sh

# 公平控制组正式测试（3 Engines x 6 Workloads x 5 Reps = 90 组）
ENGINE=all CONFIG=benchmark/configs/controlled.toml benchmark/scripts/run_benchmark.sh

# 默认配置对比组（各引擎保留自身默认配置）
ENGINE=all CONFIG=benchmark/configs/default.toml benchmark/scripts/run_benchmark.sh

# 大规模数据集测试（10M Keys，需显式手动启动）
ENGINE=all CONFIG=benchmark/configs/large.toml benchmark/scripts/run_benchmark.sh
```

### 直接使用 `cargo run` 指定任意场景与参数覆盖

```bash
# 若在 macOS 上 /usr/local/include 存在旧 C 头文件或 Homebrew LLVM 覆盖了系统 clang，
# 请先设置：export CPPFLAGS="" LDFLAGS="" CC=/usr/bin/clang CXX=/usr/bin/clang++
cargo run --release -p benchmark -- \
  --engine all \
  --config benchmark/configs/controlled.toml \
  --benchmarks fillseq,fillrandom,readrandom \
  --num-entries 1000000 \
  --num-operations 1000000 \
  --seed 42
```

### 生成性能对比图表（PNG + SVG）

```bash
python3 benchmark/scripts/plot.py benchmark/results/<run_id>
# 若系统 python3 未安装 matplotlib，可使用装有 matplotlib 的环境，例如：
# /opt/miniconda3/bin/python benchmark/scripts/plot.py benchmark/results/<run_id>
```

### 运行测试与静态检查

```bash
cargo fmt -p benchmark -- --check
cargo check -p benchmark --no-default-features --features marmotkv --all-targets
cargo clippy -p benchmark -p mini-lsm --all-targets -- -D warnings
cargo test -p benchmark -p mini-lsm
```

---

## 9. 扩展指南

### 添加新存储引擎

1. 在 `benchmark/Cargo.toml` 中添加可选依赖及同名 Cargo Feature（如 `sled = ["dep:sled"]`）。
2. 在 `benchmark/src/config.rs` 的 `EngineKind` 中增加新枚举变体及字符串解析。
3. 新增 `benchmark/src/engine/<name>.rs`，实现 `KvEngine` 与 `EngineDiagnostics`（显式拒绝不支持的配置项，并完整填写 `EffectiveEngineConfig` 与 `durability_on_put`）。
4. 在 `benchmark/src/engine/factory.rs` 注册打开与版本查询逻辑；在 `benchmark/scripts/plot.py` 为新引擎补充固定配色。
5. 运行 `cargo test -p benchmark` 验证 `test_all_adapters_kv_engine_semantics` 通过。

### 添加新 Workload

1. 在 `benchmark/src/config.rs` 的 `WorkloadKind` 中新增枚举值并更新 `is_write_workload` / `requires_preload`。
2. 在 `benchmark/src/workload/generator.rs` 中为其定义独立 Domain Salt、确定性操作序列生成及 FNV-1a 摘要逻辑。
3. 在 `benchmark/src/workload/` 中实现执行函数与独立于计时窗口的正确性校验函数，并接入 `execute_workload`。
4. 在 `benchmark/tests/integration.rs` 补充边界与正确性测试。

---

## 10. 已知限制

1. **单线程评测**：当前版本仅支持 `threads = 1`（并发多线程读/写混合负载将在后续版本扩展）。
2. **尚未包含完整 YCSB / Zipfian 分布**：当前为 Uniform 均匀分布，后续可在 `generator.rs` 扩展 Zipfian / Latest 热点分布与混合读写比例。
3. **无物理磁盘 I/O 计数器**：当前带宽为逻辑数据吞吐量（MB/s），尚未接入操作系统级写放大（WA）/ 读放大（RA）物理字节采集。
4. **MarmotKV 50ms 轮询与用户态 WAL 缓冲**：由引擎当前实现决定，本框架遵循“先测量、不改核心算法”原则忠实暴露并在报告中定量拆分前台吞吐与后台排空时间。

---

## 11. 性能分析报告

基于真实 90 组 Controlled 基准测试数据的深度性能分析与下一步 Profiling / 优化路线图，请见 [PERFORMANCE_ANALYSIS.md](PERFORMANCE_ANALYSIS.md)。
