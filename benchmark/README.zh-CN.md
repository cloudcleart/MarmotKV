# MarmotKV Storage Engine Benchmark Framework

<p><a href="README.md">English</a> | <strong>简体中文</strong></p>

面向嵌入式 LSM-Tree KV 存储引擎的可扩展、可复现、可量化基准测试框架，用于建立自研存储引擎 **MarmotKV**（本地 crate `mini-lsm`）的真实数据集性能基线，并与同语言现代引擎 **Fjall**（Rust）及工业级标杆 **RocksDB**（C++ via `rust-rocksdb`）进行受控对比。

本框架摒弃了固定长度、均匀分布的纯合成测试，采用 **两套互补的真实公开数据集评测体系**：

1. **Suite 1 — Tranco Top 1M + YCSB A–F（Zipfian $\theta = 0.99$）**：基于真实互联网 Top 100 万域名（倒排域名 Key，如 `com.github.api`）与变长可校验 Value（64–512 B），覆盖标准 YCSB Load 与 A–F 七大经典数据库工作负载。
2. **Suite 2 — Twitter 生产缓存 Trace 回放（OSDI '20）**：直接回放 Twitter 生产 Memcached 集群的真实请求流（`cluster052`、`cluster048`、`cluster012`），保留真实 Key 分布、变长 Value（最高 20 KiB+）、读写删混合时序与缓存冷热切换，并内置全量精确 Oracle 逐条校验命中/未命中与 Value 内容。

---

## 1. 整体架构

依赖关系严格保持单向：`benchmark` 依赖存储引擎，核心引擎（`mini-lsm`）不反向依赖 `benchmark`。

```text
benchmark/
├── Cargo.toml                         # Feature 隔离：marmotkv / fjall / rocksdb
├── README.md                          # 框架文档（英文）
├── README.zh-CN.md                    # 框架文档（简体中文，本文件）
├── PERFORMANCE_ANALYSIS.md            # 基于真实数据集实测结果的深度性能分析报告
├── configs/
│   ├── smoke.toml                     # 快速验证（覆盖两套测试集共 9 个场景，1 轮）
│   ├── tranco_ycsb.toml               # Suite 1：Tranco 1M + YCSB Load & A–F（3 轮）
│   └── twitter_trace.toml             # Suite 2：Twitter c52/c48/c12 100 万请求回放（3 轮）
├── datasets/                          # 公开数据集本地缓存（已加入 .gitignore）
│   ├── tranco/top-1m.csv              # Tranco Top 1M Domains（22 MB，1,000,000 域名）
│   └── twitter/                       # Twitter Cache Trace 前 1M 请求切片
│       ├── cluster052.csv             # 92% 读 / 7% 写 / 1% 删（超热低基数）
│       ├── cluster048.csv             # 53% 读 / 47% 写（高换出小对象）
│       └── cluster012.csv             # 20% 读 / 80% 写（大对象重写入）
├── scripts/
│   ├── download_datasets.sh           # 一键下载并校验全部公开数据集
│   ├── run_benchmark.sh               # macOS Apple Clang 环境自适配 + Release 运行脚本
│   └── plot.py                        # Anthropic 博客风格图表生成脚本（PNG + SVG）
├── src/
│   ├── main.rs                        # CLI 入口（clap + TOML 覆盖）
│   ├── lib.rs                         # 库导出
│   ├── config.rs                      # 配置结构、WorkloadKind 与参数合法性校验
│   ├── runner.rs                      # 测试生命周期编排、轮换引擎顺序、后台排空观测
│   ├── engine/
│   │   ├── mod.rs                     # 统一 KvEngine 与 EngineDiagnostics trait
│   │   ├── factory.rs                 # EngineFactory 构造与版本信息
│   │   ├── marmotkv.rs                # MarmotKV 适配器
│   │   ├── fjall.rs                   # Fjall 2.11.2 适配器
│   │   └── rocksdb.rs                 # RocksDB 0.24.0 (10.4.2) 适配器
│   ├── workload/
│   │   ├── mod.rs                     # WorkloadPlan / PreparedState 统一调度
│   │   ├── zipf.rs                    # Gray/YCSB Zipfian + Latest 生成器与可校验 Value 编解码
│   │   ├── tranco.rs                  # Tranco 1M 倒排域名加载与插入键生成
│   │   ├── ycsb.rs                    # YCSB Load 及 A–F 工作负载实现与校验
│   │   └── twitter.rs                 # Twitter Trace 解析、键驻留压缩与精确 Oracle 回放
│   ├── metrics/
│   │   ├── mod.rs
│   │   ├── collector.rs               # HdrHistogram（3 位有效数字，纳秒精度）采集器
│   │   └── result.rs                  # Raw / Summary 结构、中位数与合并分位数聚合
│   └── reporter/
│       ├── mod.rs
│       ├── console.rs                 # 控制台对齐汇总表输出
│       ├── csv.rs                     # raw.csv / summary.csv 序列化与解析
│       └── report.rs                  # environment.json / engine_configs.json / report.md 生成
├── tests/
│   └── integration.rs                 # 12 项单元与集成验收测试
└── results/<run_id>/                  # 每次运行独立目录（含 CSV、JSON、报告与图表）
```

---

## 2. 统一存储引擎接口与 Feature 隔离

核心抽象定义在 [src/engine/mod.rs](src/engine/mod.rs)：

- **`KvEngine`**：所有 Workload 仅面向该 trait 编程，包含：
  - `put(key, value)` / `get(key) -> Option<Vec<u8>>` / `delete(key)`
  - `scan(start_key, limit, visitor)`（基于流式回调，避免预分配整段 KV 数组）
  - `sync()` / `close()`
- **`EngineDiagnostics`**：独立可选扩展接口，提供 `effective_config()`、`stabilize(timeout)` 与 `backlog_snapshot()`，用于公平性审计和后台积压观测，不污染通用 KV 接口。
- **Cargo Features**：
  - `default = ["marmotkv", "fjall", "rocksdb"]`
  - 可通过 `--no-default-features --features marmotkv` 仅编译 MarmotKV 基准测试，无需拉起 C++ RocksDB 或 Fjall 依赖。

---

## 3. 两套真实数据集与 Workload 定义

### Suite 1：Tranco Top 1M + YCSB A–F（`configs/tranco_ycsb.toml`）

- **真实 Key 来源**：Tranco Top 1M Domains（`top-1m.csv`，1,000,000 个真实互联网域名）。按标准键值库实践转换为**倒排域名 Key**（例如 `api.github.com` → `com.github.api`），平均 Key 长度 13 B，天然包含长公共前缀与层次化字典序聚集（非常适合评估 SSTable 前缀压缩与范围扫描局部性）。
- **可校验变长 Value**：在 `[64, 512]` 字节范围内按确定性偏态分布生成伪随机字节（平均 ~212 B），拒绝全零/重复字符，避免压缩率差异扭曲公平性。对于 `len >= 16`，Value 前 8 字节嵌入确定性版本号（自描述校验头），其余字节由 `ChaCha8Rng` 按 `(key_hash, seed, version)` 确定性填充，既支持点查逐字节验证，也支持 `YCSB-E` 范围扫描 $O(1)$ 校验。
- **热点访问分布**：标准 Gray et al. / YCSB `ScrambledZipfian`（$\theta = 0.99$）及 `Latest` 分布（用于 `YCSB-D`），所有引擎执行由相同 `seed = 42` 生成的完全一致操作序列（输出 64-bit `sequence_digest` 校验摘要）。

| Workload | 操作配比 | 分布模型 | 默认规模 (`tranco_ycsb.toml`) | 核心评测维度 |
| --- | --- | --- | --- | --- |
| `ycsb-load` | 100% Insert | 顺序加载 1M 域名 | $N = 1,000,000$ | 批量建库吞吐、MemTable 冻结与后台 Flush/Compaction 积压 |
| `ycsb-a` | 50% Read / 50% Update | Zipfian ($\theta=0.99$) | $N = 1M, M = 1M$ | 均衡热点读写混合（Session Store 典型场景） |
| `ycsb-b` | 95% Read / 5% Update | Zipfian ($\theta=0.99$) | $N = 1M, M = 1M$ | 读多写少热点查询（标签/内容元数据场景） |
| `ycsb-c` | 100% Read | Zipfian ($\theta=0.99$) | $N = 1M, M = 1M$ | 纯热点点查、Block Cache 命中与点查热路径开销 |
| `ycsb-d` | 95% Read / 5% Insert | Latest（读最新写入） | $N = 1M, M = 1M$ | 时间局部性、Active MemTable 命中与新键插入 |
| `ycsb-e` | 95% Scan ($1..100$) / 5% Insert | Zipfian 起始键 | $N = 1M, M = 20,000$ | 倒排域名短范围扫描、多路归并迭代器性能 |
| `ycsb-f` | 50% Read / 50% Read-Modify-Write | Zipfian ($\theta=0.99$) | $N = 1M, M = 1M$ | 读改写复合延迟与热点键高频覆写 |

### Suite 2：Twitter 生产缓存 Trace 回放（`configs/twitter_trace.toml`）

- **真实 Trace 来源**：Twitter OSDI '20 公开生产缓存追踪（`twitter/cache-trace`），精选 3 个特征截然不同的真实集群，各取前 **1,000,000** 条请求：
  - **`twitter-c52`**：超读密集型（92.2% 读 / 7.0% 写 / 0.8% 删，255,333 个唯一 Key，平均 Key 22 B / Value 127 B，高冷读未命中率，重点考验 Bloom Filter 与点查快速否定路径）。
  - **`twitter-c48`**：读写均衡型（52.7% 读 / 47.3% 写，757,740 个唯一 Key，平均 Key 44 B / Value 69 B，高基数小对象高频换出）。
  - **`twitter-c12`**：重写入大对象型（~20% 读 / ~80% 写，797,001 个唯一 Key，平均 Key 44 B / Value 1,013 B，最大 Value 20 KiB+，80 万次计时操作逻辑数据量达 **960 MB**，直击 WAL、MemTable Flush 与 Compaction 吞吐极限）。
- **回放机制与精确 Oracle**：
  - 前 **20%（200,000 条）** 作为不计时的状态预热（Warm-in）并触发一次后台稳定化；后 **80%（800,000 条）** 计入正式测量。
  - 将 Memcached 操作映射为 KV 原语：`get`/`gets` → `get`；`set`/`add`/`replace`/`cas`/`append`/`prepend`/`incr`/`decr` → `put`；`delete` → `delete`。
  - Value 长度裁剪至 `[1, 65535]`（适配 MarmotKV WAL 的 `u16` 长度字段及空值即 Tombstone 语义）。
  - 内置 `TwitterOracle` 在回放过程中精确追踪每个 Key 的当前存活状态、版本号与预期长度，对每一次 `get` 校验命中/未命中结果及 Value 字节内容，确保三引擎执行语义 100% 等价。

---

## 4. 指标定义与测试生命周期

### 核心指标

- **OPS（吞吐量）**：$\text{Total Operations} / \text{Elapsed Seconds}$（使用正式测试阶段墙钟时间）。
- **MB/s（逻辑带宽）**：$\text{Total Logical Bytes} / \text{Elapsed Seconds} / 1{,}000{,}000$（十进制 MB/s，区分于物理磁盘 I/O）。
  - 点写/更新/插入：`key.len() + value.len()`；命中读：`key.len() + value.len()`；未命中读/删除：`key.len()`；范围扫描：返回的所有 `key.len() + value.len()` 之和。
- **Entries/s**：`ycsb-e` 范围扫描每秒返回的逻辑 KV 条目数。
- **单次操作延迟（µs）**：采用 `std::time::Instant` 纳秒计时 + `HdrHistogram`（3 位有效数字），输出 `Avg`、`P50`、`P95`、`P99`、`Max`。
  - 多次重复测试严格区分 **`P99(med)`**（各轮 P99 的中位数）与 **`P99(pool)`**（合并所有有效轮次直方图后的整体 P99），同时输出 `CV(%)`（变异系数）。
- **后台排空观测（`post_drain_seconds` 与 `backlog_after_run`）**：正式计时结束后立即记录未落盘 MemTable / L0 SST / 待压缩状态，并在不计入前台吞吐的前提下测量排空耗时，防止“只写内存缓冲不压实”的虚高写入指标误导结论。

### 单次测试生命周期

每个 `(Engine, Workload, Repetition)` 使用完全独立的临时数据库目录，并在不同重复轮次间轮换引擎顺序（如 `[M, F, R]` → `[F, R, M]` → `[R, M, F]`）以抵消热节流与缓存顺序偏差：

1. 生成确定性 `WorkloadPlan` 并打印 `sequence_digest`
2. 创建隔离临时目录并初始化引擎（不计时）
3. 执行预加载（Tranco 1M）或 Trace Warm-in（前 20%）+ 后台稳定化（不计时）
4. 重置 `MetricsCollector`，启动墙钟计时
5. 执行正式 Workload 并实时校验正确性（计时）
6. 停止计时，采集 `backlog_after_run` 与 `post_drain_seconds`
7. 关闭数据库、清理临时目录、落盘结果（`raw.csv`、`summary.csv`、`environment.json`、`engine_configs.json`、`report.md`）

> **延迟测量开销说明**：每次前台操作前后各调用一次 `Instant::now()` 并写入一次 `HdrHistogram::record()`（Apple M1 上单次约 30–50 ns），且测试循环内包含内存态 Value 生成/校验与 Oracle 状态更新。三引擎运行完全相同的测试循环，相对比值不受系统性偏置，但在亚微秒极快操作（如 `twitter-c52` P50 ≈ 0.5–0.7 µs）中测量与校验循环本身会占去一小部分固定常数时间。

---

## 5. 公平性审计与已知参数差异

在 `controlled` 模式下，目标对齐参数为：`block_size = 4 KiB`、`memtable_size = 16 MiB`、`block_cache_size = 128 MiB`、`compression = disabled`、`kv_separation = disabled`、`compaction = leveled`、`wal = true`、`sync_per_write = false`、`bloom_bits_per_key = 10`、`background_threads = 2`。

经逐一核对三引擎源码，以下真实差异已明确记录在每次运行的 `engine_configs.json` 中，**严禁静默忽略**：

| 参数 / 机制 | MarmotKV (`0.2.0`) | Fjall (`2.11.2`) | RocksDB (`0.24.0` / `10.4.2`) | 对测试结果的实际影响 |
| --- | --- | --- | --- | --- |
| **WAL 写入持久化语义 (`wal=true, sync=false`)** | 8 KiB 用户态 `BufWriter<File>`，单次 `put` 不调用 `flush()`，仅在 MemTable 冻结时同步 `fsync` | 每次 `put` 经 OS `write()` 进入 OS Page Cache | 每次 `put` 经 OS `write()` 进入 OS Page Cache | MarmotKV 普通写入省去了每条记录的系统调用开销（写吞吐占优，但进程崩溃可丢失最多 8 KiB）；但在 MemTable 冻结时会同步阻塞前台触发 `fsync`（导致 Max 延迟出现 15–95 ms 尖峰） |
| **前台写入反压（Write Stall）** | 无反压，immutable MemTable / L0 可无限堆积 | 支持反压（`max_write_buffer_size` + L0 限速） | 完整 L0 减速/阻塞与 MemTable 反压 | 重写场景（`ycsb-load`、`twitter-c12`）中 MarmotKV 前台吞吐偏高但后台积压严重，必须结合 `post_drain_seconds` 与排空后整体吞吐共同评估 |
| **后台线程调度** | 硬编码 1 Flush + 1 Compaction 线程，50 ms 轮询 | `worker_threads = 2`（事件驱动） | `max_background_jobs = 2`（事件驱动） | MarmotKV 在 `twitter-c12` 等高写放大场景下后台压实速度显著落后 |
| **Fjall 版本选择** | — | 固定 `2.11.2`（MSRV 1.76） | — | 本地工具链为 `rustc 1.89.0`，`fjall 3.x` 要求 `rustc >= 1.90.0` |
| **点查事务路径** | `get()` 内部每次自动开启 `Transaction` 并构造 `LsmIterator` | 专用无事务单点查快路径 + `quick_cache` | 专用 C++ `DBImpl::GetImpl` 快路径 | 在 `ycsb-c` 等高频热点读中是 MarmotKV 最核心的架构差异 |

---

## 6. 快速上手与运行命令

### 第一步：下载公开数据集

```bash
bash benchmark/scripts/download_datasets.sh
```

脚本会自动下载并校验 `tranco/top-1m.csv` 与 `twitter/cluster{052,048,012}.csv`（总计约 190 MB，保存在 `benchmark/datasets/`，已被 `.gitignore` 忽略）。

### 第二步：编译与单元测试

仅编译 MarmotKV（不依赖 Fjall/RocksDB）：

```bash
cargo check -p benchmark --no-default-features --features marmotkv --all-targets
```

运行全部 12 项单元与集成验收测试（全三引擎，macOS 若 `/usr/local/include` 存在旧 C 头文件请参考 `scripts/run_benchmark.sh` 自动清理 `CPPFLAGS`/`CXXFLAGS`）：

```bash
cargo test -p benchmark
```

### 第三步：运行基准测试

推荐使用封装脚本 [scripts/run_benchmark.sh](scripts/run_benchmark.sh)（自动处理 macOS Apple Clang C++17 头路径）：

```bash
# 1. 快速冒烟验证（3 引擎 × 9 场景 × 1 轮，约 12 秒）
ENGINE=all CONFIG=benchmark/configs/smoke.toml benchmark/scripts/run_benchmark.sh

# 2. Suite 1：Tranco Top 1M + YCSB Load & A–F（3 引擎 × 7 场景 × 3 轮 = 63 组）
ENGINE=all CONFIG=benchmark/configs/tranco_ycsb.toml benchmark/scripts/run_benchmark.sh --run-id tranco_ycsb_controlled

# 3. Suite 2：Twitter 生产缓存 Trace 回放（3 引擎 × 3 集群 × 3 轮 = 27 组）
ENGINE=all CONFIG=benchmark/configs/twitter_trace.toml benchmark/scripts/run_benchmark.sh --run-id twitter_trace_controlled

# 4. 仅测试 MarmotKV 并指定特定场景
ENGINE=marmotkv CONFIG=benchmark/configs/tranco_ycsb.toml \
  benchmark/scripts/run_benchmark.sh --benchmarks ycsb-c,ycsb-e --repetitions 1
```

### 第四步：生成性能图表（PNG + SVG）

```bash
python3 benchmark/scripts/plot.py benchmark/results/tranco_ycsb_controlled
python3 benchmark/scripts/plot.py benchmark/results/twitter_trace_controlled
```

每个结果目录下会生成 5 组 PNG + SVG 图表（`01_throughput_ops`、`02_bandwidth_mbs`、`03_latency_quantiles`、`04_relative_vs_fjall`、`05_relative_vs_rocksdb`）。

---

## 7. 扩展指南

### 添加新的存储引擎

1. 在 `benchmark/Cargo.toml` 中添加可选依赖与对应 feature。
2. 在 `benchmark/src/engine/` 下新建 `<engine>.rs`，实现 `KvEngine` 与可选的 `EngineDiagnostics`。
3. 在 `benchmark/src/config.rs` 的 `EngineKind` 与 `benchmark/src/engine/factory.rs` 注册新引擎。
4. 在 `benchmark/scripts/plot.py` 的 `ENGINE_ORDER` / `ENGINE_COLORS` 中配置配色映射。

### 添加新的 Workload

1. 在 `benchmark/src/config.rs` 的 `WorkloadKind` 枚举中添加新变体与 CLI 解析名。
2. 在 `benchmark/src/workload/` 下实现确定性操作计划生成、执行与正确性校验逻辑，并接入 `workload/mod.rs` 的 `WorkloadPlan` / `prepare_workload` / `execute_workload`。
3. 在 `benchmark/configs/` 对应配置文件与 `plot.py` 的 `WORKLOAD_ORDER` / `WORKLOAD_LABELS` 中注册。
