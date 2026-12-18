<h1><img src="diagrams/marmotkv-logo.svg" alt="MarmotKV logo" width="38" height="38" align="absmiddle" />&nbsp;&nbsp;MarmotKV</h1>

<p><a href="README.md">English</a> | <strong>简体中文</strong></p>

一个基于 Rust 实现的独立嵌入式 LSM-Tree 键值存储引擎，支持 MVCC 事务、多策略 Compaction、批量崩溃恢复与优雅停机生命周期管理。

> **上游致谢**：本项目衍生自 Alex Chi（`skyzh`）创建的 [skyzh/mini-lsm](https://github.com/skyzh/mini-lsm)。本仓库在此基础上进行了重新组织、补全与工程化整理，实现了完整的 Compaction 策略、MVCC 事务、优雅停机状态机、统一测试套件以及基于真实公开数据集的性能基准测试框架。

## 架构概览

![MarmotKV architecture](diagrams/architecture.svg)

对外暴露的 Rust API 位于 `mini-lsm/src/lib.rs`，核心模块按职责划分：

- [db](mini-lsm/src/db/)：负责读写路径调度、崩溃恢复、后台 Flush/Compaction 与事务协调。
- [table](mini-lsm/src/table/)：构建与读取 SSTable，包含前缀压缩 Data Block、Bloom Filter 与 Block Cache。
- [internal_key.rs](mini-lsm/src/internal_key.rs)：定义带版本号的内部键格式及排序规则。
- [iterators](mini-lsm/src/iterators/)：定义统一存储迭代器接口，实现两路与多路归并迭代器。
- [benchmark](benchmark/)：基于真实公开数据集的可复现基准测试框架，用于对比 MarmotKV、Fjall 与 RocksDB 的性能表现。

## 核心特性

- **存储格式与读路径**：无锁跳表（Skip-List）MemTable、带二分偏移索引的前缀压缩 SST Data Block、FarmHash Bloom Filter、Block Cache、块级/元数据级 CRC32 校验以及多路归并/串联迭代器。
- **多策略 Compaction**：统一的 `CompactionController`，支持 Simple Leveled、Dynamic Leveled 与 Tiered 压缩策略，内置 Watermark 感知的历史版本裁剪、Tombstone 清理、前缀 Compaction Filter 及离线 Compaction 模拟器。
- **MVCC 与事务**：基于单调递增提交/读取时间戳的快照隔离（Snapshot Isolation）、本地写集读己之写（Read-Your-Writes）、Watermark 驱动的安全垃圾回收，以及可选的 Serializable 乐观冲突检测。
- **崩溃恢复与优雅生命周期**：原子批量 WAL（`length + payload + CRC32`）与 `MANIFEST`（`JSON + CRC32`）回放、基于 `Arc` 状态快照的无锁读切换，以及显式的 `Running → Closing → Closed` 停机状态机。

## 构建与测试

```bash
cargo build
cargo test
cargo clippy --workspace --all-targets
```

也可以使用内置的 `xtask` 快捷命令执行完整的开发检查：

```bash
cargo x check
# `cargo x scheck` 为等价兼容别名
```

## 运行

启动交互式 KV 命令行工具：

```bash
cargo run --bin mini-lsm-cli
```

运行离线 Compaction 策略模拟器：

```bash
cargo run --bin compaction-simulator -- leveled
```

引擎核心源码位于 `mini-lsm/src`，单元测试与集成测试位于 `mini-lsm/src/tests`。

## 性能基准测试

本仓库内置独立的 [benchmark](benchmark/README.zh-CN.md) Crate，在受控参数下将 **MarmotKV** 与 **Fjall**（Rust）及 **RocksDB**（C++）在两套真实公开数据集上进行对比评测：

1. **Tranco Top 1M + YCSB A–F**（Zipfian $\theta = 0.99$、真实倒排域名 Key、变长可校验 Value）。
2. **Twitter 生产缓存 Trace 回放**（OSDI '20 `cluster052` / `cluster048` / `cluster012`，每集群 100 万条真实请求 + 全量精确 Oracle 校验）。

快速运行：

```bash
# 下载公开数据集至 benchmark/datasets/
bash benchmark/scripts/download_datasets.sh

# 运行三引擎冒烟验证
ENGINE=all CONFIG=benchmark/configs/smoke.toml benchmark/scripts/run_benchmark.sh
```

完整的架构说明、公平性审计、实测数据、可视化图表与瓶颈分析请参阅 [基准测试框架指南](benchmark/README.zh-CN.md)（[English Guide](benchmark/README.md)）及 [性能分析报告](benchmark/PERFORMANCE_ANALYSIS.md)。

## 许可证

本项目基于 [Apache License 2.0](LICENSE) 开源。
