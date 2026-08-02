# Mini-LSM OpenWiki

Mini-LSM 是一个用 Rust 实现的嵌入式 LSM Tree 键值存储。当前仓库保留了完整引擎、交互式 CLI、压缩策略模拟器和分阶段测试；早期教程书、参考实现与多份重复 crate 已在 `f717c12` 中移除，因此这里的文档以当前源码为唯一事实来源。

## 一分钟定位

- 想理解模块边界、内存状态与并发控制：读[整体架构](architecture.md)。
- 想理解内部 key、block、SST、WAL 与 manifest：读[存储格式与持久化](storage-format.md)。
- 想追踪打开、恢复、写入、读取、冻结、刷盘和关闭：读[读写与生命周期](read-write-lifecycle.md)。
- 想修改 simple leveled、dynamic leveled 或 tiered 策略：读[压缩系统](compaction.md)。
- 想理解快照读、事务、watermark、GC 和可串行化校验：读[MVCC 与事务](mvcc-transactions.md)。
- 想构建、运行、测试或判断改动影响范围：读[开发、测试与变更地图](development-and-testing.md)。

## 快速开始

仓库使用 stable Rust，workspace 包含引擎 crate `mini-lsm` 和任务辅助工具 `mini-lsm-xtask`；别名定义在 [`.cargo/config.toml`](../.cargo/config.toml)。

```bash
# 构建与测试
cargo build
cargo test

# 执行格式化、检查、测试和 Clippy
cargo x check

# 启动交互式数据库，默认目录为 ./lsm.db
cargo run --bin mini-lsm-cli

# 显式选择数据目录、压缩策略、WAL 和可串行化检查
cargo run --bin mini-lsm-cli -- \
  --path /tmp/mini-lsm-demo \
  --compaction leveled \
  --enable-wal \
  --serializable

# 观察压缩布局演进
cargo run --bin compaction-simulator -- leveled
```

CLI 支持 `fill`、`del`、`get`、`scan`、`dump`、`flush`、`full_compaction`、`close` 和 `quit`。命令解析、默认参数与正常退出时的 `close()` 调用都在 [`mini-lsm/src/bin/mini-lsm-cli.rs`](../mini-lsm/src/bin/mini-lsm-cli.rs)。

## 最短源码路径

1. 从 [`mini-lsm/src/lib.rs`](../mini-lsm/src/lib.rs) 看模块清单。
2. 从 [`MiniLsm` 与 `LsmStorageInner`](../mini-lsm/src/lsm_storage.rs) 看公共 API、状态快照和生命周期。
3. 从 [`Key`](../mini-lsm/src/key.rs)、[`MemTable`](../mini-lsm/src/mem_table.rs) 和 [`SsTable`](../mini-lsm/src/table.rs) 看数据表示。
4. 从 [`LsmIterator`](../mini-lsm/src/lsm_iterator.rs) 看 MVCC 可见性、去重和 tombstone 过滤。
5. 从 [`CompactionController`](../mini-lsm/src/compact.rs) 与 [`Transaction`](../mini-lsm/src/mvcc/txn.rs) 看两条最复杂的控制路径。

## 改动前必须守住的约束

- 内部 key 按“用户 key 升序、时间戳降序”排列；读取、合并和 GC 都依赖这个顺序。
- `LsmStorageState` 通过 `Arc` 快照发布。耗时 I/O 尽量在状态锁外执行，发布新状态时再短暂持锁。
- 空 value 表示删除 tombstone，公共 `put` 不接受空 value。
- WAL 写批次先于 memtable 变更；manifest 记录状态转换并带校验和。
- 普通 leveled 层中的 SST key range 互不重叠；L0 和 tiered sorted run 可以重叠。
- 活跃事务的最小 `read_ts` 是压缩可回收旧版本的边界。
- `close()` 是终态且幂等；关闭开始后新操作必须失败，已进入的操作必须被等待。

## 当前边界

这是教学取向的单进程嵌入式存储引擎，不包含网络服务、鉴权、复制或分布式一致性层。公开依赖面是 Rust API 和两个本地二进制入口；磁盘兼容性由 SST、WAL 与 manifest 的当前编码共同决定。
