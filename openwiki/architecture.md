# 整体架构

## 组件关系

```mermaid
flowchart LR
    API["MiniLsm 公共 API"] --> LIFE["LsmStorageInner 生命周期与并发门"]
    LIFE --> MVCC["LsmMvccInner / Transaction"]
    LIFE --> STATE["Arc<LsmStorageState> 快照"]
    STATE --> MEM["mutable + immutable MemTable"]
    STATE --> SST["L0 / levels / tiers 中的 SST"]
    MEM --> WAL["可选 WAL"]
    SST --> BLOCK["Block + Bloom + checksums"]
    LIFE --> MANIFEST["MANIFEST 状态日志"]
    LIFE --> BG["flush / compaction 后台线程"]
    BG --> STATE
    BG --> MANIFEST
```

公共门面 [`MiniLsm`](../mini-lsm/src/lsm_storage.rs) 持有共享的 `LsmStorageInner`，并管理 flush、compaction 两个后台线程及关闭状态。`LsmStorageInner` 负责数据库目录、状态快照、序列号、manifest、块缓存、MVCC、压缩控制器和多个锁。

## 状态模型

[`LsmStorageState`](../mini-lsm/src/lsm_storage.rs) 是读路径的稳定视图：

- `memtable`：当前可写 skip-list。
- `imm_memtables`：已冻结、尚未刷盘的 memtable，按新到旧排列。
- `l0_sstables`：有重叠范围的 SST，按新到旧排列。
- `levels`：simple/dynamic leveled 模式下表示 L1…Ln；tiered 模式下表示从新到旧的 sorted runs。
- `sstables`：SST ID 到已打开 `SsTable` 的索引。

状态存放在 `Arc<RwLock<Arc<LsmStorageState>>>` 一类的双层结构中：读操作只需克隆当前 `Arc`，随后可在不长期持状态锁的情况下遍历；freeze、flush 和 compaction 则构造新状态并原子式发布。旧快照仍被读取者持有时，其中的 SST 对象继续存活。

## 并发与锁的职责

锁不是一个全局大锁，各自保护不同不变量：

- 操作门与生命周期状态：阻止关闭后的新操作，并让关闭等待已经进入的操作。
- `state_lock`：序列化会改变 memtable/SST 布局并写 manifest 的操作。
- MVCC `write_lock`：分配单调递增的 commit timestamp，并保证批写提交顺序。
- MVCC `commit_lock`：把可串行化冲突检查、物理写入和已提交写集合登记放在同一临界区。
- 状态读写锁：仅用于取得或替换 `Arc<LsmStorageState>`。

耗时的 SST 构建和压缩读取通常先基于快照在锁外进行；发布结果前再取得 `state_lock`，核对并修改当前布局。这个模式在 [`force_flush_next_imm_memtable`](../mini-lsm/src/lsm_storage.rs) 和 [`trigger_compaction`](../mini-lsm/src/compact.rs) 中最典型。

## 模块边界

| 模块 | 主要职责 | 首要入口 |
| --- | --- | --- |
| `lsm_storage` | 公共 API、恢复、读写、freeze/flush、后台线程、关闭 | `MiniLsm::open`、`LsmStorageInner::open` |
| `key` | 用户 key + timestamp 的内部 key 表示和排序 | `Key`、`KeySlice`、`KeyBytes` |
| `mem_table` / `wal` | 内存有序表与可选预写日志 | `MemTable::put_batch`、`Wal::recover` |
| `block` / `table` | block 编码、SST 构建/读取、Bloom、checksum、cache | `BlockBuilder`、`SsTableBuilder`、`SsTable` |
| `iterators` / `lsm_iterator` | 多路归并、串接、优先级合并、MVCC 过滤 | `MergeIterator`、`TwoMergeIterator`、`LsmIterator` |
| `compact` | 策略选任务、执行合并、GC、发布布局 | `CompactionController`、`trigger_compaction` |
| `manifest` | 可恢复的结构变更日志 | `ManifestRecord`、`Manifest::recover` |
| `mvcc` | timestamp、事务本地写集、watermark、冲突检测 | `LsmMvccInner::new_txn`、`Transaction::commit` |

## 数据流概览

写入时，公共 API 进入操作门，分配 commit timestamp，编码内部 key，并调用 `MemTable::put_batch`。启用 WAL 时，批次先写 WAL，再插入 skip-list；达到 `target_sst_size` 后触发 freeze。后台 flush 把最旧 immutable memtable 写成 SST，再由压缩线程按策略合并。

读取时，`get_with_ts` 或 `scan_with_ts` 克隆状态快照，按“新数据优先”的顺序组合 memtable、L0 与低层 SST iterator；最外层 `LsmIterator` 跳过晚于快照的版本、重复版本和 tombstone。

## 入口与非入口

- 库入口：[`mini-lsm/src/lib.rs`](../mini-lsm/src/lib.rs)。
- 交互入口：[`mini-lsm-cli.rs`](../mini-lsm/src/bin/mini-lsm-cli.rs)。
- 策略实验入口：[`compaction-simulator.rs`](../mini-lsm/src/bin/compaction-simulator.rs)。
- 开发命令入口：[`xtask/src/main.rs`](../xtask/src/main.rs)。

仓库没有服务端路由、RPC 或外部数据库集成；所有持久化都落在调用者指定的本地目录。
