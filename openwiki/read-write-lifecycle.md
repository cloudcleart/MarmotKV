# 读写与生命周期

## 打开与恢复

[`LsmStorageInner::open`](../mini-lsm/src/lsm_storage.rs) 是数据库启动的权威路径：

1. 创建目录，并创建或恢复 `MANIFEST`。
2. 重放 `NewMemtable`、`Flush` 和 `Compaction`，重建 SST 布局。
3. 打开所有仍被引用的 SST，并从其最大 timestamp 推导最近提交点。
4. 启用 WAL 时，恢复 manifest 中尚未 flush 的 memtable。
5. 创建新的 mutable memtable（及 WAL），写入 `NewMemtable`。
6. 构建 `LsmStorageState`、MVCC 和压缩控制器，同步目录。
7. `MiniLsm::open` 再启动 flush 和 compaction 后台线程。

恢复逻辑必须同时理解所选压缩模式：simple/dynamic leveled 重建固定层；tiered 则把 flush 结果视为新的 sorted run。历史提交 `77e15ef` 专门修复过 leveled manifest 恢复，因此修改任务应用逻辑时要同步检查恢复重放。

## 写路径

```mermaid
sequenceDiagram
    participant C as Caller
    participant M as MiniLsm
    participant V as MVCC
    participant W as WAL
    participant T as MemTable
    participant F as Freeze/Flush
    C->>M: put/delete/write_batch
    M->>M: begin_operation
    M->>V: lock write path, allocate commit_ts
    M->>W: append whole batch (optional)
    M->>T: insert internal keys
    M->>F: try_freeze if size threshold reached
    M->>V: publish latest_commit_ts
    M-->>C: Result
```

[`write_batch_inner`](../mini-lsm/src/lsm_storage.rs) 把 `Put` 和 `Del` 转换成带同一 commit timestamp 的内部 key；删除使用空 value。公共 `put` 拒绝空 value，避免普通值与 tombstone 语义冲突。

启用 WAL 时，`MemTable::put_batch` 保证 WAL 批次先于 skip-list 更新。批写的原子恢复边界来自 WAL 的批次长度与 checksum；历史提交 `2b527fd` 明确引入了这一约束。

## Freeze 与 Flush

freeze 在 `state_lock` 下完成：

1. 为新 mutable memtable 分配 ID，并按需创建 WAL。
2. 复制当前状态，把旧 mutable memtable 插到 `imm_memtables[0]`。
3. 发布新 `Arc<LsmStorageState>`。
4. 同步旧 WAL，写 manifest `NewMemtable`，同步目录。

后台 flush 在 immutable memtable 数达到 `num_memtable_limit` 时触发，也可由 `force_flush()` 驱动。它总是选最旧的 immutable memtable，从有序迭代器构建 SST，并：

- 在 no-compaction/simple/dynamic leveled 模式下放入 L0；
- 在 tiered 模式下建立新的最年轻 tier；
- 发布状态后写 `Flush(id)`；
- 启用 WAL 时删除对应旧 WAL。

## 点查

[`get_with_ts`](../mini-lsm/src/lsm_storage.rs) 只使用一次取得的状态快照。候选来源按新到旧组合：

1. mutable memtable；
2. immutable memtables；
3. 与 key range 相交且 Bloom 可能命中的 L0 SST；
4. 每个排序层中最多一个覆盖该 key 的 SST。

来源内部先合并，再通过 `TwoMergeIterator` 维持“新来源覆盖旧来源”的优先级。最外层 [`LsmIterator`](../mini-lsm/src/lsm_iterator.rs) 跳过 `ts > read_ts` 的版本、同一用户 key 的更旧版本和 tombstone。

## 范围扫描

[`scan_with_ts`](../mini-lsm/src/lsm_storage.rs) 把用户边界转换成内部 timestamp 边界，然后构造：

- 所有相关 memtable iterator；
- 所有范围相交的 L0 SST iterator；
- 每个下层的 `SstConcatIterator`，依赖该层 SST 范围有序且不重叠。

多路归并后仍由 `LsmIterator` 做 snapshot 可见性和用户 key 去重；返回的 `FusedIterator` 一旦遇到错误就保持错误终态，避免调用者在错误后继续读取不一致状态。

## 后台错误

后台线程的错误会被保存。后续前台操作通过 `begin_operation` 检查并返回该错误；关闭也会汇总后台错误。不要把后台失败只记录到日志后继续服务，因为状态可能已停止推进。

## 关闭

[`MiniLsm::shutdown`](../mini-lsm/src/lsm_storage.rs) 在 `633b121` 中被重构为显式生命周期协议：

1. 独占操作门，把状态从 open 切到 closing，拒绝新操作。
2. 等待已经进入的操作退出。
3. 通知并 join flush/compaction 线程。
4. 未启用 WAL 时，flush 所有内存数据；启用 WAL 时，同步 WAL 与目录。
5. 汇总后台和持久化错误，把状态切到 closed。

`close()`/`shutdown()` 是幂等终态操作；`Drop` 也调用相同逻辑。关闭后 `get`、`put`、事务提交、scan、flush 和 compaction 都应失败。对应回归测试在 [`mini-lsm/src/tests/lifecycle.rs`](../mini-lsm/src/tests/lifecycle.rs)。
