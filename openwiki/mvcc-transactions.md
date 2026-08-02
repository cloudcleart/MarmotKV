# MVCC 与事务

## Timestamp 与可见性

[`LsmMvccInner`](../mini-lsm/src/mvcc.rs) 保存最新 commit timestamp、watermark 和用于提交序列化的锁。每次非事务批写和事务提交都获得单调递增的 timestamp。

事务创建时，[`new_txn`](../mini-lsm/src/mvcc.rs) 在 timestamp 锁内读取当前 `latest_commit_ts` 作为 `read_ts`，并把该 reader 登记到 watermark。整个事务都使用这个固定快照。

对一个用户 key，读路径选择满足 `ts <= read_ts` 的最新版本。由于内部 key 对 timestamp 降序排序，[`LsmIterator::move_to_next_key`](../mini-lsm/src/lsm_iterator.rs) 可以顺序跳过：

1. 比快照新的版本；
2. 已经返回或被 tombstone 隐藏的同 key 旧版本；
3. value 为空的 tombstone。

## Watermark

[`Watermark`](../mini-lsm/src/mvcc/watermark.rs) 用有序计数表记录每个活跃 `read_ts` 的 reader 数：

- 创建事务时 `add_reader(read_ts)`；
- 最后一个事务引用释放时 `remove_reader(read_ts)`；
- `watermark()` 返回最小活跃 `read_ts`。

没有活跃 reader 时，MVCC 层使用最新提交点作为安全回收边界。压缩只能丢弃所有活跃快照都不再需要的版本。

## 事务本地状态

[`Transaction`](../mini-lsm/src/mvcc/txn.rs) 包含：

- 固定 `read_ts`；
- 指向引擎的 `Arc<LsmStorageInner>`；
- 本地 skip-list 写集；
- 只允许一次终态提交的原子标志；
- 可选的 `(read_set_hashes, write_set_hashes)`。

`get` 先查本地写集，再以 `read_ts` 查引擎；本地 tombstone 会遮挡底层值。`scan` 把本地 iterator 与存储 snapshot iterator 合并，因此能实现 read-your-writes，同时仍保持用户边界和去重语义。

`put`/`delete` 只更新事务本地写集；物理 memtable 在 `commit` 前不会改变。

## 提交路径

[`Transaction::commit`](../mini-lsm/src/mvcc/txn.rs) 的核心顺序：

1. 原子地把事务标记为已提交；重复提交立即失败。
2. 进入引擎操作门，确保关闭尚未开始。
3. 取得 MVCC `commit_lock`。
4. 可串行化模式下，检查冲突。
5. 把本地写集转换为一个 `WriteBatchRecord` 批次。
6. 通过 `write_batch_inner` 分配新 commit timestamp 并写入。
7. 登记这次提交的 write set，并清理 watermark 以下的旧提交元数据。

`commit_lock` 必须覆盖“冲突检查 → 写入 → 登记”整体，否则并发事务可能同时通过检查。

## 可串行化校验

启用 `LsmStorageOptions::serializable` 时，事务记录读写 key 的 hash。提交时检查：

```text
当前事务 read set
    ∩
read_ts 之后已提交事务的 write set
```

交集非空则拒绝提交。这是基于 key 的乐观校验；只读事务没有写入提交，因此不登记新的 write set。它避免典型 read-write 依赖形成的异常，但不是范围谓词锁：如果新插入的 key 从未作为具体 key 进入 read set，范围 phantom 需要额外机制才能完整检测。

读写集合存的是 32-bit farmhash，而不是原始 key；hash 碰撞可能保守地产生假冲突。scan 只记录实际返回的 key，不记录空区间或谓词本身，因此这里的 `serializable` 应理解为当前精确 key 访问模型下的校验，不应扩展宣称为通用 phantom-free 隔离。

实现和回归测试分别在 [`mvcc/txn.rs`](../mini-lsm/src/mvcc/txn.rs) 与 [`week3_day6.rs`](../mini-lsm/src/tests/week3_day6.rs)。

## 事务结束与关闭交互

`Transaction` 的最后一个 `Arc` 被 drop 时移除 watermark reader。未提交事务因此会延长旧版本保留期；长事务会直接抑制 compaction GC。

关闭开始后，新事务创建失败，已有但尚未进入提交临界区的事务提交也失败。生命周期测试覆盖了“关闭前创建、关闭后提交”的终态行为。

## 修改检查表

- 所有路径是否对同一批写使用同一 commit timestamp？
- 读取是否始终固定在事务 `read_ts`，而不是临时读取最新值？
- 本地 tombstone、read-your-writes 和 scan 合并是否一致？
- reader 是否在所有 drop 路径上恰好移除一次？
- 冲突检查、物理写和 write set 登记是否仍在同一 commit lock 内？
- compaction 是否保留 watermark 所需版本？
