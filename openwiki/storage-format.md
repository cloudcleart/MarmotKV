# 存储格式与持久化

## 内部 key

[`mini-lsm/src/key.rs`](../mini-lsm/src/key.rs) 将内部 key 表示为 `(user_key, ts)`，比较顺序是：

1. 用户 key 字节序升序；
2. 同一用户 key 内 timestamp 降序。

因此一个 key 的最新版本自然排在最前。`TS_DEFAULT` 用于非 MVCC 测试路径；MVCC 正常写入由 `latest_commit_ts + 1` 分配 timestamp。公共删除被编码为空 value，读取层把它解释为 tombstone。

这个排序是跨模块协议：memtable skip-list、block、SST、merge iterator、snapshot read 和 compaction GC 都必须保持一致。

## MemTable

[`MemTable`](../mini-lsm/src/mem_table.rs) 使用 crossbeam skip-list 存储 `KeyBytes -> Bytes`，并用原子计数维护近似大小。`put_batch` 的顺序是：

1. 如果启用 WAL，先把整个批次追加到 WAL；
2. 再逐项插入 skip-list；
3. 累加 key/value 的估算字节数。

达到 `LsmStorageOptions::target_sst_size` 后，当前表会冻结成 immutable memtable。这里的 `target_sst_size` 同时充当 memtable 容量阈值和 SST 目标切分大小。

## Block 编码

block 实现在 [`mini-lsm/src/block`](../mini-lsm/src/block.rs)：

```text
entries | entry offsets... | number of entries
```

每个 entry 的逻辑布局：

```text
shared-prefix-len | key-suffix-len | key-suffix | timestamp | value-len | value
```

[`BlockBuilder`](../mini-lsm/src/block/builder.rs) 以 block 的第一个 key 为前缀压缩基准；第一条记录总会被接受，之后只有在目标 block 大小允许时才追加。offset 表使 [`BlockIterator`](../mini-lsm/src/block/iterator.rs) 能定位并重建 key。

`BlockIterator::seek_to_key` 在 offset 数组上执行 lower-bound 二分查找，寻找第一条 `key >= target` 的记录。每次探测先通过 offset 解码 entry，并用 block 首 key 的共享前缀和当前 suffix 重建完整内部 key；越过末尾时 iterator 失效。SST 级 [`SsTableIterator`](../mini-lsm/src/table/iterator.rs) 先依据各 block 的首 key 选择候选 block，如果目标落在相邻 block 之间且候选 block 内没有结果，则前进到下一 block 的第一条记录。

## SST 布局

[`SsTableBuilder`](../mini-lsm/src/table/builder.rs) 生成的文件由以下区域组成：

```text
data blocks
block metadata
block metadata offset
bloom filter
bloom offset
```

- 每个 data block 后跟 CRC32，读取时校验。
- block metadata 保存 offset、首尾内部 key、最大 timestamp，并有自己的 CRC32。
- Bloom 使用用户 key 的 farmhash，按约 1% 目标误判率构建，也带 CRC32。
- 文件创建后执行 `sync_all`；打开时从尾部 offset 反向定位 Bloom 和 metadata。
- block cache 以 `(sst_id, block_idx)` 为 key，避免重复磁盘读取。

[`Bloom`](../mini-lsm/src/table/bloom.rs) 按 `ceil(-ln(p) / ln(2)^2)` 计算每个 key 的 bit 数；当前 `p = 0.01`，结果约为 10 bits/key。hash 函数数量取 `floor(bits_per_key * 0.69)` 并限制在 1–30，filter 至少分配 64 bits、再向整字节取整。构建与查询都从 farmhash 值出发，以 `rotate_left(15)` 生成增量并重复探测相同的 bit 位置。

SST 是不可变文件。flush 和 compaction 总是分配新 ID、写新文件，再发布新状态；被替换的旧文件只在新状态和 manifest 可见后删除。

## WAL

[`mini-lsm/src/wal.rs`](../mini-lsm/src/wal.rs) 将一次逻辑写批次编码为：

```text
body_len:u32 | body | crc32(body):u32
```

body 内重复：

```text
key_len:u16 | user_key | timestamp:u64 | value_len:u16 | value
```

批次级 checksum 保证恢复不会接受部分或损坏的批写。`Wal::recover` 严格检查长度、溢出和 checksum，再把完整批次插入 skip-list。WAL 只有在显式 `sync`、freeze 或关闭路径触发同步时才获得相应持久性保证；仅完成 `put` 不等同于每次都 `fsync`。

每个 mutable/immutable memtable 以其 ID 对应一个 WAL 文件。该 memtable 成功刷成 SST 后，旧 WAL 才可删除。

## Manifest

[`ManifestRecord`](../mini-lsm/src/manifest.rs) 只有三类结构事件：

- `NewMemtable(id)`
- `Flush(id)`
- `Compaction(task, output_sst_ids)`

每条记录编码为：

```text
json_len:u64 | JSON payload | crc32(payload):u32
```

`Manifest::recover` 顺序读取并校验所有记录；任何截断、非法长度、反序列化失败或 checksum 不匹配都会使打开失败，而不是猜测状态。`LsmStorageInner::open` 重放记录以重建 L0/levels/tiers、找回仍未 flush 的 memtable，并打开被引用的 SST。

manifest 记录的是布局演进，不存储实际键值；SST 和 WAL 存储数据本体。

当前恢复策略对 WAL/MANIFEST 的 incomplete 或 corrupt tail 采用 fail-fast，不会自动截断 torn tail。SST 的 block、metadata 和 Bloom payload 有 checksum，但尾部 offset 等结构字段并非完整的端到端校验边界；这里的格式面向受控本地文件，不应把读取器视为针对恶意输入加固的解析器。

## 目录中的文件

数据库目录核心文件约定定义在 [`lsm_storage.rs`](../mini-lsm/src/lsm_storage.rs)：

- `MANIFEST`：结构日志。
- `<id>.sst`：不可变 SST。
- `<id>.wal`：启用 WAL 时，对应未刷盘 memtable 的预写日志。

修改后缀、ID 分配、编码字段或 checksum 范围都属于磁盘格式变更，需要同时更新写入、恢复和损坏输入测试。

关闭 WAL 时，`sync()` 不会把 mutable memtable 变成 SST；这种配置依赖 `force_flush()` 或正常 `close()`/`Drop` 完成持久化，进程崩溃无法恢复仍只在内存中的写入。公开 `force_flush()` 一次只保证刷出一个最旧 immutable memtable，并不承诺清空所有已冻结表。
