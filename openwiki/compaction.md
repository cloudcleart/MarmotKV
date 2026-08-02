# 压缩系统

## 分层结构

[`CompactionOptions`](../mini-lsm/src/compact.rs) 支持四种模式：

| 模式 | Flush 去向 | 选择任务的核心规则 |
| --- | --- | --- |
| `NoCompaction` | L0 | 不产生后台压缩 |
| `Simple` | L0 | L0 文件数阈值；相邻层文件数比例 |
| `Leveled` | L0 | 动态 base level；实际大小/目标大小优先级；范围重叠 |
| `Tiered` | 新 tier | 空间放大、size ratio、sorted-run 数量 |

`CompactionController` 统一分派 `generate_compaction_task`、`apply_compaction_result` 和恢复时的任务反序列化。策略文件分别是 [`simple_leveled.rs`](../mini-lsm/src/compact/simple_leveled.rs)、[`leveled.rs`](../mini-lsm/src/compact/leveled.rs) 和 [`tiered.rs`](../mini-lsm/src/compact/tiered.rs)。

## 策略选择

### Simple leveled

- L0 文件数达到阈值时，把全部 L0 与 L1 合并。
- 否则从 L1 向下检查；若 `lower_count * 100 < upper_count * size_ratio_percent`，把整个上层推入下一层。
- 下层是最后一层时，任务标记为 bottom-level compaction。

### Dynamic leveled

- 从最底层的实际大小和 `base_level_size_mb` 反推每层目标大小。
- 第一个目标大小大于零的层是 base level；L0 达阈值时直接压到 base level，不一定是 L1。
- 非 L0 层按 `real_size / target_size` 排优先级，只选择大于 1 的最高者。
- 从该上层选择最旧的单个 SST，再合并下一层与其 key range 重叠的 SST。

下层 SST 必须保持范围有序且互不重叠；`find_overlapping_ssts` 与结果应用共同维护此条件。

### Tiered

tiered 没有 L0，每次 flush 直接创建一个新 sorted run。达到 `num_tiers` 后依次考虑：

1. 除最后 tier 外的空间占用相对最后 tier 过大时，合并全部 tiers。
2. 从新到旧累计小 tiers；下一 tier 与累计大小的比例超过阈值且达到 `min_merge_width` 时，合并该前缀。
3. 前两项不触发时，为减少 sorted runs 合并若干最年轻 tiers，并受 `max_merge_width` 限制。

当前 fallback 分支把 `bottom_tier_included` 计算为 `level_count >= tiers_taken`；由于 `tiers_taken` 本身不大于 `level_count`，即使 `max_merge_width` 只选了一个前缀，这个标志也会为真。该标志会影响 bottom-level tombstone GC；修改 tiered 策略或依赖 capped merge 前，应先确认这里是否应当使用相等判断，并补覆盖旧 bottom tier 的测试。

## 执行与发布

[`LsmStorageInner::trigger_compaction`](../mini-lsm/src/compact.rs) 将任务选择、数据合并和状态发布分开：

1. 克隆当前状态，让 controller 生成任务。
2. 在不持 `state_lock` 时读取输入 SST、合并并生成新 SST。
3. 重新取得 `state_lock` 和当前状态。
4. 注册输出表，由 controller 把输入 ID 替换成输出 ID。
5. 发布新状态并写 manifest `Compaction(task, outputs)`。
6. 新布局持久可见后再删除失效 SST 文件。

读者持有旧 `Arc<LsmStorageState>` 时仍可使用旧 `SsTable` 对象；但物理文件删除顺序仍必须在 manifest 与新状态发布之后，避免崩溃恢复引用不存在的文件。

## 合并、MVCC GC 与切分

[`compact_generate_sst_from_iter`](../mini-lsm/src/compact.rs) 同时处理：

- 多路归并的有序输出；
- 每个用户 key 的 MVCC 版本保留；
- bottom level tombstone 清理；
- prefix compaction filter；
- 按 `target_sst_size` 切分输出 SST。

GC 规则以当前 watermark 为界：保留所有仍可能被活跃快照看到的版本，并为每个用户 key 保留 watermark 以下的最新版本；更老版本可丢弃。只有任务覆盖 bottom level 时，已经不可能遮挡更深层值的 tombstone 才能删除。

输出达到目标大小时不能在同一用户 key 的多版本中间切分；代码只在遇到下一个用户 key 时完成当前 SST，以维持范围与 MVCC 不变量。

[`CompactionFilter::Prefix`](../mini-lsm/src/lsm_storage.rs) 仅在 compaction 时生效，不会立即扫描并删除现有文件。过滤语义必须和 tombstone/底层判断一起考虑。

## 强制压缩与模拟器

`MiniLsm::force_full_compaction()` 把当前 L0 与 L1 作为一次显式合并，不等同于后台 controller 的常规策略循环。当前实现断言恰好只有一个 persistent level，因此它是 one-level/no-compaction 测试辅助能力；虽然 CLI 暴露 `full_compaction` 命令，但默认四层 leveled 或 tiered 配置不应调用它。

[`compaction-simulator`](../mini-lsm/src/bin/compaction-simulator.rs) 在内存中模拟 flush、任务选择和布局变化，支持 `simple`、`leveled`、`tiered` 子命令以及各策略参数。修改任务选择算法时，先用模拟器观察文件/层数量，再运行 week2 和 week3 的集成测试。

## 修改检查表

- 任务是否准确记录所有输入，且可由 manifest 重放？
- `apply_compaction_result` 是否在正常执行和恢复执行中得到同一布局？
- 非 L0 leveled SST 是否仍按 key range 排序且互不重叠？
- `is_lower_level_bottom_level` / `bottom_tier_included` 是否准确？
- watermark、tombstone、prefix filter 是否只删除不可见数据？
- 输出切分是否避开同一用户 key 的版本边界？
- 失效文件是否在新状态与 manifest 可恢复后才删除？
