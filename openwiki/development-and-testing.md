# 开发、测试与变更地图

## Workspace 与工具链

根 [`Cargo.toml`](../Cargo.toml) 定义两个成员：

- `mini-lsm`：引擎库与两个二进制。
- `xtask`：统一开发命令。

[`rust-toolchain.toml`](../rust-toolchain.toml) 选择 stable，并安装 rustfmt、Clippy。常用命令：

```bash
cargo build
cargo test
cargo clippy --workspace --all-targets

cargo x check     # fmt + check + test + clippy
cargo x scheck    # check 的别名
cargo x ci        # CI 版本，格式化使用 --check
cargo x fmt
cargo x test
cargo x clippy
```

实现见 [`xtask/src/main.rs`](../xtask/src/main.rs)，`cargo x`/`cargo xtask` 别名见 [`.cargo/config.toml`](../.cargo/config.toml)。

GitHub 的 main 与 pull-request workflow 都执行：

```text
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets
```

配置在 [`.github/workflows/main.yml`](../.github/workflows/main.yml) 和 [`.github/workflows/pr.yml`](../.github/workflows/pr.yml)。

## 测试组织

[`mini-lsm/src/tests.rs`](../mini-lsm/src/tests.rs) 汇总 20 个测试模块、约 74 个测试函数。命名保留了原项目按学习阶段推进的 week/day 结构：

| 范围 | 主要覆盖 |
| --- | --- |
| `week1_day1`–`week1_day2` | memtable、基础 iterator、merge iterator |
| `week1_day3`–`week1_day4` | block、SST 构建与读取 |
| `week1_day5`–`week1_day7` | 合并读路径、存储 get/scan、Bloom 与 SST 优化 |
| `week2_day1`–`week2_day3` | full compaction、concat iterator、simple/tiered controller |
| `week2_day5`–`week2_day6` | manifest、WAL、恢复与压缩集成 |
| `week3_day1`–`week3_day4` | timestamp key、snapshot read、watermark |
| `week3_day5`–`week3_day7` | 事务、可串行化、MVCC compaction/filter |
| `lifecycle` | 幂等关闭、Drop 持久化、关闭与并发写 |

[`tests/harness.rs`](../mini-lsm/src/tests/harness.rs) 提供 mock iterator、SST 生成、结果断言、压缩基准与布局检查。`tests.rs` 标注为自动重写文件，不应手动调整模块清单。

运行聚焦测试：

```bash
cargo test lifecycle
cargo test week2_day6
cargo test week3_day6
cargo test test_txn_integration
```

## 本地运行与观察

交互式 CLI：

```bash
cargo run --bin mini-lsm-cli -- \
  --path /tmp/mini-lsm \
  --compaction leveled \
  --enable-wal \
  --serializable
```

会改变结构或持久化状态的 REPL 命令包括 `fill`、`del`、`flush`、`full_compaction`；`dump` 用于查看当前 L0/levels/tiers。退出使用 `close` 或 `quit`，EOF 和解析错误也会经过 `Repl::run` 的关闭收尾。

注意：当前 `force_full_compaction` 只支持恰好一个 persistent level；CLI 虽然在所有策略下都接受 `full_compaction`，默认四层 leveled 和 tiered 数据库不应使用该命令。

压缩模拟器：

```bash
cargo run --bin compaction-simulator -- simple
cargo run --bin compaction-simulator -- leveled --iterations 100 --size-only
cargo run --bin compaction-simulator -- tiered --num-tiers 8
```

## 变更地图

| 要修改的行为 | 首先阅读 | 同时检查 |
| --- | --- | --- |
| 公共 API、关闭、后台线程 | `lsm_storage.rs` | `tests/lifecycle.rs`、CLI |
| 写入、freeze、flush | `lsm_storage.rs`、`mem_table.rs` | `wal.rs`、`manifest.rs`、week1_day6、week2_day5/6 |
| 点查或 scan | `get_with_ts`、`scan_with_ts` | `iterators/`、`lsm_iterator.rs`、week1_day5/6、week3_day2/3 |
| key 或 timestamp 编码 | `key.rs` | block/SST/WAL、MVCC、恢复、week3_day1 |
| block/SST 格式 | `block/`、`table/` | Bloom、checksum、cache、week1_day3/4/7 |
| 压缩任务选择 | `compact/*.rs` | simulator、manifest 重放、week2_day2/3/5/6 |
| 压缩数据保留 | `compact_generate_sst_from_iter` | watermark、tombstone、filter、week3_day7 |
| 事务或冲突检测 | `mvcc/txn.rs`、`mvcc.rs` | `lsm_iterator.rs`、week3_day5/6 |

## 历史提供的设计提示

- `49c2215` 引入 WAL 与 manifest，`2b527fd` 把 WAL 批写定义为原子恢复单位。
- `77e15ef` 修复 manifest 恢复后的 leveled compaction 崩溃，说明 controller 的正常应用与恢复应用必须一致。
- `633b121` 增加关闭状态机、操作门和 lifecycle 测试；关闭不再只是发送后台停止信号。
- `f717c12` 删除教程书、参考/答案代码和重复 crate，当前仓库定位为精简后的独立实现。
- `1dd7269` 清理已完成模块上的 dead-code 例外，保持 Clippy 全目标检查可用。

这些提交说明“恢复一致性、批次原子性、优雅终止”是近期明确强化的边界。修改相邻代码时，优先补与这些边界同层级的回归测试。

## 提交前检查

```bash
cargo x ci
git diff --check
```

磁盘格式、恢复、并发关闭或 MVCC GC 改动还应增加“写入 → 关闭/崩溃边界 → 重新打开 → 验证”的集成测试，而不只测试内存状态。

## 代码知识查询与写回

仓库约定使用 `openwiki-code-reader` 工作流回答代码知识问题：

1. 从 `openwiki/quickstart.md` 导航并搜索现有 Wiki。
2. Wiki 足够时直接回答，不重复读取源码。
3. Wiki 缺失或不完整时，按 `search_graph`、`trace_path`、`get_code_snippet`、`query_graph`、`get_architecture` 的顺序查询 codebase-memory-mcp。
4. 图谱产生了稳定且可复用的新知识时，由插件的 `Stop` Hook 要求继续一轮，把知识手术式写回最相关的 OpenWiki 页面。

写回只接受有源码证据的架构、行为、工作流、不变量、格式、配置或测试知识；临时工作区状态、一次性错误、推测、秘密和已有内容不会进入 Wiki。Hook 只负责强制写回步骤，具体文档编辑仍由 Codex 在当前上下文中完成，避免机械追加未经整理的回答文本。
