use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use mini_lsm::{
    CompactionFilter, CompactionOptions, LeveledCompactionOptions, LsmStorageOptions, MiniLsm,
    SimpleLeveledCompactionOptions, StorageIterator, TieredCompactionOptions, Transaction,
    TxnIterator, WriteBatchRecord,
};
use tempfile::tempdir;

#[test]
fn stable_root_api_is_usable_from_an_external_crate() {
    let _leveled = LeveledCompactionOptions {
        level0_file_num_compaction_trigger: 2,
        max_levels: 4,
        base_level_size_mb: 128,
        level_size_multiplier: 2,
    };
    let _simple = SimpleLeveledCompactionOptions {
        size_ratio_percent: 200,
        level0_file_num_compaction_trigger: 2,
        max_levels: 4,
    };
    let _tiered = TieredCompactionOptions {
        num_tiers: 3,
        max_size_amplification_percent: 200,
        size_ratio: 1,
        min_merge_width: 2,
        max_merge_width: None,
    };

    let dir = tempdir().unwrap();
    let storage = MiniLsm::open(
        &dir,
        LsmStorageOptions {
            block_size: 4096,
            target_sst_size: 2 << 20,
            num_memtable_limit: 3,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: false,
            serializable: false,
        },
    )
    .unwrap();

    storage
        .add_compaction_filter(CompactionFilter::Prefix(Bytes::from_static(b"tmp/")))
        .unwrap();
    let key: &[u8] = b"key";
    let value: &[u8] = b"value";
    storage
        .write_batch(&[WriteBatchRecord::Put(key, value)])
        .unwrap();

    let transaction: Arc<Transaction> = storage.new_txn().unwrap();
    assert_eq!(transaction.get(key).unwrap().as_deref(), Some(value));
    drop(transaction);

    let mut iterator: TxnIterator = storage.scan(Bound::Unbounded, Bound::Unbounded).unwrap();
    assert!(iterator.is_valid());
    assert_eq!(iterator.key(), key);
    assert_eq!(iterator.value(), value);
    iterator.next().unwrap();
    assert!(!iterator.is_valid());

    storage.close().unwrap();
}
