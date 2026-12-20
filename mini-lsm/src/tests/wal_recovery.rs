// Copyright (c) 2022-2025 Alex Chi Z
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use tempfile::tempdir;

use crate::{
    db::compaction::{
        CompactionOptions, LeveledCompactionOptions, SimpleLeveledCompactionOptions,
        TieredCompactionOptions,
    },
    db::engine::{LsmStorageOptions, MiniLsm},
    tests::harness::dump_files_in_dir,
};

#[test]
fn test_wal_recovery_with_leveled_compaction() {
    run_wal_recovery_test(CompactionOptions::Leveled(LeveledCompactionOptions {
        level_size_multiplier: 2,
        level0_file_num_compaction_trigger: 2,
        max_levels: 3,
        base_level_size_mb: 1,
    }))
}

#[test]
fn test_wal_recovery_with_tiered_compaction() {
    run_wal_recovery_test(CompactionOptions::Tiered(TieredCompactionOptions {
        num_tiers: 3,
        max_size_amplification_percent: 200,
        size_ratio: 1,
        min_merge_width: 3,
        max_merge_width: None,
    }))
}

#[test]
fn test_wal_recovery_with_simple_compaction() {
    run_wal_recovery_test(CompactionOptions::Simple(SimpleLeveledCompactionOptions {
        size_ratio_percent: 200,
        level0_file_num_compaction_trigger: 2,
        max_levels: 3,
    }));
}

fn run_wal_recovery_test(compaction_options: CompactionOptions) {
    let dir = tempdir().unwrap();
    let mut options = LsmStorageOptions::default_for_compaction_test(compaction_options);
    options.enable_wal = true;
    let storage = MiniLsm::open(&dir, options.clone()).unwrap();
    for i in 0..=20 {
        storage.put(b"0", format!("v{}", i).as_bytes()).unwrap();
        if i % 2 == 0 {
            storage.put(b"1", format!("v{}", i).as_bytes()).unwrap();
        } else {
            storage.delete(b"1").unwrap();
        }
        if i % 2 == 1 {
            storage.put(b"2", format!("v{}", i).as_bytes()).unwrap();
        } else {
            storage.delete(b"2").unwrap();
        }
        storage
            .inner
            .force_freeze_memtable(&storage.inner.state_lock.lock())
            .unwrap();
    }
    storage.close().unwrap();
    // ensure some SSTs are not flushed
    assert!(
        !storage.inner.state.read().memtable.is_empty()
            || !storage.inner.state.read().imm_memtables.is_empty()
    );
    storage.dump_structure();
    drop(storage);
    dump_files_in_dir(&dir);

    let storage = MiniLsm::open(&dir, options).unwrap();
    assert_eq!(&storage.get(b"0").unwrap().unwrap()[..], b"v20".as_slice());
    assert_eq!(&storage.get(b"1").unwrap().unwrap()[..], b"v20".as_slice());
    assert_eq!(storage.get(b"2").unwrap(), None);
}

#[test]
fn wal_rejects_empty_key_even_with_valid_checksum() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("invalid.wal");
    // Zero-length key, timestamp, zero-length value (tombstone).
    let body = [0u8; 2 + 8 + 2];
    let mut batch = (body.len() as u32).to_be_bytes().to_vec();
    batch.extend_from_slice(&body);
    batch.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    std::fs::write(&path, &batch)?;

    let result = crate::db::mem_table::MemTable::recover_from_wal(0, &path);
    assert!(result.is_err_and(|err| err.to_string().contains("empty key")));
    assert_eq!(std::fs::read(path)?, batch);
    Ok(())
}
