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

use std::sync::Arc;

use bytes::Bytes;
use tempfile::tempdir;

use crate::{
    db::compaction::{CompactionOptions, TieredCompactionController, TieredCompactionOptions},
    db::engine::{LsmStorageInner, LsmStorageOptions, MiniLsm},
};

use super::harness::{check_compaction_ratio, compaction_bench};

#[test]
fn test_tiered_compaction_converges() {
    let dir = tempdir().unwrap();
    let storage = MiniLsm::open(
        &dir,
        LsmStorageOptions::default_for_compaction_test(CompactionOptions::Tiered(
            TieredCompactionOptions {
                num_tiers: 3,
                max_size_amplification_percent: 200,
                size_ratio: 1,
                min_merge_width: 2,
                max_merge_width: None,
            },
        )),
    )
    .unwrap();

    compaction_bench(storage.clone());
    check_compaction_ratio(storage.clone());
}

#[test]
fn test_tiered_compaction_capped_merge_preserves_tombstones() {
    let dir = tempdir().unwrap();
    let tiered_options = TieredCompactionOptions {
        num_tiers: 3,
        max_size_amplification_percent: 300,
        size_ratio: 100,
        min_merge_width: 2,
        max_merge_width: Some(2),
    };
    let storage = Arc::new(
        LsmStorageInner::open(
            &dir,
            LsmStorageOptions::default_for_compaction_test(CompactionOptions::Tiered(
                tiered_options.clone(),
            )),
        )
        .unwrap(),
    );

    // Tier 1 (oldest, bottom): live value for k1.
    storage.put(b"k1", b"v1").unwrap();
    storage
        .force_freeze_memtable(&storage.state_lock.lock())
        .unwrap();
    storage.force_flush_next_imm_memtable().unwrap();

    // Tier 2 (middle): tombstone deleting k1.
    storage.delete(b"k1").unwrap();
    storage
        .force_freeze_memtable(&storage.state_lock.lock())
        .unwrap();
    storage.force_flush_next_imm_memtable().unwrap();

    // Tier 3 (newest): unrelated key k2 so Trigger 3 merges only the top 2 tiers.
    storage.put(b"k2", b"v2").unwrap();
    storage
        .force_freeze_memtable(&storage.state_lock.lock())
        .unwrap();
    storage.force_flush_next_imm_memtable().unwrap();

    let snapshot = storage.state.read().clone();
    assert_eq!(snapshot.levels.len(), 3);

    // Verify Trigger 3 marks bottom_tier_included = false when capped by max_merge_width.
    let controller = TieredCompactionController::new(tiered_options);
    let task = controller
        .generate_compaction_task(&snapshot)
        .expect("Trigger 3 should schedule a capped merge");
    assert_eq!(task.tiers.len(), 2);
    assert!(!task.bottom_tier_included);

    // Running compaction must keep the tombstone for k1 so the older bottom tier cannot resurrect it.
    storage.trigger_compaction().unwrap();
    assert_eq!(storage.state.read().levels.len(), 2);
    assert_eq!(storage.get(b"k1").unwrap(), None);
    assert_eq!(storage.get(b"k2").unwrap(), Some(Bytes::from_static(b"v2")));
}
