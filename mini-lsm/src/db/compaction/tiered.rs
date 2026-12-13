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

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::db::engine::LsmStorageState;

#[derive(Debug, Serialize, Deserialize)]
pub struct TieredCompactionTask {
    pub tiers: Vec<(usize, Vec<usize>)>,
    pub bottom_tier_included: bool,
}

#[derive(Debug, Clone)]
pub struct TieredCompactionOptions {
    pub num_tiers: usize,
    pub max_size_amplification_percent: usize,
    pub size_ratio: usize,
    pub min_merge_width: usize,
    pub max_merge_width: Option<usize>,
}

pub struct TieredCompactionController {
    options: TieredCompactionOptions,
}

impl TieredCompactionController {
    pub fn new(options: TieredCompactionOptions) -> Self {
        Self { options }
    }

    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<TieredCompactionTask> {
        // Tiered compaction has no L0: every flush becomes a new tier directly,
        // so L0 must always be empty by the time we get here.
        assert!(
            snapshot.l0_sstables.is_empty(),
            "should not add l0 ssts in tiered compaction"
        );

        // Precondition: only consider compacting once there are at least
        // `num_tiers` sorted runs. Below that threshold the tree is within its
        // target run count and no trigger is meaningful yet.
        if snapshot.levels.len() < self.options.num_tiers {
            return None;
        }

        // Trigger 1: space amplification ratio. The amplification ratio
        // estimates the extra space cost as the size of all but the last tier
        // (the engine size) relative to the last tier (the live data size).
        // When it grows too large, compact everything into a single tier.
        let mut engine_size = 0;
        for (_tier_id, files) in &snapshot.levels[..snapshot.levels.len() - 1] {
            engine_size += files.len();
        }
        let last_tier_size = snapshot.levels.last().unwrap().1.len();
        let space_amp_ratio = (engine_size as f64) / (last_tier_size as f64) * 100.0;
        if space_amp_ratio >= self.options.max_size_amplification_percent as f64 {
            println!("compaction triggered by space amplification ratio: {space_amp_ratio}");
            return Some(TieredCompactionTask {
                tiers: snapshot.levels.clone(),
                bottom_tier_included: true,
            });
        }

        // Trigger 2: size ratio. Walking from the newest tier, keep a running
        // sum `prev_tiers_size` of the tiers seen so far. When the *next* tier
        // is more than (100 + size_ratio)% of that accumulated prefix, the
        // prefix has closed off as a group of similarly-sized small runs, so
        // merge those runs together. Require at least `min_merge_width` tiers so
        // we never merge too few runs at a time. This trigger only ever merges
        // upper tiers, so it never reaches the bottom level.
        let size_ratio_trigger = (100.0 + self.options.size_ratio as f64) / 100.0;
        let mut prev_tiers_size = 0;
        for id in 0..snapshot.levels.len() - 1 {
            prev_tiers_size += snapshot.levels[id].1.len();
            let next_tier_size = snapshot.levels[id + 1].1.len();
            let current_size_ratio = next_tier_size as f64 / prev_tiers_size as f64;
            if current_size_ratio > size_ratio_trigger && id + 1 >= self.options.min_merge_width {
                println!(
                    "compaction triggered by size ratio: {}",
                    current_size_ratio * 100.0
                );
                return Some(TieredCompactionTask {
                    tiers: snapshot.levels[..=id].to_vec(),
                    bottom_tier_included: false,
                });
            }
        }

        // Trigger 3: reduce sorted runs. Neither trigger above fired but we are
        // still over `num_tiers`, so force-merge the newest tiers to pull the
        // run count back down. Merge as many tiers as allowed, capped by
        // `max_merge_width` if configured.
        let num_tiers_to_take = snapshot
            .levels
            .len()
            .min(self.options.max_merge_width.unwrap_or(usize::MAX));
        println!("compaction triggered by reducing sorted runs");
        Some(TieredCompactionTask {
            tiers: snapshot.levels[..num_tiers_to_take].to_vec(),
            bottom_tier_included: snapshot.levels.len() == num_tiers_to_take,
        })
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &TieredCompactionTask,
        output: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        assert!(
            snapshot.l0_sstables.is_empty(),
            "should not add l0 ssts in tiered compaction"
        );
        let mut snapshot = snapshot.clone();

        // Index the tiers this task consumed so we can both detect them while
        // walking `levels` in order and verify none changed since the task was
        // generated.
        let mut tier_to_remove = task
            .tiers
            .iter()
            .map(|(tier_id, files)| (*tier_id, files))
            .collect::<HashMap<_, _>>();

        let mut levels = Vec::new();
        let mut new_tier_added = false;
        let mut files_to_remove = Vec::new();
        for (tier_id, files) in &snapshot.levels {
            if let Some(consumed_files) = tier_to_remove.remove(tier_id) {
                // This tier was compacted away; its files are now dead.
                assert_eq!(
                    consumed_files, files,
                    "file changed after the compaction task is generated"
                );
                files_to_remove.extend(files.iter().copied());
            } else {
                // Untouched tier, keep it in place.
                levels.push((*tier_id, files.clone()));
            }
            // Insert the single merged tier at the position of the last consumed
            // tier, preserving newest-to-oldest ordering. Its id is the first
            // output SST id.
            if tier_to_remove.is_empty() && !new_tier_added {
                new_tier_added = true;
                // A bottom merge can discard every key as a tombstone.
                if let Some(&id) = output.first() {
                    levels.push((id, output.to_vec()));
                }
            }
        }
        assert!(
            tier_to_remove.is_empty(),
            "some tiers in the compaction task were not found in the snapshot"
        );

        snapshot.levels = levels;
        (snapshot, files_to_remove)
    }
}
