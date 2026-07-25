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

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::lsm_storage::LsmStorageState;

#[derive(Debug, Serialize, Deserialize)]
pub struct LeveledCompactionTask {
    // if upper_level is `None`, then it is L0 compaction
    pub upper_level: Option<usize>,
    pub upper_level_sst_ids: Vec<usize>,
    pub lower_level: usize,
    pub lower_level_sst_ids: Vec<usize>,
    pub is_lower_level_bottom_level: bool,
}

#[derive(Debug, Clone)]
pub struct LeveledCompactionOptions {
    // The multiplier for the target size of each level.
    pub level_size_multiplier: usize,
    // The number of L0 SSTs that triggers a compaction into the base level.
    pub level0_file_num_compaction_trigger: usize,
    // The maximum number of levels (excluding L0) in the LSM tree.
    pub max_levels: usize,
    // The target size of the bottom level (L_max) in MB. The bottom level is the first level whose target size is at least this value. All levels above it have a target size of
    pub base_level_size_mb: usize,
}

pub struct LeveledCompactionController {
    options: LeveledCompactionOptions,
}

impl LeveledCompactionController {
    pub fn new(options: LeveledCompactionOptions) -> Self {
        Self { options }
    }

    fn find_overlapping_ssts(
        &self,
        snapshot: &LsmStorageState,
        sst_ids: &[usize],
        in_level: usize,
    ) -> Vec<usize> {
        // Key range covered by the given (upper-level) SSTs: [min first_key, max last_key].
        let begin_key = sst_ids
            .iter()
            .map(|id| snapshot.sstables[id].first_key().clone())
            .min()
            .unwrap();
        let end_key = sst_ids
            .iter()
            .map(|id| snapshot.sstables[id].last_key().clone())
            .max()
            .unwrap();

        // Collect every SST in `in_level` whose key range overlaps [begin_key, end_key].
        let mut overlapping = Vec::new();
        for sst_id in &snapshot.levels[in_level - 1].1 {
            let sst = &snapshot.sstables[sst_id];
            let first = sst.first_key();
            let last = sst.last_key();
            // Disjoint only when this SST is entirely left of or right of the range.
            if !(last < &begin_key || first > &end_key) {
                overlapping.push(*sst_id);
            }
        }
        overlapping
    }

    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<LeveledCompactionTask> {
        // compute the target size of every level (in bytes).
        let base_level_size_bytes = self.options.base_level_size_mb * 1024 * 1024;

        // Real (current) size of each level = sum of the table sizes of its SSTs.
        // `real_level_sizes[i]` corresponds to level `i + 1` (L0 is handled separately).
        let real_level_sizes: Vec<usize> = snapshot
            .levels
            .iter()
            .map(|(_, sst_ids)| {
                sst_ids
                    .iter()
                    .map(|id| snapshot.sstables[id].table_size() as usize)
                    .sum()
            })
            .collect();

        // `target_level_sizes[i]` is the target size of level `i + 1`.
        let mut target_level_sizes = vec![0usize; self.options.max_levels];

        // The bottom level always has a target size of at least `base_level_size_mb`.
        // Until the bottom level exceeds that threshold, every intermediate level keeps
        // a target size of 0 (it is wasteful to create intermediate levels for little data).
        target_level_sizes[self.options.max_levels - 1] =
            real_level_sizes[self.options.max_levels - 1].max(base_level_size_bytes);

        // Walk upwards from the bottom: each level's target is the level below divided by
        // `level_size_multiplier`. Stop propagating once a target drops below
        // `base_level_size_mb`, so at most one level can have a positive target below the
        // base size — all levels above it stay at 0.
        for i in (0..self.options.max_levels - 1).rev() {
            let next_level_size = target_level_sizes[i + 1];
            if next_level_size <= base_level_size_bytes {
                break;
            }
            target_level_sizes[i] = next_level_size / self.options.level_size_multiplier;
        }

        // the base level is the first (highest) level with a positive target size.
        // L0 SSTs are compacted into this level instead of always going to L1.
        let base_level = target_level_sizes
            .iter()
            .position(|&size| size > 0)
            .map(|idx| idx + 1)
            .unwrap_or(self.options.max_levels);

        // L0 compaction has the highest priority. When the number of L0 SSTs reaches the
        // trigger, compact all of them into the base level (not always L1), together with
        // the base-level SSTs that overlap their key range.
        if snapshot.l0_sstables.len() >= self.options.level0_file_num_compaction_trigger {
            let lower_level_sst_ids =
                self.find_overlapping_ssts(snapshot, &snapshot.l0_sstables, base_level);
            return Some(LeveledCompactionTask {
                upper_level: None,
                upper_level_sst_ids: snapshot.l0_sstables.clone(),
                lower_level: base_level,
                lower_level_sst_ids,
                is_lower_level_bottom_level: base_level == self.options.max_levels,
            });
        }

        // Below L0, decide which level to compact by priority = real / target.
        // Only levels whose ratio is > 1.0 are candidates; the one with the largest ratio is
        // compacted into the level below it. Levels with a target size of 0 (above the base
        // level) are never candidates, and the bottom level always has target >= real, so its
        // ratio can never exceed 1.0 — it is never chosen as an upper level.
        let mut priorities: Vec<(f64, usize)> = Vec::new();
        for level in 1..=self.options.max_levels {
            let target = target_level_sizes[level - 1];
            if target == 0 {
                continue;
            }
            let ratio = real_level_sizes[level - 1] as f64 / target as f64;
            if ratio > 1.0 {
                priorities.push((ratio, level));
            }
        }
        // Largest ratio first; ties keep the upper (smaller-numbered) level.
        priorities.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());

        if let Some(&(_, upper_level)) = priorities.first() {
            // Pick the single oldest SST (smallest id) from the chosen upper level,
            // then gather the lower-level SSTs that overlap its key range.
            let oldest_sst_id = *snapshot.levels[upper_level - 1].1.iter().min().unwrap();
            let upper_level_sst_ids = vec![oldest_sst_id];
            let lower_level = upper_level + 1;
            let lower_level_sst_ids =
                self.find_overlapping_ssts(snapshot, &upper_level_sst_ids, lower_level);
            return Some(LeveledCompactionTask {
                upper_level: Some(upper_level),
                upper_level_sst_ids,
                lower_level,
                lower_level_sst_ids,
                is_lower_level_bottom_level: lower_level == self.options.max_levels,
            });
        }

        None
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &LeveledCompactionTask,
        output: &[usize],
        in_recovery: bool,
    ) -> (LsmStorageState, Vec<usize>) {
        let mut snapshot = snapshot.clone();
        let mut files_to_remove = Vec::new();

        let upper_ids: HashSet<usize> = task.upper_level_sst_ids.iter().copied().collect();
        let lower_ids: HashSet<usize> = task.lower_level_sst_ids.iter().copied().collect();

        // Remove the upper-level SSTs. `upper_level == None` means an L0 compaction; new L0
        // flushes may have arrived meanwhile, so remove only the ids named in the task.
        if let Some(upper_level) = task.upper_level {
            snapshot.levels[upper_level - 1]
                .1
                .retain(|id| !upper_ids.contains(id));
        } else {
            snapshot.l0_sstables.retain(|id| !upper_ids.contains(id));
        }
        files_to_remove.extend(task.upper_level_sst_ids.iter().copied());

        // Remove the overlapping lower-level SSTs and splice in the compaction output.
        snapshot.levels[task.lower_level - 1]
            .1
            .retain(|id| !lower_ids.contains(id));
        files_to_remove.extend(task.lower_level_sst_ids.iter().copied());

        let mut new_lower_level_ids = snapshot.levels[task.lower_level - 1].1.clone();
        new_lower_level_ids.extend(output.iter().copied());

        // Keep every non-L0 level sorted by first key. During recovery the SsTable objects
        // are not loaded yet, so the caller sorts afterwards instead.
        if !in_recovery {
            new_lower_level_ids.sort_by(|a, b| {
                snapshot.sstables[a]
                    .first_key()
                    .cmp(snapshot.sstables[b].first_key())
            });
        }
        snapshot.levels[task.lower_level - 1].1 = new_lower_level_ids;

        (snapshot, files_to_remove)
    }
}
