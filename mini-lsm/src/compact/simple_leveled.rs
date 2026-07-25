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

#[derive(Debug, Clone)]
pub struct SimpleLeveledCompactionOptions {
    pub size_ratio_percent: usize,
    pub level0_file_num_compaction_trigger: usize,
    pub max_levels: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SimpleLeveledCompactionTask {
    // if upper_level is `None`, then it is L0 compaction
    pub upper_level: Option<usize>,
    // the SST ids of the upper level to be compacted
    pub upper_level_sst_ids: Vec<usize>,
    // the lower level to be compacted
    pub lower_level: usize,
    // the SST ids of the lower level to be compacted
    pub lower_level_sst_ids: Vec<usize>,
    // whether the lower level is the bottom level (L_max)
    pub is_lower_level_bottom_level: bool,
}

pub struct SimpleLeveledCompactionController {
    options: SimpleLeveledCompactionOptions,
}

impl SimpleLeveledCompactionController {
    pub fn new(options: SimpleLeveledCompactionOptions) -> Self {
        Self { options }
    }

    /// Generates a compaction task.
    ///
    /// Returns `None` if no compaction needs to be scheduled. The order of SSTs in the compaction task id vector matters.
    pub fn generate_compaction_task(
        &self,
        snapshot: &LsmStorageState,
    ) -> Option<SimpleLeveledCompactionTask> {
        // No persistent levels (max_levels == 0): nothing to compact.
        if self.options.max_levels == 0 {
            return None;
        }

        // The LSM state is initialized with `max_levels` empty levels (L1..=L_max).
        // Invariant check: `levels` length must always equal `max_levels`.
        // Note `snapshot.levels` is a 0-based Vec, so `levels[i]` is level L(i+1).
        assert_eq!(snapshot.levels.len(), self.options.max_levels);

        // ---------- Trigger 1: L0 file-count trigger ----------
        // When the number of L0 SSTs reaches the threshold, merge all of L0 into L1.
        // L0 is special: its SSTs have overlapping key ranges, so they live in
        // `l0_sstables` rather than `levels`. We use `upper_level = None` to mark
        // that this is an L0 compaction.
        if snapshot.l0_sstables.len() >= self.options.level0_file_num_compaction_trigger {
            return Some(SimpleLeveledCompactionTask {
                upper_level: None, // None means the upper level is L0
                upper_level_sst_ids: snapshot.l0_sstables.clone(),
                lower_level: 1, // 1-based: lower level is L1
                lower_level_sst_ids: snapshot.levels[0].1.clone(), // levels[0] == L1
                // If there is only one level (max_levels == 1), L1 is the bottom level.
                is_lower_level_bottom_level: self.options.max_levels == 1,
            });
        }

        // ---------- Trigger 2: inter-level size-ratio trigger ----------
        // Check each upper level in L1..L(max_levels-1) (the lower level goes at most
        // to L_max, so the upper level only goes up to max_levels-1).
        // `upper_level` is the 1-based level number; subtract 1 when indexing the Vec.
        for upper_level in 1..self.options.max_levels {
            let upper_level_sst_ids = &snapshot.levels[upper_level - 1].1;
            // An empty upper level has nothing to push down; skip it.
            if upper_level_sst_ids.is_empty() {
                continue;
            }

            let lower_level = upper_level + 1;
            let lower_level_sst_ids = &snapshot.levels[lower_level - 1].1;

            // size_ratio = lower file count / upper file count.
            // When ratio * 100 < size_ratio_percent, the lower level is too "thin"
            // relative to the upper level (too many files have piled up on top), so we
            // push the upper level down to maintain the inter-level fanout.
            // Use integer cross-multiplication to avoid floating point:
            //   (lower / upper) * 100 < size_ratio_percent
            //   <=> lower * 100 < upper * size_ratio_percent
            if lower_level_sst_ids.len() * 100
                < upper_level_sst_ids.len() * self.options.size_ratio_percent
            {
                return Some(SimpleLeveledCompactionTask {
                    upper_level: Some(upper_level),
                    upper_level_sst_ids: upper_level_sst_ids.clone(),
                    lower_level,
                    lower_level_sst_ids: lower_level_sst_ids.clone(),
                    is_lower_level_bottom_level: lower_level == self.options.max_levels,
                });
            }
        }

        // No trigger fired -- the system has converged, no compaction needed.
        None
    }

    /// Apply the compaction result.
    ///
    /// The compactor will call this function with the compaction task and the list of SST ids generated. This function applies the
    /// result and generates a new LSM state. The functions should only change `l0_sstables` and `levels` without changing memtables
    /// and `sstables` hash map. Though there should only be one thread running compaction jobs, you should think about the case
    /// where an L0 SST gets flushed while the compactor generates new SSTs, and with that in mind, you should do some sanity checks
    /// in your implementation.
    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &SimpleLeveledCompactionTask,
        output: &[usize],
    ) -> (LsmStorageState, Vec<usize>) {
        // Work on a clone so we never mutate the state the caller still holds.
        let mut snapshot = snapshot.clone();
        // Collect every old SST id that was compacted away and should be deleted from disk.
        let mut files_to_remove = Vec::new();

        // ---------- Handle the upper level ----------
        if let Some(upper_level) = task.upper_level {
            // Case A: a regular Li -> L(i+1) compaction.
            // Sanity check: the upper level must not have changed since the task was
            // generated. Upper levels (L1 and below) are only touched by the compaction
            // thread, so they must exactly match what the task recorded.
            assert_eq!(
                snapshot.levels[upper_level - 1].1,
                task.upper_level_sst_ids,
                "upper level SSTs changed while compaction was running"
            );
            // The whole upper level is merged away: mark its files for deletion, then clear it.
            files_to_remove.extend(snapshot.levels[upper_level - 1].1.iter().copied());
            snapshot.levels[upper_level - 1].1.clear();
        } else {
            // Case B: an L0 -> L1 compaction.
            // L0 is subtle: while compaction runs, new memtables may be flushed and
            // prepended to `l0_sstables`. So we cannot clear L0 wholesale; we must
            // remove exactly the ids that participated in this compaction.
            files_to_remove.extend(task.upper_level_sst_ids.iter().copied());
            let mut compacted_l0_sst_ids = task
                .upper_level_sst_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>();
            // Drop the compacted L0 ids, keep any SST flushed in the meantime (where
            // `remove` returns false). We use `remove` instead of `contains` so the set
            // is drained as we go, letting us verify below that every id was matched.
            snapshot.l0_sstables = snapshot
                .l0_sstables
                .iter()
                .filter(|sst_id| !compacted_l0_sst_ids.remove(sst_id))
                .copied()
                .collect();
            // Any leftover in the set means a task-referenced L0 SST is no longer in the
            // current state -- the state is inconsistent.
            assert!(
                compacted_l0_sst_ids.is_empty(),
                "compacted L0 SSTs are missing from the current state"
            );
        }

        // ---------- Handle the lower level ----------
        // Same consistency check: the lower level must not have been touched by another
        // thread while compaction was running.
        assert_eq!(
            snapshot.levels[task.lower_level - 1].1,
            task.lower_level_sst_ids,
            "lower level SSTs changed while compaction was running"
        );
        // Mark all old lower-level files for deletion and replace the whole level with the
        // compaction output (already sorted and non-overlapping).
        files_to_remove.extend(snapshot.levels[task.lower_level - 1].1.iter().copied());
        snapshot.levels[task.lower_level - 1].1 = output.to_vec();

        (snapshot, files_to_remove)
    }
}
