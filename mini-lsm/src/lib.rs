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

mod db;
mod internal_key;
mod iterators;
mod table;

pub use crate::db::compaction::{
    CompactionOptions, LeveledCompactionOptions, SimpleLeveledCompactionOptions,
    TieredCompactionOptions,
};
pub use crate::db::engine::{
    CompactionFilter, LsmStorageOptions, MiniLsm, StorageStats, WriteBatchRecord,
};
pub use crate::db::mvcc::txn::{Transaction, TxnIterator};
pub use crate::iterators::StorageIterator;

/// Unstable implementation details used by the bundled development tools.
///
/// Items in this module are not part of Mini-LSM's stable public API.
#[doc(hidden)]
pub mod internal {
    /// Report the actual backend even when Cargo unifies features across crates.
    pub const BLOCK_CACHE_BACKEND: &str = if cfg!(feature = "quick-cache") {
        "quick_cache"
    } else {
        "moka"
    };

    pub use crate::db::compaction::{
        LeveledCompactionController, SimpleLeveledCompactionController, TieredCompactionController,
    };
    pub use crate::db::engine::LsmStorageState;
    pub use crate::db::mem_table::MemTable;
    pub use crate::internal_key::KeyBytes;
    pub use crate::table::SsTable;
}

#[cfg(test)]
mod tests;
