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

use bytes::{Buf, Bytes};

use crate::internal_key::{KeySlice, KeyVec};

use super::{Block, SIZEOF_U16};

/// Iterates on a block.
pub struct BlockIterator {
    /// The internal `Block`, wrapped by an `Arc`
    block: Arc<Block>,
    /// The current key, empty represents the iterator is invalid
    key: KeyVec,
    /// the current value range in the block.data, corresponds to the current key
    value_range: (usize, usize),
    /// Current index of the key-value pair, should be in range of [0, num_of_elements)
    idx: usize,
    /// The first key in the block
    first_key: KeyVec,
}

impl Block {
    fn first_key(&self) -> KeyVec {
        let offset = self.offsets[0] as usize;
        let mut entry = &self.data[offset..];
        let overlap_len = entry.get_u16();
        debug_assert_eq!(overlap_len, 0);
        let key_len = entry.get_u16() as usize;
        let key = entry[..key_len].to_vec();
        entry.advance(key_len);
        KeyVec::from_vec_with_ts(key, entry.get_u64())
    }
}

impl BlockIterator {
    fn new(block: Arc<Block>) -> Self {
        Self {
            first_key: block.first_key(),
            block,
            key: KeyVec::new(),
            value_range: (0, 0),
            idx: 0,
        }
    }

    /// Creates a block iterator and seek to the first entry.
    pub fn create_and_seek_to_first(block: Arc<Block>) -> Self {
        let mut iter = Self::new(block);
        iter.seek_to_first();
        iter
    }

    /// Creates a block iterator and seek to the first key that >= `key`.
    pub fn create_and_seek_to_key(block: Arc<Block>, key: KeySlice) -> Self {
        let mut iter = Self::new(block);
        iter.seek_to_key(key);
        iter
    }

    /// Returns the key of the current entry.
    pub fn key(&self) -> KeySlice<'_> {
        debug_assert!(self.is_valid(), "invalid iterator");
        self.key.as_key_slice()
    }

    /// Returns the value of the current entry.
    pub fn value(&self) -> &[u8] {
        debug_assert!(self.is_valid(), "invalid iterator");
        &self.block.data[self.value_range.0..self.value_range.1]
    }

    /// A returned slice can outlive cache eviction. Copy small values so
    /// retaining one result cannot pin more than 4x its size in SST bytes.
    pub(crate) fn value_bytes(&self) -> Bytes {
        const MAX_RETAINED_RATIO: usize = 4;
        let value = self.value();
        let stored_len = self.block.encoded_len() + size_of::<u32>(); // includes CRC
        if value.len() * MAX_RETAINED_RATIO < stored_len {
            Bytes::copy_from_slice(value)
        } else {
            self.block
                .data
                .slice(self.value_range.0..self.value_range.1)
        }
    }

    /// Returns true if the iterator is valid.
    /// Note: You may want to make use of `key`
    pub fn is_valid(&self) -> bool {
        !self.key.is_empty()
    }

    /// Seeks to the first key in the block.
    pub fn seek_to_first(&mut self) {
        self.seek_to(0);
    }

    /// Seeks to the entry at `idx`, or invalidates the iterator when out of bounds.
    fn seek_to(&mut self, idx: usize) {
        self.idx = idx;
        if idx >= self.block.offsets.len() {
            self.key.clear();
            self.value_range = (0, 0);
            return;
        }

        self.seek_to_offset(self.block.offsets[idx] as usize);
    }

    /// Decodes one entry and updates the current key and value range.
    fn seek_to_offset(&mut self, offset: usize) {
        let mut entry = &self.block.data[offset..];
        let overlap_len = entry.get_u16() as usize;
        let key_suffix_len = entry.get_u16() as usize;
        let key_suffix = &entry[..key_suffix_len];

        // Reconstruct the full key from the block's first key and this entry's suffix.
        self.key.clear();
        self.key.append(&self.first_key.key_ref()[..overlap_len]);
        self.key.append(key_suffix);

        entry.advance(key_suffix_len);
        self.key.set_ts(entry.get_u64());
        let value_len = entry.get_u16() as usize;
        let value_start = offset + SIZEOF_U16 * 3 + std::mem::size_of::<u64>() + key_suffix_len;
        self.value_range = (value_start, value_start + value_len);
    }

    /// Move to the next key in the block.
    pub fn next(&mut self) {
        self.seek_to(self.idx + 1);
    }

    /// Seek to the first key that >= `key`.
    /// Note: You should assume the key-value pairs in the block are sorted when being added by
    /// callers.
    pub fn seek_to_key(&mut self, key: KeySlice) {
        // Find the lower bound: the first entry whose key is not less than `key`.
        let mut low = 0;
        let mut high = self.block.offsets.len();
        while low < high {
            let mid = low + (high - low) / 2;
            self.seek_to(mid);

            if self.key() < key {
                low = mid + 1;
            } else {
                high = mid;
            }
        }

        self.seek_to(low);
    }
}
