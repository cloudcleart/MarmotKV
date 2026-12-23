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

use crate::internal_key::{KeySlice, KeyVec};
use bytes::BufMut;

use super::{Block, SIZEOF_U16};

/// Builds a block.
pub struct BlockBuilder {
    /// Offsets of each key-value entries.
    offsets: Vec<u16>,
    /// All serialized key-value pairs in the block.
    data: Vec<u8>,
    /// The expected block size.
    block_size: usize,
    /// The first key in the block
    first_key: KeyVec,
}

fn compute_overlap(first_key: KeySlice, key: KeySlice) -> usize {
    // Every key is compressed against the first key so entries can be decoded independently.
    first_key
        .key_ref()
        .iter()
        .zip(key.key_ref())
        .take_while(|(a, b)| a == b)
        .count()
}

impl BlockBuilder {
    /// Creates a new block builder.
    pub fn new(block_size: usize) -> Self {
        Self {
            offsets: Vec::new(),
            data: Vec::new(),
            block_size,
            first_key: KeyVec::new(),
        }
    }

    fn estimated_size(&self) -> usize {
        // Serialized size so far: entries, offset table, and trailing entry count.
        self.data.len() + self.offsets.len() * SIZEOF_U16 + SIZEOF_U16
    }

    /// Adds a key-value pair to the block. Returns false when the block is full.
    /// You may find the `bytes::BufMut` trait useful for manipulating binary data.
    #[must_use]
    pub fn add(&mut self, key: KeySlice, value: &[u8]) -> bool {
        assert!(!key.is_empty(), "key must not be empty");

        let overlap = compute_overlap(self.first_key.as_key_slice(), key);
        let key_suffix_len = key.key_len() - overlap;
        let entry_size = key_suffix_len + std::mem::size_of::<u64>() + value.len() + SIZEOF_U16 * 3;
        // Always accept the first entry, even if it alone exceeds the target block size.
        if !self.is_empty() && self.estimated_size() + entry_size + SIZEOF_U16 > self.block_size {
            return false;
        }

        // Record the start before appending the encoded entry.
        self.offsets.push(self.data.len() as u16);

        // Entry layout: overlap length | key suffix length | key suffix | timestamp | value
        // length | value.
        self.data.put_u16(overlap as u16);
        self.data.put_u16(key_suffix_len as u16);
        self.data.put_slice(&key.key_ref()[overlap..]);
        self.data.put_u64(key.ts());
        self.data.put_u16(value.len() as u16);
        self.data.put_slice(value);

        // The first key must be stored in full and becomes the compression base.
        if self.first_key.is_empty() {
            self.first_key = key.to_key_vec();
        }

        true
    }

    /// Check if there is no key-value pair in the block.
    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    /// Finalize the block.
    pub fn build(self) -> Block {
        assert!(!self.is_empty(), "block should not be empty");
        Block {
            data: self.data.into(),
            offsets: self.offsets,
        }
    }
}
