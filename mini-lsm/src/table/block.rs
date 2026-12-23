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

mod builder;
mod iterator;

use std::{cmp::Ordering, ops::Range, sync::Arc};

use crate::internal_key::KeySlice;
pub use builder::BlockBuilder;
use bytes::{Buf, BufMut, Bytes};
pub use iterator::BlockIterator;

pub(crate) const SIZEOF_U16: usize = std::mem::size_of::<u16>();

/// A block is the smallest unit of read and caching in LSM tree. It is a collection of sorted key-value pairs.
pub struct Block {
    pub(crate) data: Bytes,
    pub(crate) offsets: Vec<u16>,
}

/// A visible version, including tombstones. Only the winner across SSTs
/// materializes a value, so losing candidates never copy or slice their data.
pub(crate) struct BlockHit {
    block: Arc<Block>,
    pub(crate) ts: u64,
    value: Range<usize>,
}

impl BlockHit {
    pub(crate) fn into_value(self) -> Option<Bytes> {
        if self.value.is_empty() {
            return None;
        }
        // Limit SST bytes pinned by a result after cache eviction.
        const MAX_RETAINED_RATIO: usize = 4;
        let stored_len = self.block.encoded_len() + size_of::<u32>(); // includes CRC
        Some(if self.value.len() * MAX_RETAINED_RATIO < stored_len {
            Bytes::copy_from_slice(&self.block.data[self.value])
        } else {
            self.block.data.slice(self.value)
        })
    }
}

impl Block {
    /// Search compressed entries using this block's first user key from SST metadata.
    pub(crate) fn lookup(self: Arc<Self>, first_key: &[u8], target: KeySlice) -> Option<BlockHit> {
        let key = target.key_ref();
        let (mut low, mut high) = (0, self.offsets.len());
        let mut best = None;
        while low < high {
            let mid = low + (high - low) / 2;
            let mut entry = &self.data[self.offsets[mid] as usize..];
            let overlap = entry.get_u16() as usize;
            let suffix_len = entry.get_u16() as usize;
            let (suffix, mut tail) = entry.split_at(suffix_len);

            // Compare prefix + suffix without reconstructing the key. A target
            // shorter than the shared prefix sorts before this entry.
            let (prefix, rest) = key.split_at(overlap.min(key.len()));
            match first_key[..overlap]
                .cmp(prefix)
                .then_with(|| suffix.cmp(rest))
            {
                Ordering::Less => low = mid + 1,
                Ordering::Greater => high = mid,
                Ordering::Equal => {
                    // Versions are newest first. Skip newer writes and keep
                    // searching left for the newest visible version.
                    let ts = tail.get_u64();
                    if ts > target.ts() {
                        low = mid + 1;
                    } else {
                        best = Some((ts, tail));
                        if ts == target.ts() {
                            break;
                        }
                        high = mid;
                    }
                }
            }
        }
        let (ts, mut tail) = best?;
        let len = tail.get_u16() as usize;
        let start = self.data.len() - tail.len();
        Some(BlockHit {
            block: self,
            ts,
            value: start..start + len,
        })
    }

    fn encoded_len(&self) -> usize {
        self.data.len() + (self.offsets.len() + 1) * SIZEOF_U16
    }

    /// Encode the internal data to the data layout illustrated in the course
    /// Note: You may want to recheck if any of the expected field is missing from your output
    pub fn encode(&self) -> Bytes {
        // On-disk layout: entries | entry offsets | number of entries.
        let mut buf = Vec::with_capacity(self.encoded_len());
        buf.extend_from_slice(&self.data);
        for offset in &self.offsets {
            buf.put_u16(*offset);
        }
        buf.put_u16(self.offsets.len() as u16);
        buf.into()
    }

    /// Decode from the data layout, transform the input `data` to a single `Block`
    pub fn decode(mut data: Bytes) -> Self {
        // The trailing entry count determines where the offset table starts.
        let num_entries = (&data[data.len() - SIZEOF_U16..]).get_u16() as usize;
        let data_end = data.len() - SIZEOF_U16 - num_entries * SIZEOF_U16;

        // Each offset points to the beginning of one encoded entry in `data`.
        let offsets = data[data_end..data.len() - SIZEOF_U16]
            .chunks_exact(SIZEOF_U16)
            .map(|mut offset| offset.get_u16())
            .collect();

        // Keep the verified read buffer, exposing only the entry region.
        data.truncate(data_end);
        Self { data, offsets }
    }
}
