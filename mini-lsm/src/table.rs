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

pub(crate) mod block;
pub(crate) mod bloom;
mod builder;
mod concat_iterator;
mod iterator;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail, ensure};
pub use builder::SsTableBuilder;
use bytes::{Buf, BufMut};
pub(crate) use concat_iterator::SstConcatIterator;
pub use iterator::SsTableIterator;

use crate::internal_key::{KeyBytes, KeySlice};
use crate::table::block::{Block, BlockIterator};

use self::bloom::Bloom;

#[cfg(not(feature = "quick-cache"))]
pub type BlockCache = moka::sync::Cache<(usize, usize), Arc<Block>>;
#[cfg(feature = "quick-cache")]
pub type BlockCache = quick_cache::sync::Cache<(usize, usize), Arc<Block>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockMeta {
    /// Offset of this data block.
    pub offset: usize,
    /// The first key of the data block.
    pub first_key: KeyBytes,
    /// The last key of the data block.
    pub last_key: KeyBytes,
}

impl BlockMeta {
    /// Encode block meta to a buffer.
    /// You may add extra fields to the buffer,
    /// in order to help keep track of `first_key` when decoding from the same buffer in the future.
    pub fn encode_block_meta(block_meta: &[BlockMeta], max_ts: u64, buf: &mut Vec<u8>) {
        let mut estimated_size = std::mem::size_of::<u32>(); // number of blocks
        for meta in block_meta {
            estimated_size += std::mem::size_of::<u32>(); // block offset
            estimated_size += std::mem::size_of::<u16>(); // first key length
            estimated_size += meta.first_key.raw_len();
            estimated_size += std::mem::size_of::<u16>(); // last key length
            estimated_size += meta.last_key.raw_len();
        }
        estimated_size += std::mem::size_of::<u64>(); // max timestamp
        estimated_size += std::mem::size_of::<u32>(); // checksum

        // Layout per block: offset | first_key_len | first_key | first_ts | last_key_len |
        // last_key | last_ts. The max timestamp is stored once after all block metadata.
        buf.reserve(estimated_size);
        let original_len = buf.len();
        buf.put_u32(block_meta.len() as u32);
        for meta in block_meta {
            buf.put_u32(meta.offset as u32);
            buf.put_u16(meta.first_key.key_len() as u16);
            buf.put_slice(meta.first_key.key_ref());
            buf.put_u64(meta.first_key.ts());
            buf.put_u16(meta.last_key.key_len() as u16);
            buf.put_slice(meta.last_key.key_ref());
            buf.put_u64(meta.last_key.ts());
        }
        buf.put_u64(max_ts);
        buf.put_u32(crc32fast::hash(&buf[original_len..]));
        assert_eq!(estimated_size, buf.len() - original_len);
    }

    /// Decode block meta from a buffer.
    pub fn decode_block_meta(mut buf: &[u8]) -> Result<(Vec<BlockMeta>, u64)> {
        ensure!(
            buf.len() >= std::mem::size_of::<u32>() * 2 + std::mem::size_of::<u64>(),
            "block metadata is too short"
        );
        let checksum_offset = buf.len() - 4;
        let checksum = (&buf[checksum_offset..]).get_u32();
        if checksum != crc32fast::hash(&buf[..checksum_offset]) {
            bail!("block metadata checksum mismatched");
        }
        buf = &buf[..checksum_offset];

        let mut block_meta = Vec::new();
        let num_blocks = buf.get_u32() as usize;
        for _ in 0..num_blocks {
            ensure!(buf.remaining() >= 24, "malformed block metadata entry");
            let offset = buf.get_u32() as usize;
            let first_key_len = buf.get_u16() as usize;
            ensure!(
                buf.remaining() >= first_key_len + std::mem::size_of::<u64>() + 2,
                "malformed first key in block metadata"
            );
            let first_key = buf.copy_to_bytes(first_key_len);
            let first_key_ts = buf.get_u64();
            let last_key_len = buf.get_u16() as usize;
            ensure!(
                buf.remaining() >= last_key_len + std::mem::size_of::<u64>(),
                "malformed last key in block metadata"
            );
            let last_key = buf.copy_to_bytes(last_key_len);
            let last_key_ts = buf.get_u64();
            block_meta.push(BlockMeta {
                offset,
                first_key: KeyBytes::from_bytes_with_ts(first_key, first_key_ts),
                last_key: KeyBytes::from_bytes_with_ts(last_key, last_key_ts),
            });
        }
        ensure!(
            !block_meta.is_empty(),
            "SST must contain at least one data block"
        );
        ensure!(
            buf.remaining() >= std::mem::size_of::<u64>(),
            "missing max timestamp in block metadata"
        );
        let max_ts = buf.get_u64();
        ensure!(
            !buf.has_remaining(),
            "trailing bytes in block metadata section"
        );
        Ok((block_meta, max_ts))
    }
}

/// A file object.
pub struct FileObject(Option<File>, u64);

impl FileObject {
    pub fn read(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let mut data = vec![0; len as usize];
        self.0
            .as_ref()
            .unwrap()
            .read_exact_at(&mut data[..], offset)?;
        Ok(data)
    }

    pub fn size(&self) -> u64 {
        self.1
    }

    /// Create a new file object (day 2) and write the file to the disk (day 4).
    pub fn create(path: &Path, data: Vec<u8>) -> Result<Self> {
        std::fs::write(path, &data)?;
        File::open(path)?.sync_all()?;
        Ok(FileObject(
            Some(File::options().read(true).write(false).open(path)?),
            data.len() as u64,
        ))
    }

    pub fn open(path: &Path) -> Result<Self> {
        let file = File::options().read(true).write(false).open(path)?;
        let size = file.metadata()?.len();
        Ok(FileObject(Some(file), size))
    }
}

/// An SSTable.
pub struct SsTable {
    /// The actual storage unit of SsTable, the format is as above.
    pub(crate) file: FileObject,
    /// The meta blocks that hold info for data blocks.
    pub(crate) block_meta: Vec<BlockMeta>,
    /// The offset that indicates the start point of meta blocks in `file`.
    pub(crate) block_meta_offset: usize,
    id: usize,
    block_cache: Option<Arc<BlockCache>>,
    first_key: KeyBytes,
    last_key: KeyBytes,
    pub(crate) bloom: Option<Bloom>,
    /// The maximum timestamp stored in this SST, implemented in week 3.
    max_ts: u64,
}

impl SsTable {
    #[cfg(test)]
    pub(crate) fn open_for_test(file: FileObject) -> Result<Self> {
        Self::open(0, None, file)
    }

    /// Open SSTable from a file.
    pub fn open(id: usize, block_cache: Option<Arc<BlockCache>>, file: FileObject) -> Result<Self> {
        let len = file.size();
        // The last 4 bytes point to the bloom filter, and the metadata offset sits right before it.
        let raw_bloom_offset = file.read(len - 4, 4)?;
        let bloom_offset = (&raw_bloom_offset[..]).get_u32() as u64;
        let raw_bloom = file.read(bloom_offset, len - 4 - bloom_offset)?;
        let bloom = Bloom::decode(&raw_bloom)?;
        let raw_meta_offset = file.read(bloom_offset - 4, 4)?;
        let block_meta_offset = (&raw_meta_offset[..]).get_u32() as u64;
        let raw_meta = file.read(block_meta_offset, bloom_offset - 4 - block_meta_offset)?;
        let (block_meta, max_ts) = BlockMeta::decode_block_meta(&raw_meta[..])?;
        Ok(Self {
            file,
            first_key: block_meta.first().unwrap().first_key.clone(),
            last_key: block_meta.last().unwrap().last_key.clone(),
            block_meta,
            block_meta_offset: block_meta_offset as usize,
            id,
            block_cache,
            bloom: Some(bloom),
            max_ts,
        })
    }

    /// Create a mock SST with only first key + last key metadata
    pub fn create_meta_only(
        id: usize,
        file_size: u64,
        first_key: KeyBytes,
        last_key: KeyBytes,
    ) -> Self {
        Self {
            file: FileObject(None, file_size),
            block_meta: vec![],
            block_meta_offset: 0,
            id,
            block_cache: None,
            first_key,
            last_key,
            bloom: None,
            max_ts: 0,
        }
    }

    /// Read a block from the disk.
    pub fn read_block(&self, block_idx: usize) -> Result<Arc<Block>> {
        let offset = self.block_meta[block_idx].offset;
        // A block ends at the next block's offset; the last block ends where metadata begins.
        let offset_end = self
            .block_meta
            .get(block_idx + 1)
            .map_or(self.block_meta_offset, |meta| meta.offset);
        ensure!(
            offset_end >= offset + 4,
            "block data is too short to contain checksum"
        );
        let mut block_data_with_checksum = self
            .file
            .read(offset as u64, (offset_end - offset) as u64)?;
        let block_len = block_data_with_checksum.len() - 4;
        let checksum = (&block_data_with_checksum[block_len..]).get_u32();
        let block_data = &block_data_with_checksum[..block_len];
        if checksum != crc32fast::hash(block_data) {
            bail!("block checksum mismatched");
        }
        block_data_with_checksum.truncate(block_len);
        Ok(Arc::new(Block::decode(block_data_with_checksum.into())))
    }

    /// Share only verified, immutable blocks. Concurrent misses for the same
    /// block share one read, and a failed read leaves the key retryable.
    pub fn read_block_cached(&self, block_idx: usize) -> Result<Arc<Block>> {
        let Some(cache) = &self.block_cache else {
            return self.read_block(block_idx);
        };
        let key = (self.id, block_idx);
        let load = || self.read_block(block_idx);
        #[cfg(feature = "quick-cache")]
        return cache.get_or_insert_with(&key, load);
        #[cfg(not(feature = "quick-cache"))]
        cache.try_get_with(key, load).map_err(|err| {
            Arc::try_unwrap(err).unwrap_or_else(|shared| anyhow::anyhow!("{shared:#}"))
        })
    }

    /// Seek directly to the newest version visible at the target timestamp.
    pub(crate) fn lookup(&self, target: KeySlice, hash: u32) -> Result<Option<BlockIterator>> {
        if self.first_key.key_ref() > target.key_ref()
            || self.last_key.as_key_slice() < target
            || self
                .bloom
                .as_ref()
                .is_some_and(|bloom| !bloom.may_contain(hash))
        {
            return Ok(None);
        }

        // The first block ending at or after target contains the lower bound,
        // even if the key's newer versions fill several preceding blocks.
        let index = self
            .block_meta
            .partition_point(|meta| meta.last_key.as_key_slice() < target);
        if self.block_meta[index].first_key.key_ref() > target.key_ref() {
            return Ok(None);
        }
        // Different snapshots can share a block, but must seek independently.
        let hit = BlockIterator::create_and_seek_to_key(self.read_block_cached(index)?, target);
        Ok((hit.is_valid() && hit.key().key_ref() == target.key_ref()).then_some(hit))
    }

    /// Find the block that may contain `key`.
    /// Note: You may want to make use of the `first_key` stored in `BlockMeta`.
    /// You may also assume the key-value pairs stored in each consecutive block are sorted.
    pub fn find_block_idx(&self, key: KeySlice) -> usize {
        self.block_meta
            .partition_point(|meta| meta.first_key.as_key_slice() <= key)
            .saturating_sub(1)
    }

    /// Get number of data blocks.
    pub fn num_of_blocks(&self) -> usize {
        self.block_meta.len()
    }

    pub fn first_key(&self) -> &KeyBytes {
        &self.first_key
    }

    pub fn last_key(&self) -> &KeyBytes {
        &self.last_key
    }

    pub fn table_size(&self) -> u64 {
        self.file.1
    }

    pub fn sst_id(&self) -> usize {
        self.id
    }

    pub fn max_ts(&self) -> u64 {
        self.max_ts
    }
}
