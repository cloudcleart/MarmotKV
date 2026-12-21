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
use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, Bytes};
use mini_skiplist::LockFreeSkipList;
use parking_lot::Mutex;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;

use crate::internal_key::{KeyBytes, KeySlice};

pub struct Wal {
    file: Arc<Mutex<BufWriter<File>>>,
}

impl Wal {
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .create_new(true)
            .write(true)
            .open(path)
            .context("failed to create WAL")?;
        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    pub fn recover(
        path: impl AsRef<Path>,
        skiplist: &LockFreeSkipList<KeyBytes, Bytes>,
    ) -> Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .context("failed to recover WAL")?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        let mut cursor = buf.as_slice();
        while cursor.has_remaining() {
            ensure!(cursor.remaining() >= 4, "malformed WAL batch header");
            let batch_size = cursor.get_u32() as usize;
            let required_size = batch_size
                .checked_add(4)
                .context("WAL batch size overflow")?;
            ensure!(cursor.remaining() >= required_size, "incomplete WAL batch");

            let body = &cursor[..batch_size];
            let expected_checksum = u32::from_be_bytes(
                cursor[batch_size..required_size]
                    .try_into()
                    .expect("checksum has a fixed size"),
            );
            if expected_checksum != crc32fast::hash(body) {
                bail!("WAL batch checksum mismatched");
            }

            let mut batch_cursor = body;
            let mut entries = Vec::new();
            while batch_cursor.has_remaining() {
                ensure!(
                    batch_cursor.remaining() >= 2,
                    "malformed WAL record key length"
                );
                let key_len = batch_cursor.get_u16() as usize;
                ensure!(key_len != 0, "malformed WAL record: empty key");
                ensure!(
                    batch_cursor.remaining() >= key_len + 8 + 2,
                    "malformed WAL record key"
                );
                let key = Bytes::copy_from_slice(&batch_cursor[..key_len]);
                batch_cursor.advance(key_len);

                let ts = batch_cursor.get_u64();
                let value_len = batch_cursor.get_u16() as usize;
                ensure!(
                    batch_cursor.remaining() >= value_len,
                    "malformed WAL record value"
                );
                let value = Bytes::copy_from_slice(&batch_cursor[..value_len]);
                batch_cursor.advance(value_len);
                entries.push((key, ts, value));
            }

            for (key, ts, value) in entries {
                skiplist.insert(KeyBytes::from_bytes_with_ts(key, ts), value);
            }
            cursor.advance(required_size);
        }

        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    pub(super) fn checked_len(prefix: usize, key: &[u8], value: &[u8]) -> Result<usize> {
        ensure!(!key.is_empty(), "key must not be empty");
        ensure!(key.len() <= u16::MAX as usize, "WAL key is too large");
        ensure!(value.len() <= u16::MAX as usize, "WAL value is too large");
        // Two u16 lengths and one u64 timestamp per record.
        let len = prefix
            .checked_add(12 + key.len() + value.len())
            .context("WAL batch is too large")?;
        ensure!(len <= u32::MAX as usize, "WAL batch is too large");
        Ok(len)
    }

    pub fn put_batch<'a>(
        &self,
        data: impl Iterator<Item = (KeySlice<'a>, &'a [u8])>,
    ) -> Result<()> {
        // Encode directly into a single frame, reserving the length prefix.
        let mut batch = smallvec::SmallVec::<[u8; 64]>::new();
        batch.extend_from_slice(&[0; 4]);
        for (key, value) in data {
            Self::checked_len(batch.len() - 4, key.key_ref(), value)?;
            batch.extend_from_slice(&(key.key_len() as u16).to_be_bytes());
            batch.extend_from_slice(key.key_ref());
            batch.extend_from_slice(&key.ts().to_be_bytes());
            batch.extend_from_slice(&(value.len() as u16).to_be_bytes());
            batch.extend_from_slice(value);
        }
        let len = (batch.len() - 4) as u32;
        batch[..4].copy_from_slice(&len.to_be_bytes());
        let checksum = crc32fast::hash(&batch[4..]);
        batch.extend_from_slice(&checksum.to_be_bytes());
        self.file.lock().write_all(&batch)?;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        let mut file = self.file.lock();
        file.flush()?;
        file.get_mut().sync_all()?;
        Ok(())
    }
}
