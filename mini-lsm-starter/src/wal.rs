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
use bytes::{Buf, BufMut, Bytes};
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;

use crate::key::{KeyBytes, KeySlice};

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

    pub fn recover(path: impl AsRef<Path>, skiplist: &SkipMap<KeyBytes, Bytes>) -> Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .context("failed to recover WAL")?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        let mut cursor = buf.as_slice();
        while cursor.has_remaining() {
            let record_start = buf.len() - cursor.len();
            ensure!(cursor.remaining() >= 2, "malformed WAL record key length");
            let key_len = cursor.get_u16() as usize;
            ensure!(
                cursor.remaining() >= key_len + 8 + 2,
                "malformed WAL record key"
            );
            let key = Bytes::copy_from_slice(&cursor[..key_len]);
            cursor.advance(key_len);

            let ts = cursor.get_u64();

            let value_len = cursor.get_u16() as usize;
            ensure!(
                cursor.remaining() >= value_len + 4,
                "malformed WAL record value"
            );
            let value = Bytes::copy_from_slice(&cursor[..value_len]);
            cursor.advance(value_len);

            let payload_end = buf.len() - cursor.len();
            let checksum = cursor.get_u32();
            if checksum != crc32fast::hash(&buf[record_start..payload_end]) {
                bail!("WAL record checksum mismatched");
            }
            skiplist.insert(KeyBytes::from_bytes_with_ts(key, ts), value);
        }

        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    pub fn put(&self, key: KeySlice, value: &[u8]) -> Result<()> {
        ensure!(key.key_len() <= u16::MAX as usize, "WAL key is too large");
        ensure!(value.len() <= u16::MAX as usize, "WAL value is too large");
        let mut file = self.file.lock();
        let mut buf = Vec::with_capacity(
            std::mem::size_of::<u16>() * 2
                + std::mem::size_of::<u64>()
                + key.key_len()
                + value.len()
                + std::mem::size_of::<u32>(),
        );
        buf.put_u16(key.key_len() as u16);
        buf.put_slice(key.key_ref());
        buf.put_u64(key.ts());
        buf.put_u16(value.len() as u16);
        buf.put_slice(value);
        buf.put_u32(crc32fast::hash(&buf));
        file.write_all(&buf)?;
        Ok(())
    }

    /// Implement this in week 3, day 5; if you want to implement this earlier, use `&[u8]` as the key type.
    pub fn put_batch(&self, _data: &[(KeySlice, &[u8])]) -> Result<()> {
        unimplemented!()
    }

    pub fn sync(&self) -> Result<()> {
        let mut file = self.file.lock();
        file.flush()?;
        file.get_mut().sync_all()?;
        Ok(())
    }
}
