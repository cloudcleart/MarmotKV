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

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

use crate::db::compaction::CompactionTask;

pub struct Manifest {
    file: Arc<Mutex<File>>,
}

#[derive(Serialize, Deserialize)]
pub enum ManifestRecord {
    Flush(usize),
    NewMemtable(usize),
    Compaction(CompactionTask, Vec<usize>),
}

impl Manifest {
    /// Create a brand-new manifest file. `create_new` fails if the file already
    /// exists, so we never silently clobber an existing manifest.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            file: Arc::new(Mutex::new(
                OpenOptions::new()
                    .read(true)
                    .create_new(true)
                    .write(true)
                    .open(path)
                    .context("failed to create manifest")?,
            )),
        })
    }

    /// Open an existing manifest and replay every record. The file is opened in
    /// append mode so that subsequent records are written at the end.
    pub fn recover(path: impl AsRef<Path>) -> Result<(Self, Vec<ManifestRecord>)> {
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .context("failed to recover manifest")?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        let mut cursor = buf.as_slice();
        let mut records = Vec::new();
        while cursor.has_remaining() {
            ensure!(cursor.remaining() >= 8, "malformed manifest record length");
            let len = cursor.get_u64() as usize;
            ensure!(
                cursor.remaining() >= len + 4,
                "malformed manifest record payload"
            );
            let record = &cursor[..len];
            cursor.advance(len);
            let checksum = cursor.get_u32();
            if checksum != crc32fast::hash(record) {
                bail!("manifest record checksum mismatched");
            }
            records.push(serde_json::from_slice(record)?);
        }
        Ok((
            Self {
                file: Arc::new(Mutex::new(file)),
            },
            records,
        ))
    }

    /// Append a record while holding the state lock. The lock guard is taken to
    /// guarantee manifest writes are ordered consistently with state changes.
    pub fn add_record(
        &self,
        _state_lock_observer: &MutexGuard<()>,
        record: ManifestRecord,
    ) -> Result<()> {
        self.add_record_when_init(record)
    }

    /// Encode a single record as JSON, append it, and fsync so the record is
    /// durable before we report success to the caller.
    pub fn add_record_when_init(&self, record: ManifestRecord) -> Result<()> {
        let mut file = self.file.lock();
        let record = serde_json::to_vec(&record)?;
        let mut buf = Vec::with_capacity(8 + record.len() + 4);
        buf.put_u64(record.len() as u64);
        buf.put_slice(&record);
        buf.put_u32(crc32fast::hash(&record));
        file.write_all(&buf)?;
        file.sync_all()?;
        Ok(())
    }
}
