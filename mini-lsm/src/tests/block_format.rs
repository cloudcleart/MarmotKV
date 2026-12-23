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

use bytes::Bytes;

use crate::{
    internal_key::{KeySlice, KeyVec},
    table::block::{Block, BlockBuilder, BlockIterator},
};

#[test]
fn test_block_build_single_key() {
    let mut builder = BlockBuilder::new(16);
    assert!(builder.add(KeySlice::for_testing_from_slice_no_ts(b"233"), b"233333"));
    builder.build();
}

#[test]
fn test_block_build_full() {
    let mut builder = BlockBuilder::new(16);
    assert!(builder.add(KeySlice::for_testing_from_slice_no_ts(b"11"), b"11"));
    assert!(!builder.add(KeySlice::for_testing_from_slice_no_ts(b"22"), b"22"));
    builder.build();
}

#[test]
fn test_block_accepts_oversized_first_entry() {
    let mut builder = BlockBuilder::new(16);
    assert!(builder.add(
        KeySlice::for_testing_from_slice_no_ts(b"11"),
        &b"1".repeat(100)
    ));
    builder.build();
}

#[test]
fn test_block_rejects_oversized_entry_after_first() {
    let mut builder = BlockBuilder::new(16);
    assert!(builder.add(KeySlice::for_testing_from_slice_no_ts(b"11"), b"1"));
    assert!(!builder.add(
        KeySlice::for_testing_from_slice_no_ts(b"11"),
        &b"1".repeat(100)
    ));
}

fn key_of(idx: usize) -> KeyVec {
    KeyVec::for_testing_from_vec_no_ts(format!("key_{:03}", idx * 5).into_bytes())
}

fn value_of(idx: usize) -> Vec<u8> {
    format!("value_{:010}", idx).into_bytes()
}

fn num_of_keys() -> usize {
    100
}

fn generate_block() -> Block {
    let mut builder = BlockBuilder::new(10000);
    for idx in 0..num_of_keys() {
        let key = key_of(idx);
        let value = value_of(idx);
        assert!(builder.add(key.as_key_slice(), &value[..]));
    }
    builder.build()
}

#[test]
fn test_block_build_all() {
    generate_block();
}

#[test]
fn test_block_encode() {
    let block = generate_block();
    block.encode();
}

#[test]
fn test_block_decode() {
    let block = generate_block();
    let encoded = block.encode();
    let base = encoded.as_ptr();
    let decoded_block = Block::decode(encoded);
    assert_eq!(decoded_block.data.as_ptr(), base);
    assert_eq!(block.offsets, decoded_block.offsets);
    assert_eq!(block.data, decoded_block.data);
}

fn as_bytes(x: &[u8]) -> Bytes {
    Bytes::copy_from_slice(x)
}

#[test]
fn test_block_iterator() {
    let block = Arc::new(generate_block());
    let mut iter = BlockIterator::create_and_seek_to_first(block);
    for _ in 0..5 {
        for i in 0..num_of_keys() {
            let key = iter.key();
            let value = iter.value();
            assert_eq!(
                key.for_testing_key_ref(),
                key_of(i).for_testing_key_ref(),
                "expected key: {:?}, actual key: {:?}",
                as_bytes(key_of(i).for_testing_key_ref()),
                as_bytes(key.for_testing_key_ref())
            );
            assert_eq!(
                value,
                value_of(i),
                "expected value: {:?}, actual value: {:?}",
                as_bytes(&value_of(i)),
                as_bytes(value)
            );
            iter.next();
        }
        iter.seek_to_first();
    }
}

#[test]
fn test_block_seek_key() {
    let block = Arc::new(generate_block());
    let mut iter = BlockIterator::create_and_seek_to_key(block, key_of(0).as_key_slice());
    for offset in 1..=5 {
        for i in 0..num_of_keys() {
            let key = iter.key();
            let value = iter.value();
            assert_eq!(
                key.for_testing_key_ref(),
                key_of(i).for_testing_key_ref(),
                "expected key: {:?}, actual key: {:?}",
                as_bytes(key_of(i).for_testing_key_ref()),
                as_bytes(key.for_testing_key_ref())
            );
            assert_eq!(
                value,
                value_of(i),
                "expected value: {:?}, actual value: {:?}",
                as_bytes(&value_of(i)),
                as_bytes(value)
            );
            iter.seek_to_key(KeySlice::for_testing_from_slice_no_ts(
                &format!("key_{:03}", i * 5 + offset).into_bytes(),
            ));
        }
        iter.seek_to_key(KeySlice::for_testing_from_slice_no_ts(b"k"));
    }
}

#[test]
fn value_sharing_accounts_for_offsets_and_checksum() {
    // A two-byte key adds 24 bytes including the entry header, offset,
    // entry count and CRC. Eight value bytes occupy exactly 1/4 of the block.
    for len in [7, 8, 9] {
        let mut builder = BlockBuilder::new(4096);
        assert!(builder.add(KeySlice::from_slice(b"ab", 1), &vec![42; len]));
        let encoded = builder.build().encode();
        let block = Arc::new(Block::decode(encoded));
        let value = block
            .clone()
            .lookup(b"ab", KeySlice::from_slice(b"ab", 1))
            .unwrap()
            .into_value()
            .unwrap();
        assert_eq!(value.as_ref(), &vec![42; len]);
        assert_eq!(
            block.data.as_ptr_range().contains(&value.as_ptr()),
            len >= 8
        );
    }
}

#[test]
fn point_lookup_matches_iterator_on_compressed_binary_keys_and_versions() {
    // Include proper prefixes, embedded zeroes and high bytes. Vary the
    // compression base by starting a new block every eleven stored keys.
    fn generate_keys(prefix: &mut Vec<u8>, keys: &mut Vec<Vec<u8>>) {
        keys.push(prefix.clone());
        if prefix.len() < 4 {
            for byte in [0, 0x80, 0xff] {
                prefix.push(byte);
                generate_keys(prefix, keys);
                prefix.pop();
            }
        }
    }
    let mut keys = Vec::new();
    generate_keys(&mut Vec::new(), &mut keys);
    let stored: Vec<_> = keys.iter().skip(1).step_by(2).collect();
    for group in stored.chunks(11) {
        let mut builder = BlockBuilder::new(4096);
        for (i, key) in group.iter().enumerate() {
            for ts in [u64::MAX, 17, 9, 1] {
                let value = [i as u8, ts as u8];
                assert!(builder.add(
                    KeySlice::from_slice(key, ts),
                    if ts == 9 { &[] } else { &value },
                ));
            }
        }
        let block = Arc::new(Block::decode(builder.build().encode()));
        for key in &keys {
            for ts in [0, 1, 8, 9, 10, 16, 17, 18, u64::MAX - 1, u64::MAX] {
                let target = KeySlice::from_slice(key, ts);
                let iter = BlockIterator::create_and_seek_to_key(block.clone(), target);
                let expected = (iter.is_valid() && iter.key().key_ref() == key).then(|| {
                    (
                        iter.key().ts(),
                        (!iter.value().is_empty()).then(|| Bytes::copy_from_slice(iter.value())),
                    )
                });
                let got = block
                    .clone()
                    .lookup(group[0], target)
                    .map(|hit| (hit.ts, hit.into_value()));
                assert_eq!(got, expected, "base={:?}, key={key:?}, ts={ts}", group[0]);
            }
        }
    }
}
