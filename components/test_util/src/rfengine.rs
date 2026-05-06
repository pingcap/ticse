// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryInto, fs, io::Read, path::Path};

use protobuf::Message;
use rfenginepb::ChangeSet;

pub fn read_manifest_epoch(path: &Path) -> u32 {
    let file_data = fs::read(path).unwrap();
    let mut cursor = file_data.as_slice();
    let mut epoch = 0;
    while cursor.len() > 8 {
        let _checksum = u32::from_le_bytes(match cursor.get(0..4) {
            Some(slice) => slice.try_into().unwrap(),
            None => break,
        });
        let length = u32::from_le_bytes(match cursor.get(4..8) {
            Some(slice) => slice.try_into().unwrap(),
            None => break,
        }) as usize;
        cursor = &cursor[8..];
        if cursor.len() < length {
            break;
        }
        let change_set_data = &cursor[..length];
        let mut change_set = ChangeSet::new();
        change_set.merge_from_bytes(change_set_data).unwrap();
        epoch = change_set.epoch_id;
        cursor = &cursor[length..];
    }
    epoch
}

pub fn read_wal_slot_epoch(wal_dir: &Path, epoch_id: u32) -> Option<u32> {
    let wal_path = wal_dir.join(format!("{}.wal", epoch_id % 4));
    read_wal_header_epoch(&wal_path)
}

pub fn read_wal_header_epoch(path: &Path) -> Option<u32> {
    let mut header = [0u8; 20];
    let mut file = fs::File::open(path).ok()?;
    file.read_exact(&mut header).ok()?;
    let epoch_bytes = header.get(16..20)?.try_into().ok()?;
    Some(u32::from_le_bytes(epoch_bytes))
}
