// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use crate::interfaces_ffi::{ColumnFamilyType, WriteCmdType};
pub struct WriteCmd {
    pub key: Vec<u8>,
    pub val: Vec<u8>,
    pub cmd_type: WriteCmdType,
    pub cf: ColumnFamilyType,
}

impl WriteCmd {
    pub fn new(key: Vec<u8>, val: Vec<u8>, cmd_type: WriteCmdType, cf: ColumnFamilyType) -> Self {
        Self {
            key,
            val,
            cmd_type,
            cf,
        }
    }
}
