// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
use std::{collections::BTreeMap, io::Write};

use anyhow::Result;
use bytes::BufMut;
// Depends on fastbloom 0.14.0+ and bincode
use fastbloom::BloomFilter;
use kvenginepb::fts;
use protobuf::Message;

use super::{calculate_checksum, Footer, HandleData, FOOTER_SIZE, HANDLE_BLOCK_TARGET_SIZE};

pub struct DedicatedFileBuilder {
    properties: fts::PropertyBlock,
    handles: BTreeMap<Vec<u8>, HandleData>,
    pk_filter_fp_rate: f64,
    index_data: Vec<u8>,
}

impl DedicatedFileBuilder {
    pub fn new(lp_key: Vec<u8>, is_int_handle: bool, pk_filter_fp_rate: f64) -> Self {
        let mut properties = fts::PropertyBlock::new();
        properties.set_lp_key(lp_key);
        properties.set_is_int_handle(is_int_handle);
        Self {
            properties,
            handles: BTreeMap::new(),
            pk_filter_fp_rate,
            index_data: Vec::new(),
        }
    }
    pub fn add_handle(&mut self, key: Vec<u8>, data: HandleData) {
        self.handles.insert(key, data);
    }
    pub fn set_index_data(&mut self, data: Vec<u8>) {
        self.index_data = data;
    }

    fn build_pk_filter(&self) -> Vec<u8> {
        if self.handles.is_empty() {
            return Vec::new();
        }
        let mut filter =
            BloomFilter::with_false_pos(self.pk_filter_fp_rate).expected_items(self.handles.len());

        for key in self.handles.keys() {
            filter.insert(key);
        }
        // Use bincode for serialization
        bincode::serialize(&filter).expect("Bloom filter serialization should never fail")
    }

    pub fn build(mut self) -> Result<Vec<u8>> {
        self.properties.set_files(fts::Files::new());
        let prop_bytes = self.properties.write_to_bytes()?;
        let pk_filter_bytes = self.build_pk_filter();
        let (handle_blocks_bytes, handle_index) = self.build_handle_blocks_and_index()?;
        let mut current_offset = 0;
        let data_block_offset = current_offset;
        current_offset += (self.index_data.len() + handle_blocks_bytes.len()) as u64;
        let pk_filter_block_offset = current_offset;
        current_offset += pk_filter_bytes.len() as u64;
        let handle_index_block_offset = current_offset;
        let handle_index_bytes = handle_index.write_to_bytes()?;
        current_offset += handle_index_bytes.len() as u64;
        let property_block_offset = current_offset;
        let mut buf = Vec::new();
        buf.write_all(&self.index_data)?;
        buf.write_all(&handle_blocks_bytes)?;
        buf.write_all(&pk_filter_bytes)?;
        buf.write_all(&handle_index_bytes)?;
        buf.write_all(&prop_bytes)?;
        let footer = Footer {
            format_version: 1,
            checksum_type: 1,
            data_block_offset,
            pk_filter_block_offset,
            handle_index_block_offset,
            property_block_offset,
        };
        let mut footer_buf = [0u8; FOOTER_SIZE];
        footer.encode(&mut footer_buf)?;
        let meta_blocks_range =
            pk_filter_block_offset as usize..property_block_offset as usize + prop_bytes.len();
        let meta_checksum = calculate_checksum(&buf[meta_blocks_range]);
        (&mut footer_buf[12..16]).put_u32(meta_checksum);
        let footer_checksum = calculate_checksum(&footer_buf[..8]);
        (&mut footer_buf[8..12]).put_u32(footer_checksum);
        buf.write_all(&footer_buf)?;
        Ok(buf)
    }

    fn build_handle_blocks_and_index(&self) -> Result<(Vec<u8>, fts::HandleIndexBlock)> {
        if self.handles.is_empty() {
            return Ok((Vec::new(), fts::HandleIndexBlock::new()));
        }
        let mut handle_blocks_bytes = Vec::new();
        let mut handle_index = fts::HandleIndexBlock::new();
        handle_index
            .handle_block_offset
            .push(self.index_data.len() as u64);
        let mut current_block = Vec::with_capacity(HANDLE_BLOCK_TARGET_SIZE);
        let mut first_key_in_block = true;
        for (key, data) in &self.handles {
            if first_key_in_block {
                handle_index.handle_block_start_key.push(key.clone());
                first_key_in_block = false;
            }
            current_block.put_u32(key.len() as u32);
            current_block.put_slice(key);
            current_block.put_u32(data.versions.len() as u32);
            for &v in &data.versions {
                current_block.put_u64(v);
            }
            current_block.put_u32(data.delete_marks.len() as u32);
            current_block.put_slice(&data.delete_marks);
            if current_block.len() >= HANDLE_BLOCK_TARGET_SIZE {
                let checksum = calculate_checksum(&current_block);
                current_block.put_u32(checksum);
                let padding = (8 - (current_block.len() % 8)) % 8;
                current_block.extend_from_slice(&vec![0; padding]);
                handle_blocks_bytes.write_all(&current_block)?;
                handle_index
                    .handle_block_offset
                    .push(handle_blocks_bytes.len() as u64 + self.index_data.len() as u64);
                current_block.clear();
                first_key_in_block = true;
            }
        }
        if !current_block.is_empty() {
            let checksum = calculate_checksum(&current_block);
            current_block.put_u32(checksum);
            let padding = (8 - (current_block.len() % 8)) % 8;
            current_block.extend_from_slice(&vec![0; padding]);
            handle_blocks_bytes.write_all(&current_block)?;
            handle_index
                .handle_block_offset
                .push(handle_blocks_bytes.len() as u64 + self.index_data.len() as u64);
        }
        Ok((handle_blocks_bytes, handle_index))
    }
}
