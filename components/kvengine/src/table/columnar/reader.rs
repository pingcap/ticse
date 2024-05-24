// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use tipb::ColumnInfo;

use crate::table::{
    columnar::columnar::{decompress_pack, Block, ColumnBuffer, ColumnarFile, Schema, TableMeta},
    sstable::File,
};

pub(crate) struct ColumnarTableReader {
    columnar_file: ColumnarFile,
    pack_loader: PackLoader,
    table_meta: Arc<TableMeta>,
    schema: Schema,
    block: Block,
    compressed_buf: Vec<u8>,
    uncompressed_buf: Vec<u8>,
    pack_idx: usize,
    row_idx: usize,
}

impl ColumnarTableReader {
    pub fn new(
        columnar_file: ColumnarFile,
        table_id: i64,
        columns: Vec<ColumnInfo>,
    ) -> ColumnarTableReader {
        let table_meta = columnar_file.get_table(table_id);
        let file = columnar_file.get_file();
        let mut schema = Schema {
            table_id,
            handle_column: table_meta.handle_column.col_info.clone(),
            version_column: table_meta.version_column.col_info.clone(),
            columns,
        };
        let handle_column_id = schema.handle_column.get_column_id();
        schema
            .columns
            .retain(|col| col.get_column_id() != handle_column_id);
        let block = Block::new(&schema);
        let pack_loader = PackLoader::new(file);
        ColumnarTableReader {
            columnar_file,
            pack_loader,
            table_meta,
            schema,
            block,
            compressed_buf: vec![],
            uncompressed_buf: vec![],
            pack_idx: 0,
            row_idx: 0,
        }
    }

    pub fn rewind(&mut self) -> crate::table::Result<()> {
        self.pack_idx = 0;
        self.row_idx = 0;
        self.load_block()
    }

    pub fn read(&mut self, block: &mut Block, limit: usize) -> crate::table::Result<usize> {
        let mut read_row = 0;
        while read_row < limit {
            let remain = self.block.handles.length() - self.row_idx;
            if remain == 0 {
                self.pack_idx += 1;
                if self.pack_idx == self.table_meta.handle_column.pack_offsets.num_packs() {
                    break;
                }
                self.load_block()?;
                self.row_idx = 0;
                continue;
            }
            let batch_size = std::cmp::min(remain, limit - read_row);
            self.read_batch(block, batch_size);
            self.row_idx += batch_size;
            read_row += batch_size;
        }
        Ok(read_row)
    }

    fn load_block(&mut self) -> crate::table::Result<()> {
        let (pack_start, pack_end) = self.table_meta.handle_column.get_pack_offset(self.pack_idx);
        self.pack_loader
            .load_pack(&mut self.block.handles, pack_start, pack_end)?;
        let (pack_start, pack_end) = self
            .table_meta
            .version_column
            .get_pack_offset(self.pack_idx);
        self.pack_loader
            .load_pack(&mut self.block.versions, pack_start, pack_end)?;
        for col_buf in self.block.columns.iter_mut() {
            let col_meta = self.table_meta.columns.get(&col_buf.col_id).unwrap();
            let (pack_start, pack_end) = col_meta.get_pack_offset(self.pack_idx);
            self.pack_loader.load_pack(col_buf, pack_start, pack_end)?;
        }
        Ok(())
    }

    fn read_batch(&self, block: &mut Block, batch_size: usize) {
        block
            .handles
            .append(&self.block.handles, self.row_idx, self.row_idx + batch_size);
        block.versions.append(
            &self.block.versions,
            self.row_idx,
            self.row_idx + batch_size,
        );
        for (i, col_reader) in self.block.columns.iter().enumerate() {
            block.columns[i].append(col_reader, self.row_idx, self.row_idx + batch_size);
        }
    }
}

struct PackLoader {
    file: Arc<dyn File>,
    compressed_buf: Vec<u8>,
    uncompressed_buf: Vec<u8>,
}

impl PackLoader {
    pub fn new(file: Arc<dyn File>) -> PackLoader {
        PackLoader {
            file,
            compressed_buf: vec![],
            uncompressed_buf: vec![],
        }
    }

    pub fn load_pack(
        &mut self,
        col_buf: &mut ColumnBuffer,
        pack_offset: u32,
        pack_end_offset: u32,
    ) -> crate::table::Result<()> {
        let length = (pack_end_offset - pack_offset) as usize;
        self.compressed_buf.resize(length, 0);
        self.file
            .read_at(&mut self.compressed_buf, pack_offset as u64)?;
        decompress_pack(&self.compressed_buf, &mut self.uncompressed_buf);
        col_buf.parse(&self.uncompressed_buf);
        Ok(())
    }
}
