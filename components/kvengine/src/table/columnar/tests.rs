#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::{Buf, BufMut};
    use tidb_query_datatype::codec::row::v2::CODEC_VERSION;

    use crate::table::{
        columnar::{
            builder::{ColumnarTableBuilder, SchemaLoader},
            columnar::{
                ColumnarFile, MemReader, Schema, UnionIterator, COLUMN_TYPE_BYTES, COLUMN_TYPE_I64,
            },
            row_decoder::RowDecoder,
        },
        memtable::{skl_ext::SkipListExt, SkipList, WriteBatch},
        sstable::InMemFile,
        InnerKey,
    };

    #[inline]
    pub fn encode_i64_to_comparable_u64(v: i64) -> u64 {
        (v as u64) ^ (1 << 63)
    }

    #[inline]
    pub fn decode_comparable_u64_to_i64(u: u64) -> i64 {
        (u ^ (1 << 63)) as i64
    }

    fn encode_row(
        table_id: i64,
        handle: i64,
        columns: Vec<(i32, bool, Vec<u8>)>,
    ) -> (Vec<u8>, Vec<u8>) {
        let decoder = RowDecoder {};
        let key = decoder.encode_row_key(table_id, handle);
        let mut null_ids = Vec::with_capacity(columns.len());
        let mut non_null_ids = Vec::with_capacity(columns.len());
        let mut value_wtr = vec![];
        let mut offsets = vec![];
        for (col_id, is_null, val) in columns {
            if is_null {
                null_ids.push(col_id as u32);
            } else {
                non_null_ids.push(col_id as u32);
                value_wtr.extend_from_slice(&val);
                offsets.push(value_wtr.len() as u32);
            }
        }
        non_null_ids.sort_unstable();
        null_ids.sort_unstable();
        let mut val = vec![];
        val.push(CODEC_VERSION);
        val.push(1);
        val.put_u16_le(non_null_ids.len() as u16);
        val.put_u16_le(null_ids.len() as u16);
        for id in non_null_ids {
            val.put_u32_le(id);
        }
        for id in null_ids {
            val.put_u32_le(id);
        }
        for offset in offsets {
            val.put_u32_le(offset);
        }
        val.extend_from_slice(&value_wtr);
        (key, val)
    }

    struct TestSchemaLoader {}

    #[async_trait]
    impl SchemaLoader for TestSchemaLoader {
        fn load_schema(&self, _keyspace_id: u32, table_id: i64, _refresh: bool) -> Option<Schema> {
            let mut schema = Schema::default();
            schema.table_id = table_id;
            schema.columns.push((-1, COLUMN_TYPE_I64, None));
            schema.columns.push((-1024, COLUMN_TYPE_I64, None));
            schema.columns.push((1, COLUMN_TYPE_I64, None));
            schema.columns.push((2, COLUMN_TYPE_BYTES, None));
            Some(schema)
        }

        // TODO:
        async fn sync_schema_async(&self, keyspace_id: u32) -> Result<i64, String> {
            Ok(0)
        }

        fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String> {
            Ok(0)
        }

        fn schema_exists(&self, keyspace_id: u32, table_id: i64) -> bool {
            false
        }

        fn get_newest_schemas(&self, keyspace_id: u32) -> Vec<Schema> {
            vec![]
        }

        fn get_schema(&self, keyspace_id: u32, table_id: i64) -> Option<Schema> {
            None
        }

        fn schema_version_synced(&self, keyspace_id: u32, schema_ver: i64) -> bool {
            false
        }

        fn get_runtime(&self) -> Arc<tokio::runtime::Runtime> {
            tokio::runtime::Runtime::new().unwrap().into()
        }
    }

    #[test]
    fn it_works() {
        ::test_util::init_log_for_test();
        let schema_loader = TestSchemaLoader {};
        let schema = schema_loader.load_schema(1, 100, false).unwrap();
        let table_101 = build_columnar_table(1, schema.table_id, 5, 16, 101);
        let table_101_reader = Box::new(table_101.new_reader(schema.table_id, None));
        let table_100 = build_columnar_table(2, schema.table_id, 1, 11, 100);
        let table_100_reader = Box::new(table_100.new_reader(schema.table_id, None));
        let col_ids = vec![-1, -1024, 1, 2];

        let mem_tbl_102 = SkipListExt::new(build_mem_table(schema.table_id, 3, 7, 102));
        let mem_tbl_102_reader = Box::new(MemReader::new(
            schema.clone(),
            mem_tbl_102.new_iterator(false),
        ));
        let mem_tbl_103 = SkipListExt::new(build_mem_table(schema.table_id, 13, 18, 103));
        let mem_tbl_103_reader = Box::new(MemReader::new(
            schema.clone(),
            mem_tbl_103.new_iterator(false),
        ));
        let mut reader = UnionIterator::new(
            vec![mem_tbl_102_reader, mem_tbl_103_reader],
            vec![table_100_reader, table_101_reader],
            // vec![],
            &schema,
            Some(0),
            Some(100),
        );
        reader.seek(4);
        // reader.rewind();
        while reader.valid() {
            println!(
                "handle:{}, version: {}",
                reader.get_int(0),
                reader.get_int(1)
            );
            for (i, &col_id) in col_ids.iter().enumerate() {
                if col_id == 2 {
                    if reader.is_null(i) {
                        // println!("col:{} val: null", col_id);
                    } else {
                        // println!("col:{} val: {:?}", col_id,
                        // reader.get_bytes(i));
                    }
                }
            }
            reader.next();
        }
    }

    fn build_mem_table(
        table_id: i64,
        start_handle: i64,
        end_handle: i64,
        version: u64,
    ) -> SkipList {
        let skl = SkipList::new(None);
        let mut wb = WriteBatch::new();
        for handle in start_handle..end_handle {
            let is_null = handle % 2 == 0;
            let columns = vec![
                (1, false, (handle * 2).to_le_bytes().to_vec()),
                (2, is_null, vec![4, 5, 6]),
            ];
            let (key, val) = encode_row(table_id, handle, columns);
            wb.put(InnerKey::from_inner_buf(&key), 0, &[], version, &val);
        }
        skl.put_batch(&mut wb, None, 0);
        skl
    }

    fn build_columnar_table(
        file_id: u64,
        table_id: i64,
        start_handle: i64,
        end_handle: i64,
        version: u64,
    ) -> ColumnarFile {
        let schema_loader = Arc::new(TestSchemaLoader {});
        let mut builder = ColumnarTableBuilder::new(1, file_id, schema_loader);
        let skl = SkipListExt::new(build_mem_table(table_id, start_handle, end_handle, version));
        builder.build_from_mem_table(&skl);
        let data = builder.finish();
        let file = Arc::new(InMemFile::new(file_id, data.into()));
        ColumnarFile::new(file)
    }
}
