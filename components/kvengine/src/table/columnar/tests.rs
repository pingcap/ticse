#[cfg(test)]
pub mod tests {
    use std::{collections::hash_map::Entry, sync::Arc};

    use async_trait::async_trait;
    use bytes::BufMut;
    use collections::HashMap;
    use rand::Rng;
    use schema::schema::ColumnInfo;
    use tidb_query_datatype::codec::row::v2::CODEC_VERSION;

    use crate::table::{
        columnar::{
            builder::{ColumnarTableBuilder, SchemaLoader},
            columnar::{
                ColumnType, ColumnarFile, MemReader, Schema, UnionIterator, COLUMN_TYPE_BYTE,
                COLUMN_TYPE_BYTES, COLUMN_TYPE_I64, EXTRA_HANDLE_COL_ID, TAG_COL_ID,
                VERSION_COL_ID,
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

    pub fn encode_row(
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

    pub struct TestSchemaLoader {
        schemas: HashMap<(u32, i64), Schema>,
        schema_version: HashMap<u32, i64>,
    }

    #[async_trait]
    impl SchemaLoader for TestSchemaLoader {
        // TODO:
        async fn sync_schema_async(&self, keyspace_id: u32) -> Result<i64, String> {
            self.schema_version
                .get(&keyspace_id)
                .cloned()
                .ok_or("schema version not found".to_string())
        }

        fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String> {
            self.schema_version
                .get(&keyspace_id)
                .cloned()
                .ok_or("schema version not found".to_string())
        }

        fn schema_exists(&self, keyspace_id: u32, table_id: i64) -> bool {
            self.schemas.contains_key(&(keyspace_id, table_id))
        }

        fn get_newest_schemas(&self, _keyspace_id: u32) -> Result<Vec<Schema>, String> {
            Ok(self
                .schemas
                .iter()
                .map(|(_, v)| v.clone())
                .collect::<Vec<Schema>>())
        }

        fn get_schema(&self, keyspace_id: u32, table_id: i64) -> Option<Schema> {
            self.schemas.get(&(keyspace_id, table_id)).cloned()
        }

        fn schema_version_synced(&self, keyspace_id: u32, schema_ver: i64) -> bool {
            self.schema_version
                .get(&keyspace_id)
                .cloned()
                .unwrap_or_default()
                == schema_ver
        }

        fn get_runtime(&self) -> Arc<tokio::runtime::Runtime> {
            tokio::runtime::Runtime::new().unwrap().into()
        }
    }

    impl TestSchemaLoader {
        pub fn new() -> Self {
            TestSchemaLoader {
                schemas: HashMap::default(),
                schema_version: HashMap::default(),
            }
        }
        pub fn new_with_keyspace_present() -> Self {
            let mut schema_loader = TestSchemaLoader::new();
            schema_loader.schema_version.insert(0, 1);
            schema_loader.schema_version.insert(1, 1);
            schema_loader.add_column(1, 100, EXTRA_HANDLE_COL_ID, COLUMN_TYPE_I64, None);
            schema_loader.add_column(1, 100, VERSION_COL_ID, COLUMN_TYPE_I64, None);
            schema_loader.add_column(1, 100, TAG_COL_ID, COLUMN_TYPE_BYTE, None);
            schema_loader.add_column(1, 100, 1, COLUMN_TYPE_BYTES, None);
            schema_loader
        }
        pub fn add_column(
            &mut self,
            keyspace_id: u32,
            table_id: i64,
            col_id: i32,
            col_tp: ColumnType,
            default_val: Option<String>,
        ) {
            let mut column_info = ColumnInfo::default();
            column_info.default = default_val;
            column_info.id = col_id as i64;
            match self.schemas.entry((keyspace_id, table_id)) {
                Entry::Occupied(mut entry) => {
                    let schema = entry.get_mut();
                    schema.columns.push((col_id, col_tp, Some(column_info)));
                }
                Entry::Vacant(entry) => {
                    let schema = Schema {
                        keyspace_id,
                        table_id,
                        columns: vec![(col_id, col_tp, Some(column_info))],
                    };
                    entry.insert(schema);
                }
            }
        }
    }

    #[test]
    fn test_concentrate_null_column() {
        ::test_util::init_log_for_test();
        let schema_loader = TestSchemaLoader::new_with_keyspace_present();
        let schema_loader = Arc::new(schema_loader);
        let schema = schema_loader.get_schema(1, 100).unwrap();
        let table_100 = build_columnar_table_with_null_concentrate(
            schema_loader.clone(),
            1,
            1,
            schema.table_id,
            0,
            100000,
            100,
            10000,
        );
        let table_100_reader = Box::new(table_100.new_reader(schema.table_id, Some(&schema)));
        let mut reader = UnionIterator::new(
            vec![],
            vec![table_100_reader],
            &schema,
            Some(i64::MIN),
            Some(i64::MAX),
        );
        let mut total_count = 0;
        let mut null_count = 0;
        let user_col_off = 3;
        reader.rewind();
        while reader.valid() {
            total_count += 1;
            if reader.is_null(user_col_off) {
                null_count += 1;
            }
            reader.next();
        }
        assert_eq!(null_count, 10000);
        assert_eq!(total_count, 100000);
    }

    #[test]
    fn it_works() {
        ::test_util::init_log_for_test();
        let schema_loader = Arc::new(TestSchemaLoader::new());
        schema_loader.sync_schema(1).unwrap();
        let schema = schema_loader.get_schema(1, 100).unwrap();
        let table_101 = build_columnar_table(
            schema_loader.clone(),
            1,
            1,
            schema.table_id,
            5,
            16,
            101,
            0.5,
        );
        let table_101_reader = Box::new(table_101.new_reader(schema.table_id, None));
        let table_100 = build_columnar_table(
            schema_loader.clone(),
            2,
            1,
            schema.table_id,
            1,
            11,
            100,
            0.5,
        );
        let table_100_reader = Box::new(table_100.new_reader(schema.table_id, None));
        let col_ids = vec![-1, -1024, 1, 2];

        let mem_tbl_102 = SkipListExt::new(build_mem_table(&schema, 3, 7, 102, 0.5));
        let mem_tbl_102_reader = Box::new(MemReader::new(
            schema.clone(),
            mem_tbl_102.new_iterator(false),
        ));
        let mem_tbl_103 = SkipListExt::new(build_mem_table(&schema, 13, 18, 103, 0.5));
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

    fn random_bool(probability: f64) -> bool {
        let mut rng = rand::thread_rng();
        rng.gen_bool(probability)
    }

    fn build_mem_table(
        schema: &Schema,
        start_handle: i64,
        end_handle: i64,
        version: u64,
        null_percentage: f64,
    ) -> SkipList {
        let skl = SkipList::new(None);
        let mut wb = WriteBatch::new();
        for handle in start_handle..end_handle {
            let is_null = random_bool(null_percentage);
            let mut columns = vec![];
            for col in &schema.columns[3..] {
                columns.push((col.0, is_null, vec![4, 5, 6]));
            }

            let (key, val) = encode_row(schema.table_id, handle, columns);
            wb.put(InnerKey::from_inner_buf(&key), 0, &[], version, &val);
        }
        skl.put_batch(&mut wb, None, 0);
        skl
    }

    fn build_mem_table_with_null_concentrate(
        schema: &Schema,
        start_handle: i64,
        end_handle: i64,
        version: u64,
        mut null_max_count: i64,
    ) -> SkipList {
        let skl = SkipList::new(None);
        let mut wb = WriteBatch::new();
        for handle in start_handle..end_handle {
            let is_null = if null_max_count > 0 { true } else { false };
            null_max_count -= 1;
            let mut columns = vec![];
            for col in &schema.columns[3..] {
                columns.push((col.0, is_null, vec![4, 5, 6]));
            }

            let (key, val) = encode_row(schema.table_id, handle, columns);
            wb.put(InnerKey::from_inner_buf(&key), 0, &[], version, &val);
        }
        skl.put_batch(&mut wb, None, 0);
        skl
    }

    fn build_columnar_table_with_null_concentrate(
        schema_loader: Arc<dyn SchemaLoader>,
        file_id: u64,
        keyspace_id: u32,
        table_id: i64,
        start_handle: i64,
        end_handle: i64,
        version: u64,
        null_max_count: i64,
    ) -> ColumnarFile {
        let mut builder = ColumnarTableBuilder::new(keyspace_id, file_id, schema_loader.clone());
        let schema = schema_loader.get_schema(keyspace_id, table_id).unwrap();
        let skl = SkipListExt::new(build_mem_table_with_null_concentrate(
            &schema,
            start_handle,
            end_handle,
            version,
            null_max_count,
        ));
        builder.build_from_mem_table(&skl);
        let data = builder.finish();
        let file = Arc::new(InMemFile::new(file_id, data.into()));
        ColumnarFile::new(file)
    }

    fn build_columnar_table(
        schema_loader: Arc<dyn SchemaLoader>,
        file_id: u64,
        keyspace_id: u32,
        table_id: i64,
        start_handle: i64,
        end_handle: i64,
        version: u64,
        null_percentage: f64,
    ) -> ColumnarFile {
        let mut builder = ColumnarTableBuilder::new(keyspace_id, file_id, schema_loader.clone());
        let schema = schema_loader.get_schema(keyspace_id, table_id).unwrap();
        let skl = SkipListExt::new(build_mem_table(
            &schema,
            start_handle,
            end_handle,
            version,
            null_percentage,
        ));
        builder.build_from_mem_table(&skl);
        let data = builder.finish();
        let file = Arc::new(InMemFile::new(file_id, data.into()));
        ColumnarFile::new(file)
    }
}
