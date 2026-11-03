// Copyright 2024 PingCAP, Inc.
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

use std::{
    collections::{BTreeMap, btree_map::Range},
    convert::TryFrom,
    ops::Deref,
    sync::Arc,
};

use api_version::api_v2::KEYSPACE_PREFIX_LEN;
use bytes::{Buf, BufMut};
use collections::HashSet;
use kvenginepb::{
    SchemaMeta,
    fts::{
        FtsFieldLayout, FullTextAnalyzerType, FullTextIndexDef, FullTextIndexFieldDef,
        FullTextIndexFieldOption, NgramOption, PathHierarchyOption,
    },
};
use protobuf::Message;
use schema::schema::{
    ColumnInfo as TiDbColumnInfo, FullTextIndexFieldInfo,
    FullTextIndexFieldOption as TiDbFullTextIndexFieldOption, FullTextIndexInfo,
    FullTextNgramOption, IndexInfo, StorageClassSpec, TableInfo, VectorIndexInfo,
    convert_column_infos_to_tipb,
};
use tidb_query_datatype::{
    FieldTypeTp, VECTOR_INDEX_SPEC_KEY_DISTANCE_METRIC,
    codec::table::{
        INDEX_PREFIX_SEP, RECORD_PREFIX_SEP, TABLE_PREFIX, TABLE_PREFIX_KEY_LEN, decode_table_id,
    },
};
use tikv_util::{Either, box_err};
use tipb::ColumnInfo;

use crate::{
    table::{
        self, ChecksumType, DataBound, InnerKey, NO_COMPRESSION, OwnedInnerKey,
        columnar::{
            VectorIndexDef, get_fixed_size, is_version_column, new_common_handle_column_info,
            new_int_handle_column_info, new_version_column_info,
        },
        file::File,
    },
    table_id::{encode_table_prefix_key, get_table_id_from_data_bound},
};

pub const SCHEMA_FILE_MAGIC: u32 = 0x5353484D;
pub const SCHEMA_FILE_FORMAT_VER: u16 = 1;

const FULLTEXT_EXACT_VALUE_ANALYZER_TYPE: &str = "EXACT_VALUE_V1";
const FULLTEXT_STANDARD_ANALYZER_TYPE: &str = "STANDARD_V1";
const FULLTEXT_MULTILINGUAL_ANALYZER_TYPE: &str = "MULTILINGUAL_V1";
const FULLTEXT_NGRAM_ANALYZER_TYPE: &str = "NGRAM_V1";
const FULLTEXT_PATH_HIERARCHY_ANALYZER_TYPE: &str = "PATH_HIERARCHY_V1";
const FULLTEXT_NGRAM_MIN_GRAM_LIMIT: u64 = 2;
const FULLTEXT_NGRAM_MAX_GRAM_LIMIT: u64 = 5;
const FULLTEXT_NGRAM_GRANULARITY_WORD: &str = "WORD";
const FULLTEXT_NGRAM_GRANULARITY_CHAR: &str = "CHAR";

#[derive(Clone)]
pub struct SchemaFile {
    core: Arc<SchemaFileCore>,
}

pub(crate) struct SchemaFileCore {
    file_id: u64,
    keyspace_id: u32,
    version: i64,
    tables: BTreeMap<i64, Schema>,
    restore_version: u64,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct SchemaFileFooter {
    pub checksum: u32,
    pub checksum_type: u8,
    pub compression_type: u8,
    pub format_version: u16,
    pub magic: u32,
}

impl SchemaFileFooter {
    pub(crate) fn new() -> Self {
        SchemaFileFooter {
            checksum: 0,
            checksum_type: ChecksumType::Crc32.value(),
            compression_type: NO_COMPRESSION,
            format_version: SCHEMA_FILE_FORMAT_VER,
            magic: SCHEMA_FILE_MAGIC,
        }
    }

    pub(crate) fn parse(mut buf: &[u8]) -> Self {
        SchemaFileFooter {
            checksum: buf.get_u32_le(),
            checksum_type: buf.get_u8(),
            compression_type: buf.get_u8(),
            format_version: buf.get_u16_le(),
            magic: buf.get_u32_le(),
        }
    }

    pub(crate) fn write_to(&self, data: &mut Vec<u8>) {
        data.put_u32_le(self.checksum);
        data.put_u8(self.checksum_type);
        data.put_u8(self.compression_type);
        data.put_u16_le(self.format_version);
        data.put_u32_le(self.magic);
    }

    pub const fn footer_size() -> usize {
        std::mem::size_of::<Self>()
    }
}

impl SchemaFile {
    pub fn open(file: Arc<dyn File>) -> table::Result<Self> {
        let file_id = file.id();
        let file_data = file.read(0, file.size() as usize)?;
        let footer_size = SchemaFileFooter::footer_size();
        if file_data.len() < footer_size {
            return Err(table::Error::InvalidFileSize);
        }
        let footer_offset = file_data.len() - footer_size;
        let footer = SchemaFileFooter::parse(&file_data[footer_offset..]);
        let mut data = &file_data[..footer_offset];
        if footer.magic != SCHEMA_FILE_MAGIC {
            return Err(table::Error::InvalidMagicNumber);
        }
        if footer.format_version != SCHEMA_FILE_FORMAT_VER {
            return Err(table::Error::Other(format!(
                "unsupported schema format version {}",
                footer.format_version
            )));
        }
        if footer.compression_type != NO_COMPRESSION {
            return Err(table::Error::Other(format!(
                "unsupported schema compression type {}",
                footer.compression_type
            )));
        }
        let checksum_type = match footer.checksum_type {
            0 => ChecksumType::None,
            1 => ChecksumType::Crc32c,
            2 => ChecksumType::Crc32,
            other => {
                return Err(table::Error::Other(format!(
                    "unknown schema checksum type {other}"
                )));
            }
        };
        let got_checksum = checksum_type.checksum(data);
        if got_checksum != footer.checksum {
            return Err(table::Error::InvalidChecksum(format!(
                "expect{}, got:{}",
                footer.checksum, got_checksum
            )));
        }
        // Header: keyspace id, schema version and restore version.
        if data.len() < 4 + 8 + 8 {
            return Err(table::Error::InvalidFileSize);
        }
        let keyspace_id = data.get_u32_le();
        let schema_version = data.get_i64_le();
        let restore_version = data.get_u64_le();
        let mut tables = BTreeMap::default();
        while !data.is_empty() {
            if data.len() < 4 {
                return Err(table::Error::InvalidFileSize);
            }
            let schema_pb_len = data.get_u32_le() as usize;
            let schema_bytes = data
                .get(..schema_pb_len)
                .ok_or(table::Error::InvalidFileSize)?;
            let mut schema_pb = kvenginepb::Schema::new();
            schema_pb
                .merge_from_bytes(schema_bytes)
                .map_err(|e| table::Error::Other(format!("invalid schema protobuf: {e}")))?;
            data.advance(schema_pb_len);
            let table_id = schema_pb.get_table_id();
            let sc_spec = StorageClassSpec::from_schema_pb(&schema_pb)?;
            let partitions = if !schema_pb.partitions.is_empty() {
                let mut partition_sc_spec = Vec::with_capacity(schema_pb.partitions.len());
                for partition in &schema_pb.partitions {
                    partition_sc_spec.push((
                        partition.get_id(),
                        StorageClassSpec::from_partition_pb(partition)?,
                    ));
                }
                Some(partition_sc_spec)
            } else {
                None
            };

            let mut builder = SchemaBufBuilder::new(table_id);
            builder.storage_class_spec(sc_spec);
            builder.partitions(partitions.clone());

            if schema_pb.columns.is_empty() && !schema_pb.vector_indexes.is_empty() {
                return Err(table::Error::Other(
                    "vector index schema has no columns".to_owned(),
                ));
            }
            if !schema_pb.columns.is_empty() {
                let mut columns = Vec::with_capacity(schema_pb.columns.len());
                for col_data in &schema_pb.columns {
                    let mut column_info = tipb::ColumnInfo::new();
                    column_info.merge_from_bytes(col_data).map_err(|e| {
                        table::Error::Other(format!("invalid schema column protobuf: {e}"))
                    })?;
                    // Validate every column, including the final handle column,
                    // before downstream columnar code uses its type.
                    if FieldTypeTp::from_i32(column_info.get_tp()).is_none() {
                        return Err(table::Error::Other(format!(
                            "unknown schema column type {} for column {}",
                            column_info.get_tp(),
                            column_info.get_column_id()
                        )));
                    }
                    columns.push(column_info);
                }
                let handle_column = columns.pop().ok_or_else(|| {
                    table::Error::Other("schema is missing the handle column".to_owned())
                })?;
                let mut vector_indexes = Vec::with_capacity(schema_pb.vector_indexes.len());
                for vec_idx in &schema_pb.vector_indexes {
                    let vec_col = columns
                        .iter()
                        .find(|c| c.get_column_id() == vec_idx.col_id)
                        .ok_or_else(|| {
                            table::Error::Other(format!(
                                "vector index {} references missing column {}",
                                vec_idx.index_id, vec_idx.col_id
                            ))
                        })?;
                    if vec_idx.spec_keys.len() != vec_idx.spec_values.len() {
                        return Err(table::Error::Other(
                            "vector index spec keys and values differ in length".to_owned(),
                        ));
                    }
                    let dimension = usize::try_from(vec_col.get_column_len()).map_err(|_| {
                        table::Error::Other("invalid vector column dimension".to_owned())
                    })?;
                    vector_indexes.push(VectorIndexDef::from_pb(dimension, vec_idx));
                }

                let fulltext_indexes = schema_pb.fulltext_indexes.iter().cloned().collect();

                builder.columns(
                    handle_column,
                    new_version_column_info(),
                    columns,
                    schema_pb.pk_col_ids,
                    schema_pb.max_col_id,
                    vector_indexes,
                    fulltext_indexes,
                );
            }

            let schema_buf = builder.build();

            // Add partitions to tables.
            if let Some(partitions) = partitions {
                for (partition_id, sc) in partitions {
                    let partition_schema: Schema =
                        schema_buf.to_partition_schema(partition_id, sc).into();
                    tables.insert(partition_id, partition_schema);
                }
            }
            tables.insert(table_id, Schema::new(schema_buf));
        }
        let core = SchemaFileCore {
            file_id,
            keyspace_id,
            version: schema_version,
            restore_version,
            tables,
        };
        Ok(SchemaFile {
            core: Arc::new(core),
        })
    }

    pub fn get_table(&self, table_id: i64) -> Option<&Schema> {
        self.core.tables.get(&table_id)
    }

    pub fn contains_columnar_table(&self, table_id: i64) -> bool {
        self.get_table(table_id)
            .is_some_and(|schema| schema.with_columnar())
    }

    pub fn iter_tables(&self) -> impl Iterator<Item = (/* table_id */ &i64, &Schema)> {
        self.core.tables.iter()
    }

    pub fn get_vector_index_schemas(&self) -> Vec<Schema> {
        let mut schemas = vec![];
        for schema in self.core.tables.values() {
            if !schema.vector_indexes.is_empty() {
                schemas.push(schema.clone())
            }
        }
        schemas
    }

    pub fn get_keyspace_id(&self) -> u32 {
        self.core.keyspace_id
    }

    pub fn get_version(&self) -> i64 {
        self.core.version
    }

    pub fn get_restore_version(&self) -> u64 {
        self.core.restore_version
    }

    pub fn set_restore_version_and_keyspace_id(
        self,
        restore_version: u64,
        keyspace_id: u32,
    ) -> Self {
        Self {
            core: Arc::new(SchemaFileCore {
                file_id: self.core.file_id,
                keyspace_id,
                version: self.core.version,
                restore_version,
                tables: self.core.tables.clone(),
            }),
        }
    }

    pub fn get_file_id(&self) -> u64 {
        self.core.file_id
    }

    pub fn is_tombstone(&self) -> bool {
        self.core.file_id == 0
    }

    // overlap checks if the Shard contains any rows in any of the schema tables.
    pub fn overlap(&self, mut start_key: &[u8], mut end_key: &[u8], keyspace_id: u32) -> bool {
        if self.core.tables.is_empty() {
            return false;
        }
        if keyspace_id != self.get_keyspace_id() {
            return false;
        }
        if keyspace_id > 0 {
            start_key.advance(KEYSPACE_PREFIX_LEN);
            end_key.advance(KEYSPACE_PREFIX_LEN);
        }
        if !end_key.is_empty() && end_key < TABLE_PREFIX {
            // meta data region is not overlapped.
            return false;
        }
        let start_table_id = decode_table_id(start_key).unwrap_or(0);
        let mut end_table_id = decode_table_id(end_key).unwrap_or(i64::MAX);
        let end_lt_index = end_key.len() >= TABLE_PREFIX_KEY_LEN
            && &end_key[TABLE_PREFIX_KEY_LEN..] < INDEX_PREFIX_SEP;
        for (&table_id, schema) in self.core.tables.iter() {
            if schema.get_storage_class_spec().is_specified() {
                if start_table_id == end_table_id && table_id == start_table_id {
                    return true;
                }
                if start_table_id < end_table_id
                    && start_table_id <= table_id
                    && (end_lt_index && table_id < end_table_id
                        || !end_lt_index && table_id <= end_table_id)
                {
                    return true;
                }
            }
        }
        if start_table_id == end_table_id && start_table_id > 0 && start_table_id < i64::MAX {
            // The shard only contains a single table's index is not overlapped.
            if start_key[TABLE_PREFIX_KEY_LEN..].starts_with(INDEX_PREFIX_SEP)
                && end_key[TABLE_PREFIX_KEY_LEN..].starts_with(INDEX_PREFIX_SEP)
            {
                return false;
            }
        }
        if end_key.len() >= TABLE_PREFIX_KEY_LEN
            && &end_key[TABLE_PREFIX_KEY_LEN..] <= RECORD_PREFIX_SEP
        {
            // When end key is smaller than or equal to the table first record key, it
            // doesn't overlap the table.
            end_table_id -= 1;
        }
        self.range_tables(start_table_id, end_table_id)
            .next()
            .is_some()
    }

    // Check if the schema contains any tables in the range of [start_table_id,
    // end_table_id]
    pub fn overlap_columnar_table_ids(&self, start_table_id: i64, end_table_id: i64) -> bool {
        if self.core.tables.is_empty() || start_table_id > end_table_id {
            return false;
        }
        self.range_tables(start_table_id, end_table_id)
            .any(|(_, schema)| schema.with_columnar())
    }

    pub fn overlap_columnar_tables(
        &self,
        smallest: InnerKey<'_>,
        biggest: InnerKey<'_>,
    ) -> Vec<i64> {
        let data_bound = DataBound::new(smallest, biggest, true);
        let (start_table_id, end_table_id) = get_table_id_from_data_bound(data_bound);
        self.range_tables(start_table_id, end_table_id)
            .filter_map(|(&id, schema)| {
                if schema.with_columnar() {
                    Some(id)
                } else {
                    None
                }
            })
            .collect()
    }

    fn range_tables(&self, start_table_id: i64, end_table_id: i64) -> Range<'_, i64, Schema> {
        if start_table_id > end_table_id {
            return Range::default();
        }
        self.core.tables.range(start_table_id..=end_table_id)
    }

    /// Return:
    /// - Left: The id of the table with specified storage class and fully
    ///   covers the range.
    /// - Right: Overlapped prefix keys of tables which requires exclusive
    ///   region.
    pub fn overlap_storage_class_tables(
        &self,
        range: DataBound<'_>,
    ) -> Either<i64 /* table_id */, Vec<OwnedInnerKey> /* overlapped_keys */> {
        let mut overlapped_keys = Vec::new();
        for (&table_id, schema) in self.core.tables.iter() {
            // For partitioned tables, row data uses partition IDs, while global
            // index data still uses the parent table ID.
            let sc_spec = schema.get_storage_class_spec();
            if !sc_spec.is_specified() {
                continue;
            }

            let table_start_key = encode_table_prefix_key(table_id);
            let table_end_key = encode_table_prefix_key(table_id + 1);
            let table_bound =
                DataBound::new(table_start_key.as_ref(), table_end_key.as_ref(), false);
            if table_bound.contains_bound(range) {
                return Either::Left(table_id);
            }

            if sc_spec.require_exclusive_region() {
                if range.exclusive_overlap_key(table_start_key.as_ref()) {
                    overlapped_keys.push(table_start_key);
                }
                if range.exclusive_overlap_key(table_end_key.as_ref()) {
                    overlapped_keys.push(table_end_key);
                }
            }
        }

        overlapped_keys.sort();
        overlapped_keys.dedup();
        Either::Right(overlapped_keys)
    }

    pub fn contains(&self, others: &[Schema]) -> bool {
        for schema in others {
            if self.get_table(schema.table_id).is_none()
                || !self.get_table(schema.table_id).unwrap().eq(schema)
            {
                return false;
            }
        }
        true
    }

    pub fn has_overlap_ids(&self, others: &[i64]) -> bool {
        for tbl_id in others {
            if self.core.tables.contains_key(tbl_id) {
                return true;
            }
        }
        false
    }

    // Export all table schemas except the sub partition tables.
    pub fn export_schemas(&self) -> BTreeMap<i64, Schema> {
        self.core
            .tables
            .iter()
            .filter_map(|(id, schema)| {
                if schema.is_sub_partition() {
                    None
                } else {
                    Some((*id, schema.clone()))
                }
            })
            .collect()
    }

    // Export all table ids except the parent partition tables.
    pub fn export_backend_table_ids(&self) -> Vec<i64> {
        self.core
            .tables
            .iter()
            .filter_map(|(&id, schema)| {
                if schema.is_partitioned_table() {
                    None
                } else {
                    Some(id)
                }
            })
            .collect::<Vec<_>>()
    }

    pub fn tables_with_columnar(&self) -> Vec<i64> {
        self.core
            .tables
            .iter()
            .filter_map(|(&table_id, schema)| schema.with_columnar().then_some(table_id))
            .collect()
    }

    // Note: This function return table id of regular & partitioned tables, but not
    // partition id of sub partitions.
    pub fn tables_with_storage_class(&self) -> HashSet<i64> {
        self.core
            .tables
            .iter()
            .filter_map(|(&table_id, schema)| {
                if schema.is_sub_partition() {
                    return None;
                }
                let with_sc_spec = schema.get_storage_class_spec().is_specified()
                    || schema.partitions.as_ref().is_some_and(|partitions| {
                        partitions.iter().any(|(_, sc_spec)| sc_spec.is_specified())
                    });
                with_sc_spec.then_some(table_id)
            })
            .collect()
    }

    pub fn schema_count(&self) -> usize {
        self.core.tables.len()
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        build_schema_file(
            self.get_keyspace_id(),
            self.get_version(),
            self.core.tables.values().cloned().collect(),
            self.get_restore_version(),
        )
    }

    pub fn to_schema_meta(&self) -> SchemaMeta {
        let mut schema_meta = SchemaMeta::new();
        schema_meta.set_file_id(self.get_file_id());
        schema_meta.set_version(self.get_version());
        schema_meta.set_keyspace_id(self.get_keyspace_id());
        schema_meta
    }
}

pub fn build_schema_file(
    keyspace_id: u32,
    schema_version: i64,
    tables: Vec<Schema>,
    restore_version: u64,
) -> Vec<u8> {
    let mut data = Vec::new();
    data.put_u32_le(keyspace_id);
    data.put_i64_le(schema_version);
    data.put_u64_le(restore_version);
    for schema in &tables {
        let mut schema_pb = kvenginepb::Schema::default();
        schema
            .get_storage_class_spec()
            .apply_to_schema_pb(&mut schema_pb);
        schema_pb.table_id = schema.table_id;
        schema_pb.max_col_id = schema.max_col_id;
        if schema.with_columnar() {
            let mut columns = Vec::with_capacity(schema.columns.len() + 1);
            columns.extend_from_slice(&schema.columns);
            columns.push(schema.handle_column.clone());
            for col in &columns {
                schema_pb.mut_columns().push(col.write_to_bytes().unwrap());
            }
            schema_pb.set_pk_col_ids(schema.pk_col_ids.clone());
            for vec_idx in &schema.vector_indexes {
                schema_pb.mut_vector_indexes().push(vec_idx.to_pb());
            }
            for fts_idx in &schema.fulltext_indexes {
                schema_pb.mut_fulltext_indexes().push(fts_idx.clone());
            }
        }
        if let Some(partitions) = &schema.partitions {
            for (id, sc_spec) in partitions {
                let mut partition_pb = kvenginepb::Partition::default();
                sc_spec.apply_to_partition_pb(&mut partition_pb);
                partition_pb.set_id(*id);
                schema_pb.mut_partitions().push(partition_pb);
            }
        }
        let schema_pb_data = schema_pb.write_to_bytes().unwrap();
        data.put_u32_le(schema_pb_data.len() as u32);
        data.extend_from_slice(&schema_pb_data);
    }
    let mut footer = SchemaFileFooter::new();
    let checksum_type = ChecksumType::Crc32;
    footer.checksum = checksum_type.checksum(&data);
    footer.write_to(&mut data);
    data
}

/// Converts TiDB table metadata into the schema representation stored in a
/// KVEngine schema file.
pub fn schema_from_table_info(table_info: &TableInfo) -> schema::schema::Result<Schema> {
    let mut builder = SchemaBufBuilder::new(table_info.id);
    builder
        .storage_class_spec(table_info.storage_class_spec())
        .partitions(table_info_to_partition_storage_classes(table_info));

    if table_info.with_columnar() {
        let table_columns = table_info.cols.as_ref().unwrap();
        let mut primary_key_columns = Vec::new();
        if let Some(indexes) = table_info.index_info.as_ref() {
            if let Some(primary_key) = indexes.iter().find(|index| index.is_primary) {
                for index_column in &primary_key.idx_cols {
                    primary_key_columns.push(table_columns[index_column.offset as usize].clone());
                }
            }
        }
        let primary_key_column_ids = primary_key_columns
            .iter()
            .map(|column| column.id)
            .collect::<Vec<_>>();
        let primary_key_columns =
            convert_column_infos_to_tipb(&primary_key_columns, table_info.pk_is_handle)?;
        let mut columns = convert_column_infos_to_tipb(table_columns, table_info.pk_is_handle)?;
        columns.retain(|column| !primary_key_column_ids.contains(&column.get_column_id()));
        if !table_info.pk_is_handle {
            // Common handle columns must keep their primary-key offset order.
            columns.extend_from_slice(&primary_key_columns);
        }
        let handle_column = if table_info.is_common_handle {
            new_common_handle_column_info()
        } else if table_info.pk_is_handle {
            let primary_key_handle = columns
                .iter()
                .find(|column| column.get_pk_handle())
                .unwrap()
                .clone();
            columns.retain(|column| !column.get_pk_handle());
            primary_key_handle
        } else {
            new_int_handle_column_info()
        };

        builder.columns(
            handle_column,
            new_version_column_info(),
            columns,
            primary_key_column_ids,
            table_info.max_col_id,
            vector_indexes_from_table_info(table_columns, table_info.index_info.as_ref()),
            fulltext_indexes_from_table_info(table_columns, table_info.index_info.as_ref())?,
        );
    }

    Ok(builder.build().into())
}

fn table_info_to_partition_storage_classes(
    table_info: &TableInfo,
) -> Option<Vec<(i64, StorageClassSpec)>> {
    table_info.partition.as_ref().map(|partition| {
        partition
            .definitions
            .iter()
            .map(|definition| (definition.id, definition.storage_class_spec()))
            .collect()
    })
}

fn vector_indexes_from_table_info(
    columns: &[TiDbColumnInfo],
    indexes: Option<&Vec<IndexInfo>>,
) -> Vec<VectorIndexDef> {
    let mut vector_indexes = Vec::new();
    for column in columns {
        if let Some(vector_index) = &column.vector_index {
            vector_indexes.push(new_vector_index_def(vector_index, 0, column.id));
        }
    }
    if let Some(indexes) = indexes {
        for index in indexes {
            if let Some(vector_index) = &index.vector_index {
                let column_offset = index.idx_cols[0].offset as usize;
                let column_id = columns[column_offset].id;
                vector_indexes.push(new_vector_index_def(vector_index, index.id, column_id));
            }
        }
    }
    vector_indexes
}

fn fulltext_indexes_from_table_info(
    columns: &[TiDbColumnInfo],
    indexes: Option<&Vec<IndexInfo>>,
) -> schema::schema::Result<Vec<FullTextIndexDef>> {
    let mut fulltext_indexes = Vec::new();
    if let Some(indexes) = indexes {
        for index in indexes {
            if let Some(fulltext_index) = &index.full_text_index {
                if index.idx_cols.is_empty() {
                    continue;
                }
                let column_ids = index
                    .idx_cols
                    .iter()
                    .map(|index_column| columns[index_column.offset as usize].id)
                    .collect::<Vec<_>>();
                let initial_field_layout = if fulltext_index.index_fields.is_empty() {
                    FtsFieldLayout::FtsFieldLayoutLegacyBody
                } else {
                    FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
                };
                let index_fields = if fulltext_index.index_fields.is_empty() {
                    build_legacy_fulltext_index_fields(index, fulltext_index, &column_ids)?
                } else {
                    build_fulltext_index_fields(index, fulltext_index)?
                };
                let (legacy_column_id, legacy_parser_type) =
                    fulltext_legacy_fields(fulltext_index, column_ids[0]);
                let mut definition = FullTextIndexDef {
                    index_id: index.id,
                    col_id: legacy_column_id,
                    parser_type: legacy_parser_type,
                    ..Default::default()
                };
                definition.set_initial_field_layout(initial_field_layout);
                for index_field in index_fields {
                    definition.mut_index_fields().push(index_field);
                }
                fulltext_indexes.push(definition);
            }
        }
    }
    Ok(fulltext_indexes)
}

#[derive(Debug)]
struct FullTextNgramMetadata {
    min_gram: u64,
    max_gram: u64,
    granularity: String,
    lower_case: bool,
}

fn fulltext_legacy_fields(
    fulltext_index: &FullTextIndexInfo,
    fallback_column_id: i64,
) -> (i64, String) {
    if let Some(first_field) = fulltext_index.index_fields.first() {
        return (
            first_field.column_id,
            first_field.index_field_option.analyzer_type().to_owned(),
        );
    }
    (fallback_column_id, fulltext_index.parser_type.clone())
}

fn build_fulltext_index_fields(
    index: &IndexInfo,
    fulltext_index: &FullTextIndexInfo,
) -> schema::schema::Result<Vec<FullTextIndexFieldDef>> {
    fulltext_index
        .index_fields
        .iter()
        .map(|field| build_fulltext_index_field_def(index, field))
        .collect()
}

fn build_legacy_fulltext_index_fields(
    index: &IndexInfo,
    fulltext_index: &FullTextIndexInfo,
    column_ids: &[i64],
) -> schema::schema::Result<Vec<FullTextIndexFieldDef>> {
    if column_ids.len() != 1 {
        return Err(box_err!(
            "legacy fulltext index id={}, name={} must have exactly one column, got {}",
            index.id,
            index.idx_name.o,
            column_ids.len()
        ));
    }
    let field_option = match fulltext_index.parser_type.as_str() {
        FULLTEXT_EXACT_VALUE_ANALYZER_TYPE => {
            TiDbFullTextIndexFieldOption::ExactValueV1 { enable_bm25: true }
        }
        FULLTEXT_STANDARD_ANALYZER_TYPE => {
            TiDbFullTextIndexFieldOption::StandardV1 { enable_bm25: true }
        }
        FULLTEXT_MULTILINGUAL_ANALYZER_TYPE => {
            TiDbFullTextIndexFieldOption::MultilingualV1 { enable_bm25: true }
        }
        FULLTEXT_NGRAM_ANALYZER_TYPE => {
            return Err(box_err!(
                "fulltext index id={}, name={}, analyzer_type={} must set ngram parameters",
                index.id,
                index.idx_name.o,
                fulltext_index.parser_type
            ));
        }
        FULLTEXT_PATH_HIERARCHY_ANALYZER_TYPE => {
            return Err(box_err!(
                "fulltext index id={}, name={}, analyzer_type={} must set path_hierarchy option",
                index.id,
                index.idx_name.o,
                fulltext_index.parser_type
            ));
        }
        analyzer_type => {
            return Err(box_err!(
                "fulltext index id={}, name={} has unsupported analyzer_type={}",
                index.id,
                index.idx_name.o,
                analyzer_type
            ));
        }
    };
    column_ids
        .iter()
        .map(|column_id| {
            build_fulltext_index_field_def(
                index,
                &FullTextIndexFieldInfo {
                    column_id: *column_id,
                    index_field_option: field_option.clone(),
                },
            )
        })
        .collect()
}

fn build_fulltext_index_field_def(
    index: &IndexInfo,
    field: &FullTextIndexFieldInfo,
) -> schema::schema::Result<FullTextIndexFieldDef> {
    let mut definition = FullTextIndexFieldDef::new();
    definition.set_col_id(field.column_id);
    definition.set_index_field_option(build_fulltext_index_field_option(
        index,
        &field.index_field_option,
    )?);
    Ok(definition)
}

fn build_fulltext_index_field_option(
    index: &IndexInfo,
    field_option: &TiDbFullTextIndexFieldOption,
) -> schema::schema::Result<FullTextIndexFieldOption> {
    let analyzer_type = match field_option {
        TiDbFullTextIndexFieldOption::ExactValueV1 { .. } => {
            FullTextAnalyzerType::FtsAnalyzerExactValueV1
        }
        TiDbFullTextIndexFieldOption::StandardV1 { .. } => {
            FullTextAnalyzerType::FtsAnalyzerStandardV1
        }
        TiDbFullTextIndexFieldOption::MultilingualV1 { .. } => {
            FullTextAnalyzerType::FtsAnalyzerMultilingualV1
        }
        TiDbFullTextIndexFieldOption::NgramV1 { .. } => FullTextAnalyzerType::FtsAnalyzerNgramV1,
        TiDbFullTextIndexFieldOption::PathHierarchyV1 { .. } => {
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1
        }
    };
    let mut definition = FullTextIndexFieldOption::new();
    definition.set_analyzer_type(analyzer_type);
    definition.set_enable_bm25(field_option.enable_bm25());
    match field_option {
        TiDbFullTextIndexFieldOption::NgramV1 { ngram, .. } => {
            let metadata =
                normalize_fulltext_ngram_option(index, field_option.analyzer_type(), ngram)?;
            definition.set_ngram(NgramOption {
                min_gram: metadata.min_gram,
                max_gram: metadata.max_gram,
                granularity: metadata.granularity,
                lower_case: metadata.lower_case,
                ..Default::default()
            });
        }
        TiDbFullTextIndexFieldOption::PathHierarchyV1 { path_hierarchy, .. } => {
            if path_hierarchy.delimiter.is_empty() {
                return Err(box_err!(
                    "fulltext index id={}, name={}, analyzer_type={} requires a non-empty delimiter",
                    index.id,
                    index.idx_name.o,
                    field_option.analyzer_type()
                ));
            }
            definition.set_path_hierarchy(PathHierarchyOption {
                delimiter: path_hierarchy.delimiter.clone(),
                ..Default::default()
            });
        }
        _ => {}
    }
    Ok(definition)
}

fn normalize_fulltext_ngram_option(
    index: &IndexInfo,
    analyzer_type: &str,
    ngram: &FullTextNgramOption,
) -> schema::schema::Result<FullTextNgramMetadata> {
    let index_description = format!(
        "fulltext index id={}, name={}, analyzer_type={}",
        index.id, index.idx_name.o, analyzer_type
    );
    if ngram.min_gram < FULLTEXT_NGRAM_MIN_GRAM_LIMIT {
        return Err(box_err!(
            "{} has invalid min_gram={}; min_gram must be at least {}",
            index_description,
            ngram.min_gram,
            FULLTEXT_NGRAM_MIN_GRAM_LIMIT
        ));
    }
    if ngram.min_gram > ngram.max_gram {
        return Err(box_err!(
            "{} has invalid gram range: min_gram={}, max_gram={}; min_gram must be <= max_gram",
            index_description,
            ngram.min_gram,
            ngram.max_gram
        ));
    }
    if ngram.max_gram > FULLTEXT_NGRAM_MAX_GRAM_LIMIT {
        return Err(box_err!(
            "{} has invalid max_gram={}; max_gram must be <= {}",
            index_description,
            ngram.max_gram,
            FULLTEXT_NGRAM_MAX_GRAM_LIMIT
        ));
    }

    let granularity = if ngram
        .granularity
        .eq_ignore_ascii_case(FULLTEXT_NGRAM_GRANULARITY_WORD)
    {
        FULLTEXT_NGRAM_GRANULARITY_WORD.to_owned()
    } else if ngram
        .granularity
        .eq_ignore_ascii_case(FULLTEXT_NGRAM_GRANULARITY_CHAR)
    {
        FULLTEXT_NGRAM_GRANULARITY_CHAR.to_owned()
    } else {
        return Err(box_err!(
            "{} has invalid granularity={}; granularity must be WORD or CHAR",
            index_description,
            ngram.granularity
        ));
    };

    Ok(FullTextNgramMetadata {
        min_gram: ngram.min_gram,
        max_gram: ngram.max_gram,
        granularity,
        lower_case: ngram.lower_case,
    })
}

fn new_vector_index_def(
    vector_index: &VectorIndexInfo,
    index_id: i64,
    column_id: i64,
) -> VectorIndexDef {
    let mut definition = VectorIndexDef {
        index_id,
        col_id: column_id,
        dimension: vector_index.dimension as usize,
        index_kind: vector_index.kind.clone(),
        ..Default::default()
    };
    definition.specs.insert(
        VECTOR_INDEX_SPEC_KEY_DISTANCE_METRIC.to_owned(),
        vector_index.distance_metric.as_bytes().to_vec(),
    );
    definition
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct Schema {
    core: Arc<SchemaBuf>,
}

impl Deref for Schema {
    type Target = SchemaBuf;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl From<SchemaBuf> for Schema {
    fn from(buf: SchemaBuf) -> Self {
        Self::new(buf)
    }
}

impl Schema {
    pub fn new(buf: SchemaBuf) -> Self {
        Self {
            core: Arc::new(buf),
        }
    }

    pub fn is_common_handle(&self) -> bool {
        get_fixed_size(&self.handle_column) == 0
    }

    pub fn with_columnar(&self) -> bool {
        self.handle_column.has_column_id()
            || !self.columns.is_empty()
            || !self.pk_col_ids.is_empty()
            || !self.vector_indexes.is_empty()
    }

    /// Resolves a read column ID, including both aliases of the MVCC version.
    pub fn find_column_by_id(&self, id: i64) -> Option<&ColumnInfo> {
        if is_version_column(id) {
            return Some(&self.version_column);
        }
        if let Some(c) = self.columns.iter().find(|c| c.get_column_id() == id) {
            return Some(c);
        }
        if self.handle_column.get_column_id() == id {
            return Some(&self.handle_column);
        }
        None
    }

    pub fn to_schema_buf(&self) -> SchemaBuf {
        self.deref().clone()
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct SchemaBuf {
    pub inner: Arc<SchemaBufInner>,
    pub partitions: Option<Vec<(i64, StorageClassSpec)>>,
    pub table_id: i64,
    pub sc_spec: StorageClassSpec,
    pub is_sub_partition: bool,
}

impl Deref for SchemaBuf {
    type Target = SchemaBufInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl SchemaBuf {
    pub fn new(
        table_id: i64,
        handle_column: ColumnInfo,
        version_column: ColumnInfo,
        columns: Vec<ColumnInfo>,
        pk_col_ids: Vec<i64>,
        max_col_id: i64,
        vector_indexes: Vec<VectorIndexDef>,
        fulltext_indexes: Vec<FullTextIndexDef>,
        sc_spec: StorageClassSpec,
        partitions: Option<Vec<(i64, StorageClassSpec)>>,
    ) -> Self {
        Self {
            table_id,
            inner: Arc::new(SchemaBufInner {
                handle_column,
                version_column,
                columns,
                pk_col_ids,
                max_col_id,
                vector_indexes,
                fulltext_indexes,
            }),
            partitions,
            sc_spec,
            is_sub_partition: false,
        }
    }

    pub fn retain_columns<F>(&self, f: F) -> Self
    where
        F: FnMut(&ColumnInfo) -> bool,
    {
        let mut columns = self.inner.columns.clone();
        columns.retain(f);
        SchemaBuf::new(
            self.table_id,
            self.handle_column.clone(),
            self.version_column.clone(),
            columns,
            self.pk_col_ids.clone(),
            self.max_col_id,
            self.vector_indexes.clone(),
            self.fulltext_indexes.clone(),
            self.sc_spec.clone(),
            self.partitions.clone(),
        )
    }

    pub fn to_partition_schema(&self, partition_id: i64, sc_spec: StorageClassSpec) -> SchemaBuf {
        SchemaBuf {
            table_id: partition_id,
            inner: self.inner.clone(),
            partitions: None,
            sc_spec,
            is_sub_partition: true,
        }
    }

    pub fn to_partition_schemas(&self) -> Vec<Schema> {
        self.partitions
            .as_ref()
            .map(|btree| {
                btree
                    .iter()
                    .map(|(id, sc_spec)| self.to_partition_schema(*id, sc_spec.clone()).into())
                    .collect()
            })
            .unwrap_or_default()
    }

    #[inline]
    pub fn is_sub_partition(&self) -> bool {
        self.is_sub_partition
    }

    #[cfg(any(test, feature = "testexport"))]
    #[inline]
    pub fn set_storage_class(&mut self, sc: schema::schema::StorageClass) {
        self.set_storage_class_spec(sc.into());
    }

    #[inline]
    pub fn set_storage_class_spec(&mut self, sc_spec: StorageClassSpec) {
        self.sc_spec = sc_spec;
    }

    #[inline]
    pub fn get_storage_class_spec(&self) -> &StorageClassSpec {
        &self.sc_spec
    }

    #[inline]
    pub fn is_partitioned_table(&self) -> bool {
        self.partitions.is_some()
    }

    pub fn remove_pk_col_from_columns(&mut self) {
        let handle_col_id = self.handle_column.get_column_id();
        let mut columns = self.columns.clone();
        columns.retain(|c| c.get_column_id() != handle_col_id);
        self.inner = Arc::new(SchemaBufInner {
            handle_column: self.handle_column.clone(),
            version_column: self.version_column.clone(),
            columns,
            pk_col_ids: self.pk_col_ids.clone(),
            max_col_id: self.max_col_id,
            vector_indexes: self.vector_indexes.clone(),
            fulltext_indexes: self.fulltext_indexes.clone(),
        });
    }
}

#[derive(Default)]
pub struct SchemaBufBuilder {
    table_id: i64,
    handle_column: Option<ColumnInfo>,
    version_column: Option<ColumnInfo>,
    columns: Vec<ColumnInfo>,
    pk_col_ids: Vec<i64>,
    max_col_id: i64,
    vector_indexes: Vec<VectorIndexDef>,
    fulltext_indexes: Vec<FullTextIndexDef>,
    sc_spec: StorageClassSpec,
    partitions: Option<Vec<(i64, StorageClassSpec)>>,
}

impl SchemaBufBuilder {
    pub fn new(table_id: i64) -> Self {
        Self {
            table_id,
            ..Default::default()
        }
    }

    pub fn storage_class_spec(&mut self, sc_spec: StorageClassSpec) -> &mut Self {
        self.sc_spec = sc_spec;
        self
    }

    pub fn partitions(&mut self, partitions: Option<Vec<(i64, StorageClassSpec)>>) -> &mut Self {
        self.partitions = partitions;
        self
    }

    pub fn columns(
        &mut self,
        handle_column: ColumnInfo,
        version_column: ColumnInfo,
        columns: Vec<ColumnInfo>,
        pk_col_ids: Vec<i64>,
        max_col_id: i64,
        vector_indexes: Vec<VectorIndexDef>,
        fulltext_indexes: Vec<FullTextIndexDef>,
    ) -> &mut Self {
        // For compatiable, if max_col_id is not set, try to calculate using the columns
        // id.
        // Note: calculate by columns id is not accurate. e.g. if the column max id is
        // dropped, the calculated max_col_id is smaller than the real max_col_id.
        self.max_col_id = if max_col_id > 0 {
            debug!(
                "table_id: {}, max_col_id from pb: {}",
                self.table_id, max_col_id
            );
            max_col_id
        } else {
            debug!(
                "table_id: {}, max_col_id from columns: {}",
                self.table_id,
                columns.iter().map(|c| c.get_column_id()).max().unwrap_or(0)
            );
            columns.iter().map(|c| c.get_column_id()).max().unwrap_or(0)
        };
        self.handle_column = Some(handle_column);
        self.version_column = Some(version_column);
        self.columns = columns;
        self.pk_col_ids = pk_col_ids;
        self.vector_indexes = vector_indexes;
        self.fulltext_indexes = fulltext_indexes;
        self
    }

    pub fn build(self) -> SchemaBuf {
        SchemaBuf::new(
            self.table_id,
            self.handle_column.unwrap_or_default(),
            self.version_column.unwrap_or_default(),
            self.columns,
            self.pk_col_ids,
            self.max_col_id,
            self.vector_indexes,
            self.fulltext_indexes,
            self.sc_spec,
            self.partitions,
        )
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct SchemaBufInner {
    pub handle_column: ColumnInfo,
    pub version_column: ColumnInfo,
    pub columns: Vec<ColumnInfo>,
    pub pk_col_ids: Vec<i64>,
    pub vector_indexes: Vec<VectorIndexDef>,
    pub fulltext_indexes: Vec<FullTextIndexDef>,
    pub max_col_id: i64,
}

#[cfg(test)]
mod tests {
    use std::iter::FromIterator;

    use api_version::{ApiV2, api_v2::TIDB_META_KEY_PREFIX};
    use bytes::Bytes;
    use schema::schema::{
        CiStr, FieldType, FullTextPathHierarchyOption, IndexColumn, STATE_PUBLIC, StorageClass,
        StorageClassSpec, TiFlashReplica,
    };
    use tidb_query_datatype::{Collation::Utf8Mb4GeneralCi, codec::table::RECORD_PREFIX_SEP};
    use tikv_util::codec::number::NumberEncoder;

    use super::*;
    use crate::table::{
        columnar::{new_common_handle_column_info, new_int_handle_column_info},
        file::InMemFile,
        schema_file::SchemaBuf,
    };

    fn open_schema_payload(mut payload: Vec<u8>) -> table::Result<SchemaFile> {
        let mut footer = SchemaFileFooter::new();
        footer.checksum = ChecksumType::Crc32.checksum(&payload);
        footer.write_to(&mut payload);
        SchemaFile::open(Arc::new(InMemFile::new(100, payload.into())))
    }

    fn open_schema_pb(schema: &kvenginepb::Schema) -> table::Result<SchemaFile> {
        let mut payload = Vec::new();
        payload.put_u32_le(1);
        payload.put_i64_le(10);
        payload.put_u64_le(0);
        let pb = schema.write_to_bytes().unwrap();
        payload.put_u32_le(pb.len() as u32);
        payload.extend_from_slice(&pb);
        open_schema_payload(payload)
    }

    #[test]
    fn test_schema_file_rejects_malformed_framing() {
        // Recompute checksums so these cases reach the parser past its footer.
        for len in 0..20 {
            assert!(
                open_schema_payload(vec![0; len]).is_err(),
                "header length {}",
                len
            );
        }
        open_schema_payload(vec![0; 20]).unwrap();
        for len in 1..4 {
            assert!(open_schema_payload(vec![0; 20 + len]).is_err());
        }
        let mut payload = vec![0; 20];
        payload.put_u32_le(u32::MAX);
        assert!(open_schema_payload(payload).is_err());
        let mut payload = vec![0; 20];
        payload.put_u32_le(1);
        payload.push(0xff); // Truncated protobuf tag.
        assert!(open_schema_payload(payload).is_err());

        let valid = build_schema_file(1, 10, vec![], 0);
        for len in 0..SchemaFileFooter::footer_size() {
            assert!(
                SchemaFile::open(Arc::new(InMemFile::new(100, valid[..len].to_vec().into())))
                    .is_err()
            );
        }
        let footer_offset = valid.len() - SchemaFileFooter::footer_size();
        for offset in [4, 5, 6, 8] {
            // Checksum type, compression, version, magic.
            let mut data = valid.clone();
            data[footer_offset + offset] = 0xff;
            assert!(SchemaFile::open(Arc::new(InMemFile::new(100, data.into()))).is_err());
        }
        let mut data = valid;
        data[0] ^= 1;
        assert!(matches!(
            SchemaFile::open(Arc::new(InMemFile::new(100, data.into()))),
            Err(table::Error::InvalidChecksum(_))
        ));
    }

    #[test]
    fn test_schema_file_rejects_malformed_schema_metadata() {
        let mut schema = kvenginepb::Schema::new();
        schema.set_table_id(10);
        // Storage-class-only tables with no columns remain valid.
        open_schema_pb(&schema).unwrap();
        schema.mut_columns().push(vec![0xff]);
        assert!(open_schema_pb(&schema).is_err());
        schema.mut_columns().clear();

        schema.mut_keys().push("unknown".to_owned());
        assert!(open_schema_pb(&schema).is_err());
        schema.mut_values().push(vec![]);
        open_schema_pb(&schema).unwrap();
        schema.mut_keys().clear();
        assert!(open_schema_pb(&schema).is_err());
        schema.mut_values().clear();

        let mut partition = kvenginepb::Partition::new();
        partition.set_id(11);
        partition.mut_keys().push("unknown".to_owned());
        schema.mut_partitions().push(partition);
        assert!(open_schema_pb(&schema).is_err());
        schema.mut_partitions().clear();

        // Exercise storage-class decoding via both table and partition properties.
        let mut properties = kvenginepb::Schema::new();
        StorageClassSpec::default().apply_to_schema_pb(&mut properties);
        for value in [
            vec![0xff],
            vec![0, 0xff],
            vec![0, 1],
            vec![0, 1, 1, 0, 0, 0],
            vec![0, 1, 0xff, 0xff, 0xff, 0xff],
        ] {
            schema.set_keys(properties.get_keys().to_vec().into());
            schema.set_values(vec![value.clone()].into());
            assert!(open_schema_pb(&schema).is_err());
            schema.mut_keys().clear();
            schema.mut_values().clear();
            let mut partition = kvenginepb::Partition::new();
            partition.set_id(11);
            partition.set_keys(properties.get_keys().to_vec().into());
            partition.set_values(vec![value].into());
            schema.mut_partitions().push(partition);
            assert!(open_schema_pb(&schema).is_err());
            schema.mut_partitions().clear();
        }
    }

    #[test]
    fn test_schema_file_rejects_unknown_column_types() {
        let columns = [new_column_info(3, true), new_int_handle_column_info()];
        let mut schema = kvenginepb::Schema::new();
        schema.set_table_id(10);
        for column in &columns {
            schema.mut_columns().push(column.write_to_bytes().unwrap());
        }
        open_schema_pb(&schema).unwrap();
        // Protobuf encoding and file checksums remain valid. Reject unknown
        // types in both ordinary columns and the final handle column.
        for (index, column) in columns.iter().enumerate() {
            for tp in [-1, 9999, i32::MAX] {
                let mut invalid_column = column.clone();
                invalid_column.set_tp(tp);
                schema.mut_columns()[index] = invalid_column.write_to_bytes().unwrap();
                assert!(matches!(
                    open_schema_pb(&schema),
                    Err(table::Error::Other(message))
                        if message.contains("unknown schema column type")
                ));
            }
            schema.mut_columns()[index] = column.write_to_bytes().unwrap();
        }
        open_schema_pb(&schema).unwrap();
    }

    #[test]
    fn test_schema_file_rejects_malformed_vector_index() {
        let mut schema = kvenginepb::Schema::new();
        schema.set_table_id(10);
        let mut index = kvenginepb::VectorIndexDef::new();
        index.set_col_id(3);
        schema.mut_vector_indexes().push(index);
        assert!(open_schema_pb(&schema).is_err());
        schema
            .mut_columns()
            .push(new_int_handle_column_info().write_to_bytes().unwrap());
        assert!(open_schema_pb(&schema).is_err());

        let mut column = new_column_info(3, false);
        column.set_column_len(3);
        schema
            .mut_columns()
            .insert(0, column.write_to_bytes().unwrap());
        open_schema_pb(&schema).unwrap();
        schema.mut_vector_indexes()[0]
            .mut_spec_keys()
            .push("distance".to_owned());
        assert!(open_schema_pb(&schema).is_err());
        schema.mut_vector_indexes()[0]
            .mut_spec_values()
            .push(vec![]);
        open_schema_pb(&schema).unwrap();
        column.set_column_len(-1);
        schema.mut_columns()[0] = column.write_to_bytes().unwrap();
        assert!(open_schema_pb(&schema).is_err());
    }

    fn new_column_info(id: i64, is_int: bool) -> tipb::ColumnInfo {
        let mut column_info = tipb::ColumnInfo::new();
        column_info.set_column_id(id);
        if is_int {
            column_info.set_tp(FieldTypeTp::LongLong as i32);
        } else {
            column_info.set_tp(FieldTypeTp::VarChar as i32);
            column_info.set_collation(Utf8Mb4GeneralCi as i32);
        }
        column_info
    }

    fn columnar_table_info(id: i64) -> TableInfo {
        TableInfo {
            id,
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            cols: Some(vec![TiDbColumnInfo {
                id: 1,
                offset: 0,
                state: STATE_PUBLIC,
                field_type: FieldType {
                    tp: 3,
                    charset: "binary".to_owned(),
                    collate: "binary".to_owned(),
                    ..Default::default()
                },
                ..Default::default()
            }]),
            tiflash_replica: Some(TiFlashReplica {
                count: 1,
                location_labels: None,
                available: false,
                available_partition_ids: None,
            }),
            ..Default::default()
        }
    }

    fn fulltext_index_info() -> IndexInfo {
        IndexInfo {
            id: 1,
            idx_name: CiStr {
                o: "idx_title".to_owned(),
                l: "idx_title".to_owned(),
            },
            tbl_name: CiStr::default(),
            idx_cols: Vec::new(),
            state: STATE_PUBLIC,
            is_unique: false,
            is_primary: false,
            is_invisible: false,
            is_global: false,
            mv_index: Some(false),
            vector_index: None,
            full_text_index: None,
        }
    }

    #[test]
    fn test_fulltext_indexes_skip_empty_index_columns() {
        let table_info = columnar_table_info(1);
        let mut index = fulltext_index_info();
        index.full_text_index = Some(FullTextIndexInfo {
            parser_type: FULLTEXT_NGRAM_ANALYZER_TYPE.to_owned(),
            index_fields: Vec::new(),
        });

        let definitions =
            fulltext_indexes_from_table_info(table_info.cols.as_ref().unwrap(), Some(&vec![index]))
                .unwrap();

        assert!(definitions.is_empty());
    }

    #[test]
    fn test_fulltext_indexes_normalize_legacy_fields_and_mark_legacy_layout() {
        let table_info = columnar_table_info(1);
        let mut index = fulltext_index_info();
        index.idx_cols = vec![IndexColumn {
            name: CiStr {
                o: "title".to_owned(),
                l: "title".to_owned(),
            },
            offset: 0,
            length: -1,
        }];
        index.full_text_index = Some(FullTextIndexInfo {
            parser_type: FULLTEXT_STANDARD_ANALYZER_TYPE.to_owned(),
            index_fields: Vec::new(),
        });

        let definitions =
            fulltext_indexes_from_table_info(table_info.cols.as_ref().unwrap(), Some(&vec![index]))
                .unwrap();

        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].get_index_fields().len(), 1);
        assert_eq!(definitions[0].get_index_fields()[0].get_col_id(), 1);
        assert_eq!(
            definitions[0].get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutLegacyBody
        );
    }

    #[test]
    fn test_fulltext_indexes_mark_new_single_field_as_ordinal_layout() {
        let table_info = columnar_table_info(1);
        let mut index = fulltext_index_info();
        index.idx_cols = vec![IndexColumn {
            name: CiStr {
                o: "title".to_owned(),
                l: "title".to_owned(),
            },
            offset: 0,
            length: -1,
        }];
        index.full_text_index = Some(FullTextIndexInfo {
            parser_type: FULLTEXT_STANDARD_ANALYZER_TYPE.to_owned(),
            index_fields: vec![FullTextIndexFieldInfo {
                column_id: 1,
                index_field_option: TiDbFullTextIndexFieldOption::StandardV1 { enable_bm25: true },
            }],
        });

        let definitions =
            fulltext_indexes_from_table_info(table_info.cols.as_ref().unwrap(), Some(&vec![index]))
                .unwrap();

        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].get_index_fields().len(), 1);
        assert_eq!(
            definitions[0].get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
        );
    }

    // Schema files written before `initial_field_layout` omit protobuf field 21.
    // Opening those bytes must keep UNSPECIFIED so later tracking can default
    // them to legacy; the file must not invent a layout on parse.
    #[test]
    fn test_schema_file_roundtrip_keeps_unspecified_fts_layout() {
        let mut index = FullTextIndexDef::new();
        index.set_index_id(7);
        index.set_col_id(101);
        index.set_parser_type(FULLTEXT_STANDARD_ANALYZER_TYPE.to_owned());
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(101);
        index.mut_index_fields().push(field);
        assert_eq!(
            index.get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutUnspecified
        );

        let unspecified_bytes = index.write_to_bytes().unwrap();
        let mut with_legacy = index.clone();
        with_legacy.set_initial_field_layout(FtsFieldLayout::FtsFieldLayoutLegacyBody);
        assert!(
            unspecified_bytes.len() < with_legacy.write_to_bytes().unwrap().len(),
            "proto3 must omit unspecified initial_field_layout, matching old schema files"
        );

        let schema = Schema::new(SchemaBuf::new(
            11,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(101, false)],
            vec![],
            101,
            vec![],
            vec![index],
            StorageClassSpec::default(),
            None,
        ));
        let data = build_schema_file(1, 10, vec![schema], 0);
        let schema_file = SchemaFile::open(Arc::new(InMemFile::new(100, data.into()))).unwrap();
        let loaded = &schema_file.get_table(11).unwrap().fulltext_indexes;
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].get_index_id(), 7);
        assert_eq!(loaded[0].get_col_id(), 101);
        assert_eq!(loaded[0].get_index_fields()[0].get_col_id(), 101);
        assert_eq!(
            loaded[0].get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutUnspecified
        );
    }

    #[test]
    fn test_fulltext_legacy_fields_prefer_first_index_field() {
        let fulltext_index = FullTextIndexInfo {
            parser_type: FULLTEXT_NGRAM_ANALYZER_TYPE.to_owned(),
            index_fields: vec![FullTextIndexFieldInfo {
                column_id: 2,
                index_field_option: TiDbFullTextIndexFieldOption::StandardV1 { enable_bm25: true },
            }],
        };

        assert_eq!(
            fulltext_legacy_fields(&fulltext_index, 1),
            (2, FULLTEXT_STANDARD_ANALYZER_TYPE.to_owned())
        );
    }

    #[test]
    fn test_fulltext_indexes_preserve_order_duplicates_and_options() {
        let table_info = columnar_table_info(1);
        let mut index = fulltext_index_info();
        index.idx_cols = vec![IndexColumn {
            name: CiStr {
                o: "title".to_owned(),
                l: "title".to_owned(),
            },
            offset: 0,
            length: -1,
        }];
        index.full_text_index = Some(FullTextIndexInfo {
            parser_type: String::new(),
            index_fields: vec![
                FullTextIndexFieldInfo {
                    column_id: 1,
                    index_field_option: TiDbFullTextIndexFieldOption::StandardV1 {
                        enable_bm25: true,
                    },
                },
                FullTextIndexFieldInfo {
                    column_id: 1,
                    index_field_option: TiDbFullTextIndexFieldOption::NgramV1 {
                        enable_bm25: false,
                        ngram: FullTextNgramOption {
                            min_gram: 2,
                            max_gram: 3,
                            granularity: FULLTEXT_NGRAM_GRANULARITY_CHAR.to_owned(),
                            lower_case: true,
                        },
                    },
                },
                FullTextIndexFieldInfo {
                    column_id: 2,
                    index_field_option: TiDbFullTextIndexFieldOption::PathHierarchyV1 {
                        enable_bm25: false,
                        path_hierarchy: FullTextPathHierarchyOption {
                            delimiter: "/".to_owned(),
                        },
                    },
                },
            ],
        });

        let definitions =
            fulltext_indexes_from_table_info(table_info.cols.as_ref().unwrap(), Some(&vec![index]))
                .unwrap();

        assert_eq!(definitions.len(), 1);
        assert_eq!(
            definitions[0].get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
        );
        let fields = &definitions[0].index_fields;
        assert_eq!(
            fields.iter().map(|field| field.col_id).collect::<Vec<_>>(),
            vec![1, 1, 2]
        );
        assert_eq!(
            fields[0].get_index_field_option().analyzer_type,
            FullTextAnalyzerType::FtsAnalyzerStandardV1
        );
        assert!(fields[0].get_index_field_option().enable_bm25);
        assert_eq!(
            fields[1].get_index_field_option().analyzer_type,
            FullTextAnalyzerType::FtsAnalyzerNgramV1
        );
        assert!(!fields[1].get_index_field_option().enable_bm25);
        assert_eq!(fields[1].get_index_field_option().get_ngram().min_gram, 2);
        assert_eq!(fields[1].get_index_field_option().get_ngram().max_gram, 3);
        assert!(fields[1].get_index_field_option().get_ngram().lower_case);
        assert_eq!(
            fields[2].get_index_field_option().analyzer_type,
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1
        );
        assert_eq!(
            fields[2]
                .get_index_field_option()
                .get_path_hierarchy()
                .delimiter,
            "/"
        );
    }

    #[test]
    fn test_fulltext_ngram_preserves_lower_case_and_enforces_limit() {
        let index = fulltext_index_info();
        let mut ngram = FullTextNgramOption {
            min_gram: 2,
            max_gram: FULLTEXT_NGRAM_MAX_GRAM_LIMIT,
            granularity: FULLTEXT_NGRAM_GRANULARITY_WORD.to_owned(),
            lower_case: false,
        };

        let metadata =
            normalize_fulltext_ngram_option(&index, FULLTEXT_NGRAM_ANALYZER_TYPE, &ngram).unwrap();
        assert!(!metadata.lower_case);

        ngram.max_gram += 1;
        let error = normalize_fulltext_ngram_option(&index, FULLTEXT_NGRAM_ANALYZER_TYPE, &ngram)
            .unwrap_err();
        assert!(error.to_string().contains("max_gram must be <= 5"));
    }

    #[test]
    fn test_fulltext_path_hierarchy_rejects_empty_delimiter() {
        let index = fulltext_index_info();
        let field_option = TiDbFullTextIndexFieldOption::PathHierarchyV1 {
            enable_bm25: false,
            path_hierarchy: FullTextPathHierarchyOption {
                delimiter: String::new(),
            },
        };

        let error = build_fulltext_index_field_option(&index, &field_option).unwrap_err();
        assert!(error.to_string().contains("requires a non-empty delimiter"));
    }

    #[test]
    fn test_schema_file_with_columnar() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let schema_1 = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true), new_column_info(4, false)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let schema_2 = Schema::new(SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let schemas = vec![schema_1, schema_2];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();
        assert_eq!(&schemas[0], schema_file.get_table(10).unwrap());
        assert_eq!(&schemas[1], schema_file.get_table(20).unwrap());
        assert_eq!(schema_version, schema_file.get_version());

        for case in vec![
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 21, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_table_key(keyspace_id, 13, true, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, false, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b"0"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, true, b""),
                end_key: encode_table_key(keyspace_id, 13, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, false, b"123"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, true, b"123"),
                overlap: true,
            },
        ] {
            assert_eq!(
                schema_file.overlap(&case.start_key, &case.end_key, keyspace_id),
                case.overlap,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_schema_file_with_storage_class() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let mut schema_buf_1 = SchemaBuf::default();
        schema_buf_1.table_id = 10;
        schema_buf_1.set_storage_class(StorageClass::Ia);
        let schema_1 = Schema::new(schema_buf_1);
        let mut schema_buf_2 = SchemaBuf::default();
        schema_buf_2.table_id = 20;
        schema_buf_2.set_storage_class(StorageClass::Standard);
        let schema_2 = Schema::new(schema_buf_2);
        let schemas = vec![schema_1, schema_2];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();
        assert_eq!(&schemas[0], schema_file.get_table(10).unwrap());
        assert_eq!(&schemas[1], schema_file.get_table(20).unwrap());
        assert_eq!(schema_version, schema_file.get_version());

        for case in vec![
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 19, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 21, false, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_table_key(keyspace_id, 13, true, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 9, true, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, true, b""),
                end_key: encode_table_key(keyspace_id, 13, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, false, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, true, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, true, b"012"),
                end_key: encode_table_key(keyspace_id, 10, true, b"123"),
                overlap: true,
            },
        ] {
            assert_eq!(
                schema_file.overlap(&case.start_key, &case.end_key, keyspace_id),
                case.overlap,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_schema_file_with_columnar_and_storage_class() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let schema_1 = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true), new_column_info(4, false)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let mut schema_buf_2 = SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        );
        schema_buf_2.set_storage_class(StorageClass::Standard);
        let schema_2 = Schema::new(schema_buf_2);
        let mut schema_buf_3 = SchemaBuf::default();
        schema_buf_3.table_id = 30;
        schema_buf_3.set_storage_class(StorageClass::Ia);
        let schema_3 = Schema::new(schema_buf_3);
        let schemas = vec![schema_1, schema_2, schema_3];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();
        assert_eq!(&schemas[0], schema_file.get_table(10).unwrap());
        assert_eq!(&schemas[1], schema_file.get_table(20).unwrap());
        assert_eq!(&schemas[2], schema_file.get_table(30).unwrap());
        assert_eq!(schema_version, schema_file.get_version());

        for case in vec![
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 29, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 31, false, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_table_key(keyspace_id, 23, true, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 11, false, b""),
                end_key: encode_table_key(keyspace_id, 19, true, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 11, true, b""),
                end_key: encode_table_key(keyspace_id, 20, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, true, b""),
                end_key: encode_table_key(keyspace_id, 23, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 19, true, b"012"),
                end_key: encode_table_key(keyspace_id, 19, true, b"123"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b"012"),
                end_key: encode_table_key(keyspace_id, 20, false, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b"012"),
                end_key: encode_table_key(keyspace_id, 20, true, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, true, b"012"),
                end_key: encode_table_key(keyspace_id, 20, true, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 21, false, b"012"),
                end_key: encode_table_key(keyspace_id, 21, false, b"123"),
                overlap: false,
            },
        ] {
            assert_eq!(
                schema_file.overlap(&case.start_key, &case.end_key, keyspace_id),
                case.overlap,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_contains_schema() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let schema_1 = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true), new_column_info(4, false)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let schema_2 = Schema::new(SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let schema_3 = Schema::new(SchemaBuf::new(
            30,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let schemas = vec![schema_1.clone(), schema_2.clone()];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();
        assert!(schema_file.contains(&schemas));
        let reverse_schemas = vec![schema_2.clone(), schema_1.clone()];
        assert!(schema_file.contains(&reverse_schemas));
        let single_schema = vec![schema_1.clone()];
        assert!(schema_file.contains(&single_schema));
        let more_schema = vec![schema_1, schema_2, schema_3];
        assert!(!schema_file.contains(&more_schema));
    }

    #[test]
    fn test_schema_file_with_partition_tables() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let schema_1 = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true), new_column_info(4, false)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let partitions = vec![
            (21, StorageClassSpec::default()),
            (22, StorageClassSpec::default()),
            (23, StorageClassSpec::default()),
        ];
        let schema_2 = Schema::new(SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            Some(partitions),
        ));
        let schemas = vec![schema_1, schema_2];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();
        assert_eq!(&schemas[0], schema_file.get_table(10).unwrap());
        assert_eq!(&schemas[1], schema_file.get_table(20).unwrap());
        assert_eq!(
            schemas[1].columns,
            schema_file.get_table(21).unwrap().columns
        );
        assert_eq!(
            schemas[1].columns,
            schema_file.get_table(22).unwrap().columns
        );
        assert_eq!(
            schemas[1].columns,
            schema_file.get_table(23).unwrap().columns
        );
        assert_eq!(schema_version, schema_file.get_version());
        for case in vec![
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: ApiV2::get_txn_keyspace_prefix(keyspace_id),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 21, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 23, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 24, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_meta_key(keyspace_id, b"def"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_table_key(keyspace_id, 13, true, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, false, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b""),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b"0"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, true, b""),
                end_key: encode_table_key(keyspace_id, 13, false, b""),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, false, b"123"),
                overlap: false,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, true, b"123"),
                overlap: true,
            },
            OverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 11, false, b"123"),
                overlap: true,
            },
        ] {
            assert_eq!(
                schema_file.overlap(&case.start_key, &case.end_key, keyspace_id),
                case.overlap,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_schema_file_overlap_storage_class() {
        let keyspace_id = 1;
        let schema_version = 1234i64;

        let schema_1 = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true), new_column_info(4, false)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClass::Ia.into(),
            None,
        ));

        let partitions = vec![
            (21, StorageClassSpec::default()),
            (22, StorageClass::Ia.into()),
            (23, StorageClassSpec::default()),
        ];
        let schema_2 = Schema::new(SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClassSpec::default(),
            Some(partitions),
        ));

        let schemas = vec![schema_1, schema_2];
        let data = build_schema_file(keyspace_id, schema_version, schemas.clone(), 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();

        let sc_tables = schema_file.tables_with_storage_class();
        assert_eq!(sc_tables, HashSet::from_iter([10, 20]));

        for case in vec![
            ScOverlapCase {
                start_key: ApiV2::get_keyspace_prefix_by_id(keyspace_id),
                end_key: encode_meta_key(keyspace_id, b"def"),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: ApiV2::get_keyspace_prefix_by_id(keyspace_id),
                end_key: ApiV2::get_keyspace_prefix_by_id(keyspace_id + 1),
                expect: Either::Right(vec![
                    encode_table_prefix(keyspace_id, 10),
                    encode_table_prefix(keyspace_id, 11),
                    encode_table_prefix(keyspace_id, 22),
                    encode_table_prefix(keyspace_id, 23),
                ]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                expect: Either::Right(vec![
                    encode_table_prefix(keyspace_id, 22),
                    encode_table_prefix(keyspace_id, 23),
                ]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 21, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                expect: Either::Right(vec![
                    encode_table_prefix(keyspace_id, 22),
                    encode_table_prefix(keyspace_id, 23),
                ]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 23, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 24, true, b""),
                end_key: ApiV2::get_txn_keyspace_prefix(keyspace_id + 1),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_meta_key(keyspace_id, b"def"),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: encode_meta_key(keyspace_id, b"abc"),
                end_key: encode_table_key(keyspace_id, 13, true, b""),
                expect: Either::Right(vec![
                    encode_table_prefix(keyspace_id, 10),
                    encode_table_prefix(keyspace_id, 11),
                ]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, false, b""),
                expect: Either::Right(vec![encode_table_prefix(keyspace_id, 10)]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b""),
                expect: Either::Right(vec![encode_table_prefix(keyspace_id, 10)]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 1, true, b""),
                end_key: encode_table_key(keyspace_id, 10, true, b"0"),
                expect: Either::Right(vec![encode_table_prefix(keyspace_id, 10)]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 10, true, b""),
                end_key: encode_table_key(keyspace_id, 13, false, b""),
                expect: Either::Right(vec![encode_table_prefix(keyspace_id, 11)]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, false, b"123"),
                expect: Either::Left(10),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 10, false, b"012"),
                end_key: encode_table_key(keyspace_id, 10, true, b"123"),
                expect: Either::Left(10),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 21, false, b"012"),
                end_key: encode_table_key(keyspace_id, 21, true, b"123"),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 22, false, b"012"),
                end_key: encode_table_key(keyspace_id, 22, true, b"123"),
                expect: Either::Left(22),
            },
        ] {
            let range = DataBound::new(
                InnerKey::from_outer_key(&case.start_key),
                InnerKey::from_outer_end_key(&case.end_key),
                false,
            );
            let expect: Either<i64, Vec<OwnedInnerKey>> = match case.expect {
                Either::Left(table_id) => Either::Left(table_id),
                Either::Right(ref keys) => Either::Right(
                    keys.iter()
                        .map(|key| OwnedInnerKey::new(Bytes::copy_from_slice(key)))
                        .collect(),
                ),
            };
            assert_eq!(
                schema_file.overlap_storage_class_tables(range),
                expect,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_partitioned_global_index_follows_table_storage_class() {
        let keyspace_id = 1;
        let schema_version = 1234i64;
        let partitions = vec![
            (21, StorageClassSpec::default()),
            (22, StorageClass::Ia.into()),
            (23, StorageClassSpec::default()),
        ];
        let schema = Schema::new(SchemaBuf::new(
            20,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, false), new_column_info(4, true)],
            vec![],
            4,
            vec![],
            vec![],
            StorageClass::Ia.into(),
            Some(partitions),
        ));
        let data = build_schema_file(keyspace_id, schema_version, vec![schema], 0);
        let file = Arc::new(InMemFile::new(100, data.into()));
        let schema_file = SchemaFile::open(file).unwrap();

        assert_eq!(
            schema_file.tables_with_storage_class(),
            HashSet::from_iter([20])
        );

        for case in [
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 20, false, b"012"),
                end_key: encode_table_key(keyspace_id, 20, false, b"123"),
                expect: Either::Left(20),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 21, false, b"012"),
                end_key: encode_table_key(keyspace_id, 21, true, b"123"),
                expect: Either::Right(vec![]),
            },
            ScOverlapCase {
                start_key: encode_table_key(keyspace_id, 22, false, b"012"),
                end_key: encode_table_key(keyspace_id, 22, true, b"123"),
                expect: Either::Left(22),
            },
        ] {
            let range = DataBound::new(
                InnerKey::from_outer_key(&case.start_key),
                InnerKey::from_outer_end_key(&case.end_key),
                false,
            );
            let expect: Either<i64, Vec<OwnedInnerKey>> = match case.expect {
                Either::Left(table_id) => Either::Left(table_id),
                Either::Right(ref keys) => Either::Right(
                    keys.iter()
                        .map(|key| OwnedInnerKey::new(Bytes::copy_from_slice(key)))
                        .collect(),
                ),
            };
            assert_eq!(
                schema_file.overlap_storage_class_tables(range),
                expect,
                "{:?}",
                case
            );
        }
    }

    #[derive(Debug)]
    struct OverlapCase {
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        overlap: bool,
    }

    #[derive(Debug)]
    struct ScOverlapCase {
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        expect: Either<i64, Vec<Vec<u8>>>,
    }

    fn encode_table_key(keyspace_id: u32, table_id: i64, is_row: bool, suffix: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(KEYSPACE_PREFIX_LEN + TABLE_PREFIX_KEY_LEN);
        key.put(ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice());
        key.put(TABLE_PREFIX);
        key.encode_i64(table_id).unwrap();
        if is_row {
            key.put(RECORD_PREFIX_SEP);
        } else {
            key.put(INDEX_PREFIX_SEP);
        }
        key.put(suffix);
        key
    }

    fn encode_table_prefix(keyspace_id: u32, table_id: i64) -> Vec<u8> {
        let mut key = Vec::with_capacity(KEYSPACE_PREFIX_LEN + TABLE_PREFIX_KEY_LEN);
        key.put(ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice());
        key.put(TABLE_PREFIX);
        key.encode_i64(table_id).unwrap();
        key
    }

    fn encode_meta_key(keyspace_id: u32, suffix: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(KEYSPACE_PREFIX_LEN + TABLE_PREFIX_KEY_LEN);
        key.put(ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice());
        key.push(TIDB_META_KEY_PREFIX);
        key.put(suffix);
        key
    }
}
