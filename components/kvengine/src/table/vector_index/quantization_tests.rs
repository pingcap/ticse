// Copyright 2026 PingCAP, Inc.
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

use std::{convert::TryInto, fs};

use futures::executor::block_on;
use schema::schema::StorageClassSpec;
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};
use tipb::ColumnInfo;

use super::*;
use crate::table::{
    columnar::{
        ColumnarFileBuilder, ColumnarMetaCache, ColumnarTableBuildOptions, ColumnarTableBuilder,
        new_common_handle_column_info, new_int_handle_column_info, new_version_column_info,
    },
    file::{InMemFile, LocalFile},
    schema_file::SchemaBuf,
};

fn schema(dimensions: usize, common_handle: bool, distance: bool) -> Schema {
    let mut column = ColumnInfo::new();
    column.set_column_id(if distance {
        VIRTUAL_DISTANCE_COLUMN_ID
    } else {
        1
    });
    column.set_tp(if distance {
        FieldTypeTp::Float
    } else {
        FieldTypeTp::TiDbVectorFloat32
    } as i32);
    column.set_flen(dimensions as isize);
    SchemaBuf::new(
        1,
        if common_handle {
            new_common_handle_column_info()
        } else {
            new_int_handle_column_info()
        },
        new_version_column_info(),
        vec![column],
        vec![],
        0,
        vec![],
        vec![],
        StorageClassSpec::default(),
        None,
    )
    .into()
}

fn random_vectors(count: usize, dimensions: usize) -> Vec<Vec<f32>> {
    let mut seed = 123456789u64;
    (0..count)
        .map(|_| {
            (0..dimensions)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    (seed as u32 as f64 / u32::MAX as f64 * 2.0 - 1.0) as f32
                })
                .collect()
        })
        .collect()
}

fn vector_bytes(vector: &[f32]) -> Vec<u8> {
    let mut bytes = vec![];
    bytes
        .write_vector_float32(VectorFloat32Ref::from_f32(vector))
        .unwrap();
    bytes
}

fn push_row(
    block: &mut Block,
    common: bool,
    handle: i64,
    version: u64,
    deleted: bool,
    vector: &[f32],
) {
    let handle = if common {
        format!("{handle:08x}").into_bytes()
    } else {
        handle.to_le_bytes().to_vec()
    };
    block.handles.push_value(&handle);
    block.versions.push_version(version, deleted);
    block.columns[0].push_value(&vector_bytes(vector));
}

fn build_index(
    block: &Block,
    dimensions: usize,
    common: bool,
    metric: &str,
    quantization: VectorQuantization,
) -> Vec<u8> {
    let mut builder = VectorIndexBuilder::new_with_quantization(
        dimensions,
        metric,
        300.into(),
        1,
        1,
        1,
        common,
        quantization,
    )
    .unwrap();
    builder.add_block(block, 0).unwrap();
    builder.build().unwrap()
}

fn open(data: Vec<u8>) -> Result<VectorIndexFile> {
    VectorIndexFile::new(Arc::new(InMemFile::new(10, data.into())), 0, None)
}

// Rewrite one property while preserving the historical V2 layout and native
// payload.
fn replace_property(data: Vec<u8>, value: Option<&[u8]>, version: u32) -> Vec<u8> {
    let footer_offset = data.len() - VectorIndexFileFooter::size();
    let mut footer = VectorIndexFileFooter::default();
    footer.unmarshal(&data[footer_offset..]);
    let props_offset = footer_offset - footer.props_size();
    let mut props = &data[props_offset..footer_offset];
    let mut output = data[..props_offset].to_vec();
    while !props.is_empty() {
        let key_len = props.get_u16_le() as usize;
        let key = &props[..key_len];
        props.advance(key_len);
        let value_len = props.get_u32_le() as usize;
        let original = &props[..value_len];
        props.advance(value_len);
        let replacement = if key == PROP_QUANTIZATION.as_bytes() {
            value
        } else {
            Some(original)
        };
        if let Some(replacement) = replacement {
            output.put_u16_le(key_len as u16);
            output.extend_from_slice(key);
            output.put_u32_le(replacement.len() as u32);
            output.extend_from_slice(replacement);
        }
    }
    footer.props_size = (output.len() - props_offset) as u32;
    footer.format_ver = version;
    output.extend_from_slice(&footer.marshal());
    output
}

#[test]
fn test_quantization_metadata_and_legacy_v2() {
    let schema = schema(3, false, false);
    let mut block = Block::new(&schema);
    push_row(
        &mut block,
        false,
        1,
        100,
        false,
        &[1.234567, 2.345678, 3.456789],
    );
    let data = build_index(&block, 3, false, "COSINE", VectorQuantization::F32);
    let legacy = open(replace_property(data.clone(), None, FORMAT_VERSION_V2)).unwrap();
    assert_eq!(legacy.quantization, VectorQuantization::F32);
    block_on(legacy.load_data()).unwrap();
    let (items, _) = block_on(legacy.search(&[1.0, 2.0, 3.0], 1, 150, false, &[])).unwrap();
    assert_eq!(items[0].value, [1.234567, 2.345678, 3.456789]);
    assert!(matches!(
        open(replace_property(
            data.clone(),
            Some(b"unknown"),
            FORMAT_VERSION_V3
        )),
        Err(Error::Other(_))
    ));
    assert!(matches!(
        open(replace_property(
            data.clone(),
            Some(b"f16"),
            FORMAT_VERSION_V2
        )),
        Err(Error::Other(_))
    ));
    assert!(matches!(
        open(replace_property(data.clone(), None, FORMAT_VERSION_V3)),
        Err(Error::Other(_))
    ));
    let mismatch = open(replace_property(data, Some(b"f16"), FORMAT_VERSION_V3)).unwrap();
    assert!(
        block_on(mismatch.load_data())
            .unwrap_err()
            .to_string()
            .contains("does not match native header")
    );

    let defaults: VectorIndexBuildOptions = serde_json::from_str("{}").unwrap();
    assert_eq!(defaults.quantization, VectorQuantization::F32);
    for name in ["f32", "f16", "bf16", "i8"] {
        let opts: VectorIndexBuildOptions =
            serde_json::from_str(&format!(r#"{{"quantization":"{name}"}}"#)).unwrap();
        assert_eq!(opts.quantization.name(), name);
        assert_eq!(
            serde_json::from_value::<VectorIndexBuildOptions>(serde_json::to_value(opts).unwrap())
                .unwrap(),
            opts
        );
    }
    serde_json::from_str::<VectorIndexBuildOptions>(r#"{"quantization":"sq8"}"#).unwrap_err();
}

#[test]
fn test_quantization_size_and_recall() {
    quantization_size_and_recall(128);
}

#[test]
fn test_quantization_high_dimension_recall() {
    quantization_size_and_recall(1536);
}

fn quantization_size_and_recall(dimensions: usize) {
    const ROWS: usize = 1024;
    const QUERIES: usize = 32;
    let vectors = random_vectors(ROWS + QUERIES, dimensions);
    let mut block = Block::new(&schema(dimensions, false, false));
    for (handle, vector) in vectors[..ROWS].iter().enumerate() {
        push_row(&mut block, false, handle as i64, 100, false, vector);
    }
    let mut sizes = vec![];
    for quantization in [
        VectorQuantization::F32,
        VectorQuantization::F16,
        VectorQuantization::BF16,
        VectorQuantization::I8,
    ] {
        let data = build_index(&block, dimensions, false, "COSINE", quantization);
        sizes.push(data.len());
        let local_path = tempfile::NamedTempFile::new().unwrap().into_temp_path();
        fs::write(&local_path, &data).unwrap();
        let local = VectorIndexFile::new(
            Arc::new(LocalFile::open(11, local_path.to_path_buf()).unwrap()),
            0,
            None,
        )
        .unwrap();
        block_on(local.load_data()).unwrap();
        assert!(!local.index_data().is_in_mem());
        let file = open(data).unwrap();
        assert_eq!(file.quantization, quantization);
        block_on(file.load_data()).unwrap();
        assert_eq!(file.index().quantization(), quantization.scalar_kind());
        std::thread::scope(|scope| {
            for ef in [0, 1, 64, 256] {
                let file = &file;
                let local = &local;
                let query = &vectors[ROWS];
                scope.spawn(move || {
                    for _ in 0..10 {
                        let memory =
                            block_on(file.search_with_expansion(query, 10, ef, 150, true, &[]))
                                .unwrap()
                                .0;
                        let mapped =
                            block_on(local.search_with_expansion(query, 10, ef, 150, true, &[]))
                                .unwrap()
                                .0;
                        assert_eq!(
                            memory
                                .iter()
                                .map(VectorItem::get_int_handle)
                                .collect::<Vec<_>>(),
                            mapped
                                .iter()
                                .map(VectorItem::get_int_handle)
                                .collect::<Vec<_>>()
                        );
                        assert_eq!(
                            memory.iter().map(|item| item.distance).collect::<Vec<_>>(),
                            mapped.iter().map(|item| item.distance).collect::<Vec<_>>()
                        );
                    }
                });
            }
        });
        let mut hits = 0;
        let mut rerank_hits = 0;
        for query in &vectors[ROWS..] {
            let target = VectorFloat32Ref::from_f32(query);
            let mut exact = vectors[..ROWS]
                .iter()
                .enumerate()
                .map(|(key, vector)| {
                    (
                        key as i64,
                        target
                            .cosine_distance(VectorFloat32Ref::from_f32(vector))
                            .unwrap(),
                    )
                })
                .collect::<Vec<_>>();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let (items, _) =
                block_on(file.search_with_expansion(query, 10, 256, 150, true, &[])).unwrap();
            hits += items
                .iter()
                .filter(|item| {
                    exact[..10]
                        .iter()
                        .any(|(key, _)| *key == item.get_int_handle())
                })
                .count();
            let (candidates, _) = block_on(file.search_with_expansion(
                query,
                10 * QUANTIZED_CANDIDATE_MULTIPLIER,
                256,
                150,
                true,
                &[],
            ))
            .unwrap();
            let mut reranked = candidates
                .iter()
                .map(|item| {
                    let handle = item.get_int_handle();
                    *exact.iter().find(|(key, _)| *key == handle).unwrap()
                })
                .collect::<Vec<_>>();
            reranked.sort_by(|a, b| a.1.total_cmp(&b.1));
            rerank_hits += reranked[..10]
                .iter()
                .filter(|(key, _)| exact[..10].iter().any(|(expected, _)| key == expected))
                .count();
        }
        println!(
            "quantization={} rows={ROWS} dimensions={dimensions} bytes={} recall@10={:.4} rerank40_recall@10={:.4}",
            quantization.name(),
            file.file_size(),
            hits as f64 / 320.0,
            rerank_hits as f64 / 320.0
        );
        if dimensions == 128 || quantization != VectorQuantization::I8 {
            assert!(
                hits >= 288,
                "raw recall below 90%: {:?}, {}",
                quantization,
                hits
            );
            assert!(
                rerank_hits >= 304,
                "reranked recall below 95%: {:?}, {}",
                quantization,
                rerank_hits
            );
        } else {
            // Native I8 uses normalization to a fixed 127 scale, so precision
            // falls as dimensionality rises. Measure the candidate rerank gain.
            assert!(
                rerank_hits > hits,
                "reranking must improve high-dimensional I8 recall"
            );
        }
    }
    assert!(sizes[1] * 10 < sizes[0] * 7);
    assert!(sizes[2] * 10 < sizes[0] * 7);
    assert!(sizes[3] * 2 < sizes[0]);
}

#[test]
fn test_quantized_reader_original_vectors_and_mvcc() {
    for common in [false, true] {
        for (metric, kind) in [
            ("COSINE", VectorQuantization::F16),
            ("COSINE", VectorQuantization::BF16),
            ("COSINE", VectorQuantization::I8),
            ("L2", VectorQuantization::F16),
            ("L2", VectorQuantization::BF16),
        ] {
            let dimensions = 16;
            let vectors = random_vectors(64, dimensions);
            let base_schema = schema(dimensions, common, false);
            let mut block = Block::new(&base_schema);
            for (handle, vector) in vectors.iter().enumerate() {
                if handle == 5 {
                    // The reranker must skip the version newer than the query's snapshot.
                    push_row(&mut block, common, handle as i64, 200, false, &vectors[20]);
                }
                if handle == 8 {
                    push_row(&mut block, common, handle as i64, 200, true, vector);
                }
                push_row(&mut block, common, handle as i64, 100, false, vector);
            }
            let file = open(build_index(&block, dimensions, common, metric, kind)).unwrap();
            assert_eq!(file.quantization, kind);
            let mut index = VectorIndex::new(1, 1, 1);
            index.files.push(file);

            let mut table_builder = ColumnarTableBuilder::new(
                base_schema.clone(),
                ColumnarTableBuildOptions::default(),
                None,
                20,
                1,
            );
            let mut offset = 0;
            while offset < block.length() {
                offset = table_builder.append_block(&block, offset);
            }
            let mut file_builder = ColumnarFileBuilder::new(20, Some(300.into()), None);
            file_builder.add_table(table_builder);
            let (data, _) = file_builder.build();
            let columnar = ColumnarFile::open(
                Arc::new(InMemFile::new(20, data.into())),
                None,
                ColumnarMetaCache::default(),
            )
            .unwrap();
            let mut levels = ColumnarLevels::new();
            levels.add_file(1, columnar);
            for distance_proj in [false, true] {
                let output_schema = schema(dimensions, common, distance_proj);
                let mut reader = VectorItemsReader::new(
                    output_schema.clone(),
                    &base_schema,
                    &index,
                    &vectors[5],
                    1,
                    256,
                    150,
                    None,
                    None,
                    &levels,
                    None,
                    if metric == "COSINE" {
                        VectorDistanceMetric::Cosine
                    } else {
                        VectorDistanceMetric::L2
                    },
                    distance_proj,
                )
                .unwrap();
                let start = if common {
                    vec![]
                } else {
                    i64::MIN.to_le_bytes().to_vec()
                };
                block_on(reader.seek(&start)).unwrap();
                let selected = &reader.items.as_ref().unwrap()[0];
                assert_eq!(selected.version, 100);
                assert_eq!(
                    selected.value, vectors[5],
                    "SQL values must retain original F32 bits"
                );
                assert!(selected.distance.abs() < 1e-6);
                let mut output = Block::new(&output_schema);
                assert_eq!(block_on(reader.read(&mut output, 1)).unwrap(), 1);
                if distance_proj {
                    let bytes: [u8; 8] =
                        output.columns[0].get_not_null_value(0).try_into().unwrap();
                    assert!(f64::from_le_bytes(bytes).abs() < 1e-6);
                } else {
                    assert_eq!(
                        output.columns[0].get_not_null_value(0),
                        vector_bytes(&vectors[5])
                    );
                }
            }
            // A later snapshot must not return the tombstoned handle.
            let (items, _) = block_on(index.files[0].search_with_expansion(
                &vectors[8],
                64,
                256,
                250,
                true,
                &[],
            ))
            .unwrap();
            assert!(!items.iter().any(|item| {
                item.handle
                    == if common {
                        format!("{:08x}", 8).into_bytes()
                    } else {
                        8i64.to_le_bytes().to_vec()
                    }
            }));
        }
    }
}

#[test]
fn test_i8_l2_fallback_and_zero_vectors() {
    let mut block = Block::new(&schema(3, false, false));
    push_row(&mut block, false, 0, 100, false, &[0.0; 3]);
    push_row(
        &mut block,
        false,
        1,
        100,
        false,
        &[0.123456, 0.234567, 0.345678],
    );
    let file = open(build_index(&block, 3, false, "L2", VectorQuantization::I8)).unwrap();
    assert_eq!(file.quantization, VectorQuantization::F32);
    assert_eq!(file.footer.format_version(), FORMAT_VERSION_V2);
    let file = open(build_index(
        &block,
        3,
        false,
        "COSINE",
        VectorQuantization::I8,
    ))
    .unwrap();
    block_on(file.load_data()).unwrap();
    let (items, _) = block_on(file.search(&[0.0; 3], 2, 150, true, &[])).unwrap();
    assert!(items.iter().all(|item| item.distance.is_finite()));
}

#[test]
fn test_filtered_quantized_search_with_no_visible_rows() {
    for kind in [
        VectorQuantization::F32,
        VectorQuantization::F16,
        VectorQuantization::BF16,
        VectorQuantization::I8,
    ] {
        let mut block = Block::new(&schema(3, false, false));
        for handle in 0..24 {
            push_row(&mut block, false, handle, 100, true, &[0.1, 0.2, 0.3]);
        }
        let file = open(build_index(&block, 3, false, "COSINE", kind)).unwrap();
        let (items, deleted) =
            block_on(file.search_with_expansion(&[0.1, 0.2, 0.3], 3, 1, 150, true, &[])).unwrap();
        assert!(items.is_empty());
        assert_eq!(deleted.len(), 24);
        let (items, deleted) =
            block_on(file.search_with_expansion(&[0.1, 0.2, 0.3], 3, 1, 0, true, &[])).unwrap();
        assert!(items.is_empty());
        assert!(deleted.is_empty());
    }
}

#[test]
fn test_quantization_rejects_unrepresentable_vectors() {
    let base_schema = schema(3, false, false);
    for (quantization, invalid) in [
        (VectorQuantization::F16, 65_505.0),
        (VectorQuantization::F16, f32::INFINITY),
        (VectorQuantization::BF16, f32::NAN),
        (VectorQuantization::I8, f32::INFINITY),
    ] {
        let mut block = Block::new(&schema(3, false, false));
        push_row(&mut block, false, 0, 100, false, &[invalid, 0.0, 1.0]);
        let mut builder = VectorIndexBuilder::new_with_quantization(
            3,
            "COSINE",
            300.into(),
            1,
            1,
            1,
            false,
            quantization,
        )
        .unwrap();
        assert!(
            builder
                .add_block(&block, 0)
                .unwrap_err()
                .to_string()
                .contains("cannot be represented")
        );
    }
    let mut block = Block::new(&base_schema);
    push_row(&mut block, false, 0, 100, false, &[0.1, 0.2, 0.3]);
    let file = open(build_index(
        &block,
        3,
        false,
        "COSINE",
        VectorQuantization::F16,
    ))
    .unwrap();
    block_on(file.search(&[f32::MAX, 0.2, 0.3], 1, 150, true, &[])).unwrap_err();
    let mut index = VectorIndex::new(1, 1, 1);
    index.files.push(file);
    assert!(
        matches!(
            VectorItemsReader::new(
                base_schema.clone(),
                &base_schema,
                &index,
                &[f32::MAX, 0.2, 0.3],
                1,
                64,
                150,
                None,
                None,
                &ColumnarLevels::new(),
                None,
                VectorDistanceMetric::Cosine,
                false,
            ),
            Err(Error::Other(_))
        ),
        "unrepresentable queries must fall back to the F32 table scan"
    );
}
