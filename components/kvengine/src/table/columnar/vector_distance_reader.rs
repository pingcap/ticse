// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use tidb_query_datatype::codec::mysql::VectorFloat32Ref;
use tipb::AnnQueryInfo;

use crate::{
    ia::types::FileSegmentIdent,
    table::{
        self,
        columnar::{columnar::Schema, Block, ColumnBuffer, ColumnarReader},
    },
};

/// A reader wrapper takes vector data column from the inner reader to calculate
/// a vector distance column. The distance column will take place of the vector
/// data column.
///
/// This struct is used when distance projection is enabled and index is not
/// built yet. In such cases TiDB always expect us to return a distance column
/// so that we must calculate one by using this struct.
///
/// # Errors
/// The last column of the schema must be the distance projection column.
/// Otherwise errors will be produced.
pub struct VectorDistanceReader {
    inner: Box<dyn ColumnarReader>,
    schema: Schema,
    ann_query: Arc<AnnQueryInfo>,
}

impl VectorDistanceReader {
    pub fn new(
        inner: Box<dyn ColumnarReader>,
        schema: Schema,
        ann_query: Arc<AnnQueryInfo>,
    ) -> Self {
        assert!(
            schema.columns.last().unwrap().get_column_id() == -2000,
            "The last column id of schema is not -2000, please check the input schema"
        );
        assert!(
            inner.schema().columns.last().unwrap().get_column_id()
                == ann_query.get_column().get_column_id(),
            "The last column id of inner.schema(ColumnarReader) is not vector id, please check the inner schema"
        );
        Self {
            inner,
            schema,
            ann_query,
        }
    }
}

#[async_trait]
impl ColumnarReader for VectorDistanceReader {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    async fn seek(&mut self, handle: &[u8]) -> crate::table::Result<()> {
        self.inner.seek(handle).await
    }

    // VectorDistanceReader performs a read by delegating to its inner reader,
    // which reads the original vector data. It then transforms the vector column
    // into a distance column in place.
    //
    // Read flow:
    // VectorDistanceReader::read
    //     -> inner.read (fetch vector data)
    //     -> transform vector -> compute distance
    //     -> replace vector column with distance column
    async fn read(&mut self, block: &mut Block, limit: usize) -> crate::table::Result<usize> {
        // The structure of block is same as self.schema, before filling
        // the block, we need to read a block which created by self.inner.schema
        // to read vector data and do a transform.
        if block.columns.last().map_or(true, |c| c.col_id != -2000) {
            return Err(table::Error::Other(
                "The last column id of block is not -2000, please check the creation of VectorDistanceReader".into(),
            ));
        }
        let mut vec_block = Block::new(self.inner.schema());
        let total_read_row = self.inner.read(&mut vec_block, limit).await?;
        block.handles = vec_block.handles;
        block.versions = vec_block.versions;
        block.columns = vec_block.columns;

        let mut dis_column = ColumnBuffer::new_from_col_info(self.schema().columns.last().unwrap());

        let vec_col_index = block.columns.len() - 1;

        // prepare the ref vector
        let ref_bytes: &[u8] = self.ann_query.get_ref_vec_f32();
        // Check memory alignment
        if ref_bytes.len() % 4 != 0 {
            return Err(table::Error::Other(
                "ref_vec_f32 must be a multiple of 4".into(),
            ));
        }
        let align = std::mem::align_of::<f32>();
        let ptr = ref_bytes.as_ptr();
        if ptr.align_offset(align) != 0 {
            return Err(table::Error::Other(
                "ref_vec_f32 is not aligned for f32".into(),
            ));
        }

        let ref_floats: &[f32] = unsafe {
            std::slice::from_raw_parts(ref_bytes.as_ptr() as *const f32, ref_bytes.len() / 4)
        };
        let ref_vec = VectorFloat32Ref::from_f32(ref_floats);

        let vec_col = &block.columns[vec_col_index];

        // compute the distance between vector and ref_vector
        for row in 0..total_read_row {
            if vec_col.is_null(row) {
                dis_column.push_null();
                continue;
            }

            // get vector data and parse to VectorFloat32Ref
            let data = vec_col.get_value(row).unwrap();
            let vec_data = &data[4..];
            // Check memory alignment
            if vec_data.len() % 4 != 0 {
                return Err(table::Error::Other(
                    "vec_data must be a multiple of 4".into(),
                ));
            }
            let align = std::mem::align_of::<f32>();
            let ptr = vec_data.as_ptr();
            if ptr.align_offset(align) != 0 {
                return Err(table::Error::Other(
                    "vec_data is not aligned for f32".into(),
                ));
            }
            let vec_floats: &[f32] = unsafe {
                std::slice::from_raw_parts(vec_data.as_ptr() as *const f32, vec_data.len() / 4)
            };
            let vec = VectorFloat32Ref::from_f32(vec_floats);

            let distance: f64 = match self.ann_query.get_distance_metric() {
                tipb::VectorDistanceMetric::Cosine => vec
                    .cosine_distance(ref_vec)
                    .map_err(|e| table::Error::Other(format!("cosine_distance failed: {}", e)))?,
                tipb::VectorDistanceMetric::L1 => vec
                    .l1_distance(ref_vec)
                    .map_err(|e| table::Error::Other(format!("l1_distance failed: {}", e)))?,
                tipb::VectorDistanceMetric::L2 => vec
                    .l2_distance(ref_vec)
                    .map_err(|e| table::Error::Other(format!("l2_distance failed: {}", e)))?,
                tipb::VectorDistanceMetric::InnerProduct => vec
                    .inner_product(ref_vec)
                    .map_err(|e| table::Error::Other(format!("inner_product failed: {}", e)))?,
                _ => {
                    return Err(table::Error::Other(
                        "Unsupported vector distance metric".into(),
                    ));
                }
            };

            dis_column.push_value(&distance.to_le_bytes());
        }

        // remove the last column and append the distance column
        block.columns.pop();
        block.columns.push(dis_column);

        Ok(total_read_row)
    }

    fn get_remote_segments(&self) -> crate::table::Result<(Vec<FileSegmentIdent>, usize)> {
        self.inner.get_remote_segments()
    }
}
