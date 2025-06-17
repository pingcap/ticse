// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use tidb_query_datatype::codec::mysql::VectorFloat32Decoder;
use tipb::AnnQueryInfo;

use crate::{
    ia::types::FileSegmentIdent,
    table::{
        columnar::{Block, ColumnBuffer, ColumnarReader, Schema},
        Error, Result,
    },
};

pub const VIRTUAL_DISTANCE_COLUMN_ID: i64 = -2000;

/// A reader wrapper takes vector data column from the inner reader and produce
/// a vector distance column. The distance column will take place of the vector
/// data column.
///
/// This is used when distance projection is enabled and index is not
/// built yet. In such cases TiDB always expect us to return a distance column
/// so that we must calculate one by using this struct.
///
/// # Errors
/// The last column of the schema must be the distance projection column.
/// The inner reader must have a schema that last column matches the vector
/// column in the `AnnQueryInfo`. Otherwise errors will be returned.
pub struct VectorDistanceProjector {
    inner: Box<dyn ColumnarReader>,
    schema: Schema,
    ann_query: Arc<AnnQueryInfo>,
}

impl VectorDistanceProjector {
    /// Checks whether this schema is a valid schema for distance projection to
    /// produce, which is: the last column of the schema must be the virtual
    /// distance column (-2000).
    pub fn validate_schema(schema: &Schema) -> Result<()> {
        let last_col = schema
            .columns
            .last()
            .ok_or_else(|| Error::Other("schema must not be empty for distance proj".into()))?;
        if last_col.get_column_id() != VIRTUAL_DISTANCE_COLUMN_ID {
            return Err(Error::Other(
                format!(
                    "schema last column id must be -2000 for distance proj, but got {}",
                    last_col.get_column_id()
                )
                .into(),
            ));
        }
        Ok(())
    }

    pub fn new(
        inner: Box<dyn ColumnarReader>,
        schema_with_distance: Schema,
        ann_query: Arc<AnnQueryInfo>,
    ) -> Result<Self> {
        // Validate outer schema
        Self::validate_schema(&schema_with_distance)?;
        // Validate inner schema matches what's in the ann_query
        let last_inner_col = inner.schema().columns.last().ok_or_else(|| {
            Error::Other("inner schema must not be empty for distance proj".into())
        })?;
        if last_inner_col.get_column_id() != ann_query.get_column().get_column_id() {
            return Err(Error::Other(
                format!(
                    "inner schema last column id {} does not match ann_query which is {}",
                    last_inner_col.get_column_id(),
                    ann_query.get_column().get_column_id()
                )
                .into(),
            ));
        }
        Ok(Self {
            inner,
            schema: schema_with_distance,
            ann_query,
        })
    }
}

#[async_trait]
impl ColumnarReader for VectorDistanceProjector {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    async fn seek(&mut self, handle: &[u8]) -> crate::table::Result<()> {
        self.inner.seek(handle).await
    }

    // VectorDistanceReader performs a read by delegating to its inner reader and
    // transforms the vector column into a distance column in place.
    //
    // Read flow:
    // VectorDistanceReader::read
    //     -> inner.read (fetch vector data)
    //     -> transform vector -> compute distance
    //     -> replace vector column with distance column
    async fn read(&mut self, block: &mut Block, limit: usize) -> crate::table::Result<usize> {
        // Perform a quick check for the block schema
        if block
            .columns
            .last()
            .map_or(true, |c| c.col_id != VIRTUAL_DISTANCE_COLUMN_ID as i32)
        {
            return Err(Error::Other(
                "block schema does not match VectorDistanceProjector schema".into(),
            ));
        }

        let mut inner_block = Block::new(self.inner.schema());
        let vec_col_index = inner_block.columns.len() - 1;
        let total_read_row = self.inner.read(&mut inner_block, limit).await?;
        block.handles = inner_block.handles;
        block.versions = inner_block.versions;
        block.columns = inner_block.columns;

        let mut dis_col = ColumnBuffer::new_from_col_info(self.schema().columns.last().unwrap());

        // prepare the ref vector
        let mut ref_vec_bytes = self.ann_query.get_ref_vec_f32();
        let ref_vec = ref_vec_bytes
            .read_vector_float32_ref()
            .map_err(|e| Error::Other(format!("invalid ann_query_info ref_vec: {}", e)))?;
        let ref_vec = ref_vec
            .to_aligned_ref()
            .map_err(|e| Error::Other(format!("invalid ann_query_info ref_vec: {}", e)))?;
        let vec_col = &block.columns[vec_col_index];

        // compute the distance between vector and ref_vector
        for row in 0..total_read_row {
            if vec_col.is_nullable() && vec_col.is_null(row) {
                dis_col.push_null();
                continue;
            }

            let mut data = vec_col.get_value(row).unwrap();
            let data_vec = data
                .read_vector_float32_ref()
                .map_err(|e| Error::Other(format!("invalid data vec: {}", e)))?;
            let data_vec = data_vec
                .to_aligned_ref()
                .map_err(|e| Error::Other(format!("invalid data vec: {}", e)))?;

            let distance: f64 = match self.ann_query.get_distance_metric() {
                tipb::VectorDistanceMetric::Cosine => data_vec
                    .cosine_distance(ref_vec)
                    .map_err(|e| Error::Other(format!("{}", e)))?,
                tipb::VectorDistanceMetric::L1 => data_vec
                    .l1_distance(ref_vec)
                    .map_err(|e| Error::Other(format!("{}", e)))?,
                tipb::VectorDistanceMetric::L2 => data_vec
                    .l2_distance(ref_vec)
                    .map_err(|e| Error::Other(format!("{}", e)))?,
                tipb::VectorDistanceMetric::InnerProduct => data_vec
                    .inner_product(ref_vec)
                    .map_err(|e| Error::Other(format!("{}", e)))?,
                _ => {
                    return Err(Error::Other("Unsupported vector distance metric".into()));
                }
            };

            dis_col.push_value(&distance.to_le_bytes());
        }

        // remove the last column and append the distance column
        block.columns.pop();
        block.columns.push(dis_col);

        Ok(total_read_row)
    }

    fn get_remote_segments(&self) -> crate::table::Result<(Vec<FileSegmentIdent>, usize)> {
        self.inner.get_remote_segments()
    }
}
