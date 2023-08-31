use tidb_query_common::Result;
use tidb_query_datatype::codec::batch::LazyBatchColumnVec;
use crate::interface::BatchExecuteResult;

pub struct ColumnarScanner {
    // The batch size of each scan.
    batch_size: usize,
    // The current scan position.
    cursor: usize,

    snap_access: kvengine::table::columnar::columnar::UnionIterator,
}

impl ColumnarScanner {
    pub fn new(snap_access: kvengine::SnapAccess, handle_col_ids: Vec<i32>, column_ids: Vec<i32>) -> Self {
        todo!()
    }

    pub async fn scan(&mut self, scan_rows: usize) -> (LazyBatchColumnVec, Result<bool>) {
        todo!()
    }
}
