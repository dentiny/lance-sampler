use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader};
use std::ops::Range;
use std::sync::Arc;

pub fn rows(range: Range<i32>) -> impl RecordBatchReader + Send {
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int32Array::from_iter_values(range)) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let schema = batch.schema();
    RecordBatchIterator::new([Ok(batch)], schema)
}
