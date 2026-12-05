/*! Validated Arrow arrays and bounded CoordinatorDB row batches shared by IPC and Parquet. */

use std::sync::Arc;

use arrow::array::{ArrayData, ArrayDataBuilder, ArrayRef, make_array};
use arrow::datatypes::{DataType as ArrowType, Field, Fields};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use coordinator_types::{Result, Row, value_bytes};

use crate::schema::{Binding, map_error};

/** One bounded decoded batch and an estimate of the arrays and rows it materialized. */
#[derive(Debug)]
pub struct ArrowBatch {
    pub rows: Vec<Row>,
    pub bytes: usize,
}

pub(crate) fn sanitize_batch(batch: RecordBatch) -> Result<RecordBatch> {
    let arrays = batch
        .columns()
        .iter()
        .map(|array| sanitize_array(array))
        .collect::<Result<Vec<_>>>()?;
    let schema = arrow::datatypes::Schema::new(
        batch
            .schema()
            .fields()
            .iter()
            .map(binary_field)
            .collect::<Fields>(),
    );
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(schema), arrays, &options).map_err(map_error)
}

fn sanitize_array(array: &ArrayRef) -> Result<ArrayRef> {
    let data = sanitize_data(array.to_data())?;
    Ok(make_array(data))
}

fn sanitize_data(data: ArrayData) -> Result<ArrayData> {
    data.validate().map_err(map_error)?;
    data.validate_nulls().map_err(map_error)?;
    let data_type = binary_type(data.data_type());
    let children = data
        .child_data()
        .iter()
        .map(|child| sanitize_data(child.clone()))
        .collect::<Result<Vec<_>>>()?;
    let data = ArrayDataBuilder::from(data)
        .data_type(data_type)
        .child_data(children)
        .build()
        .map_err(map_error)?;
    data.validate_values().map_err(map_error)?;
    Ok(data)
}

fn binary_type(data_type: &ArrowType) -> ArrowType {
    match data_type {
        ArrowType::Utf8 => ArrowType::Binary,
        ArrowType::LargeUtf8 => ArrowType::LargeBinary,
        ArrowType::List(field) => ArrowType::List(binary_field(field)),
        ArrowType::LargeList(field) => ArrowType::LargeList(binary_field(field)),
        ArrowType::Struct(fields) => {
            ArrowType::Struct(fields.iter().map(binary_field).collect::<Fields>())
        }
        ArrowType::Map(field, ordered) => ArrowType::Map(binary_field(field), *ordered),
        ArrowType::Dictionary(keys, values) => {
            ArrowType::Dictionary(keys.clone(), Box::new(binary_type(values)))
        }
        other => other.clone(),
    }
}

fn binary_field(field: &arrow::datatypes::FieldRef) -> arrow::datatypes::FieldRef {
    let field = Field::new(
        field.name(),
        binary_type(field.data_type()),
        field.is_nullable(),
    )
    .with_metadata(field.metadata().clone());
    Arc::new(field)
}

pub(crate) fn decoded_batch(
    binding: &Binding,
    batch: RecordBatch,
    block_size: usize,
    offset: &mut usize,
) -> Result<Option<ArrowBatch>> {
    let remaining = batch.num_rows().saturating_sub(*offset);
    if remaining == 0 {
        return Ok(None);
    }
    let length = remaining.min(block_size);
    let batch = batch.slice(*offset, length);
    *offset += length;
    let array_bytes = batch.get_array_memory_size();
    let rows = binding.rows(&batch)?;
    let row_bytes = rows
        .iter()
        .map(|row| std::mem::size_of::<Row>() + row.iter().map(value_bytes).sum::<usize>())
        .sum::<usize>();
    Ok(Some(ArrowBatch {
        rows,
        bytes: array_bytes.saturating_add(row_bytes),
    }))
}
