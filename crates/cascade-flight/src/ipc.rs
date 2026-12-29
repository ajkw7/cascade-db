//! Arrow IPC framing helpers for FlightInfo schemas and DoGet FlightData streams.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericListArray, GenericListViewArray, MapArray,
    OffsetSizeTrait, StructArray, UInt64Array, UnionArray,
};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::take;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ipc::convert::try_fb_to_schema;
use arrow::ipc::reader::{StreamReader, read_dictionary, read_record_batch};
use arrow::ipc::writer::{
    DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, StreamWriter,
};
use arrow::ipc::{MessageHeader, root_as_message};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use bytes::Bytes;
use cascade_core::{CascadeError, Result};
use prost::Message;

use crate::proto::flight::FlightData;

/// Batches are split so that no message is larger. gRPC clients refuse messages of more than 4 MiB
/// unless told otherwise. Only a single row that is larger still gives a larger message.
pub const MAX_MESSAGE_BYTES: usize = 3 * 1024 * 1024;

/// Encodes an Arrow `Schema` as encapsulated Arrow IPC stream bytes (for `FlightInfo.schema`,
/// `SchemaResult.schema`, `ActionCreatePreparedStatementResult.dataset_schema`, and
/// `CommandGetTables.include_schema`).
pub fn encode_schema_ipc(schema: &Schema) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, schema)?;
    writer.finish()?;
    Ok(buf)
}

/// Decodes encapsulated Arrow IPC schema bytes produced by `encode_schema_ipc`.
pub fn decode_schema_ipc(bytes: &[u8]) -> Result<SchemaRef> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    Ok(reader.schema())
}

/// Encodes a schema and its `RecordBatch`es into Arrow Flight `FlightData` frames:
/// a schema frame followed by dictionary (if any) and record batch frames. Splits batches that would
/// give frames of more than `MAX_MESSAGE_BYTES`.
pub fn encode_batches_to_flight_data(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<FlightData>> {
    let options = IpcWriteOptions::default();
    let generator = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let mut write_ctx = IpcWriteContext::default();
    let mut frames = Vec::with_capacity(batches.len().saturating_add(1));

    let schema_msg = generator.schema_to_bytes_with_dictionary_tracker(
        schema.as_ref(),
        &mut dict_tracker,
        &options,
    );
    frames.push(FlightData {
        flight_descriptor: None,
        data_header: schema_msg.ipc_message,
        app_metadata: Vec::new(),
        data_body: Vec::new(),
    });

    let has_dictionaries = !dict_tracker.dict_id().is_empty();
    let mut encode = |batch: &RecordBatch, tracker: &mut DictionaryTracker| {
        let (dicts, encoded_batch) = generator.encode(batch, tracker, &options, &mut write_ctx)?;
        let messages = dicts.into_iter().chain([encoded_batch]);
        let frames: Vec<FlightData> = messages
            .map(|message| FlightData {
                flight_descriptor: None,
                data_header: message.ipc_message,
                app_metadata: Vec::new(),
                data_body: message.arrow_data,
            })
            .collect();
        Result::Ok(frames)
    };
    for batch in batches {
        // The next part of the batch is the last one here.
        let mut parts = vec![Part::Whole(batch.clone())];
        while let Some(part) = parts.pop() {
            let (part, is_compact) = match part {
                Part::Whole(part) => (part, false),
                Part::Slice(part) => (compact_batch(&part)?, true),
            };
            let encoded = if has_dictionaries {
                // The real tracker must only see what is sent.
                let mut tracker = DictionaryTracker::new(false);
                generator.schema_to_bytes_with_dictionary_tracker(
                    schema.as_ref(),
                    &mut tracker,
                    &options,
                );
                encode(&part, &mut tracker)?
            } else {
                encode(&part, &mut dict_tracker)?
            };
            let largest = encoded.iter().map(Message::encoded_len).max().unwrap_or(0);
            let rows = part.num_rows();
            if largest <= MAX_MESSAGE_BYTES || (is_compact && rows <= 1) {
                if has_dictionaries {
                    // Leaves out dictionaries that the client already has.
                    drop(encoded);
                    frames.extend(encode(&part, &mut dict_tracker)?);
                } else {
                    frames.extend(encoded);
                }
                continue;
            }
            if !is_compact {
                let compact = compact_batch(&part)?;
                let mut columns = part.columns().iter().zip(compact.columns());
                if rows <= 1 || columns.any(|(a, b)| !Arc::ptr_eq(a, b)) {
                    parts.push(Part::Slice(part));
                    continue;
                }
            }
            let count = largest.div_ceil(MAX_MESSAGE_BYTES).min(rows);
            let rows_per_part = rows.div_ceil(count);
            for start in (0..rows).step_by(rows_per_part).rev() {
                let len = rows_per_part.min(rows - start);
                parts.push(Part::Slice(part.slice(start, len)));
            }
        }
    }
    Ok(frames)
}

enum Part {
    Whole(RecordBatch),
    /// May refer to more data than its rows need.
    Slice(RecordBatch),
}

/// Drops what the rows of `batch` do not refer to, where the IPC encoder would write it.
fn compact_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let columns = batch.columns().iter().map(compact).collect::<Result<_>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &options,
    )?)
}

/// The encoder already cuts off plain columns, but writes all values of a dictionary, all buffers
/// of a view and all children of a union.
fn compact(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Dictionary(_, _) => {
            let used = garbage_collect_any_dictionary(array.as_any_dictionary())?;
            let used = used.as_any_dictionary();
            used.with_values(compact(used.values())?)
        }
        DataType::Utf8View => Arc::new(array.as_string_view().gc()),
        DataType::BinaryView => Arc::new(array.as_binary_view().gc()),
        DataType::Union(_, _) => {
            let rows = UInt64Array::from_iter_values(0..array.len() as u64);
            let used = take(array.as_ref(), &rows, None)?;
            let (fields, type_ids, offsets, children) = used.as_union().clone().into_parts();
            let children = children.iter().map(compact).collect::<Result<_>>()?;
            Arc::new(UnionArray::try_new(fields, type_ids, offsets, children)?)
        }
        DataType::Struct(fields) => {
            let structs = array.as_struct();
            Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                structs
                    .columns()
                    .iter()
                    .map(compact)
                    .collect::<Result<_>>()?,
                structs.nulls().cloned(),
                structs.len(),
            )?)
        }
        DataType::List(_) => compact_list::<i32>(array)?,
        DataType::LargeList(_) => compact_list::<i64>(array)?,
        DataType::ListView(_) => compact_list_view::<i32>(array)?,
        DataType::LargeListView(_) => compact_list_view::<i64>(array)?,
        DataType::Map(field, ordered) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let (offsets, entries) = compact_items(map.offsets(), &entries)?;
            Arc::new(MapArray::try_new(
                field.clone(),
                offsets,
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *ordered,
            )?)
        }
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list();
            Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                *size,
                compact(list.values())?,
                list.nulls().cloned(),
                list.len(),
            )?)
        }
        _ => array.clone(),
    })
}

/// The part of `items` that `offsets` refer to, and the offsets into it.
fn compact_items<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    items: &ArrayRef,
) -> Result<(OffsetBuffer<O>, ArrayRef)> {
    let (first, last) = (offsets[0], offsets[offsets.len() - 1]);
    let items = compact(&items.slice(first.as_usize(), (last - first).as_usize()))?;
    let offsets = offsets.iter().map(|offset| *offset - first).collect();
    Ok((OffsetBuffer::new(offsets), items))
}

fn compact_list<O: OffsetSizeTrait>(array: &ArrayRef) -> Result<ArrayRef> {
    let (field, offsets, items, nulls) = array.as_list::<O>().clone().into_parts();
    let (offsets, items) = compact_items(&offsets, &items)?;
    Ok(Arc::new(GenericListArray::try_new(
        field, offsets, items, nulls,
    )?))
}

fn compact_list_view<O: OffsetSizeTrait>(array: &ArrayRef) -> Result<ArrayRef> {
    let (field, offsets, sizes, items, nulls) = array.as_list_view::<O>().clone().into_parts();
    let ranges = offsets.iter().zip(sizes.iter());
    let used = ranges.flat_map(|(at, size)| at.as_usize() as u64..(*at + *size).as_usize() as u64);
    let items = take(items.as_ref(), &UInt64Array::from_iter_values(used), None)?;
    let ends = sizes.iter().scan(O::zero(), |end, size| {
        let start = *end;
        *end += *size;
        Some(start)
    });
    Ok(Arc::new(GenericListViewArray::try_new(
        field,
        ends.collect::<ScalarBuffer<O>>(),
        sizes.clone(),
        compact(&items)?,
        nulls,
    )?))
}

/// Decodes a sequence of `FlightData` frames from a `DoGet` stream into `(SchemaRef, Vec<RecordBatch>)`.
pub fn decode_flight_data_stream(frames: &[FlightData]) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let first = frames.first().ok_or_else(|| {
        CascadeError::QueryExec("Flight DoGet stream contained no schema frame".to_string())
    })?;
    let schema_msg = root_as_message(&first.data_header).map_err(|e| {
        CascadeError::QueryExec(format!("invalid FlightData schema flatbuffer: {e}"))
    })?;
    let fb_schema = schema_msg.header_as_schema().ok_or_else(|| {
        CascadeError::QueryExec("first FlightData frame was not an Arrow Schema".to_string())
    })?;
    let schema = Arc::new(try_fb_to_schema(fb_schema)?);

    let mut dictionaries: HashMap<i64, ArrayRef> = HashMap::new();
    let mut batches = Vec::new();
    for frame in &frames[1..] {
        let message = root_as_message(&frame.data_header).map_err(|e| {
            CascadeError::QueryExec(format!("invalid FlightData message flatbuffer: {e}"))
        })?;
        let version = message.version();
        let body = Buffer::from(Bytes::copy_from_slice(&frame.data_body));
        match message.header_type() {
            MessageHeader::DictionaryBatch => {
                let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                    CascadeError::QueryExec("missing dictionary batch header".to_string())
                })?;
                read_dictionary(&body, dict, &schema, &mut dictionaries, &version)?;
            }
            MessageHeader::RecordBatch => {
                let batch_hdr = message.header_as_record_batch().ok_or_else(|| {
                    CascadeError::QueryExec("missing record batch header".to_string())
                })?;
                let batch = read_record_batch(
                    &body,
                    batch_hdr,
                    schema.clone(),
                    &dictionaries,
                    None,
                    &version,
                )?;
                batches.push(batch);
            }
            other => {
                return Err(CascadeError::QueryExec(format!(
                    "unexpected FlightData IPC message header: {other:?}"
                )));
            }
        }
    }
    Ok((schema, batches))
}
