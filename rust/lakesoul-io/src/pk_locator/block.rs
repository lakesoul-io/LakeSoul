// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Helpers shared by the exact-re-rank decoded-block cache.
//!
//! Exact re-rank needs the stored f32/f64 vector of candidate rows.  The
//! on-demand block cache (see [`super::VectorBlockSource`]) decodes only a
//! small row block from the source data file and caches it in the LakeSoul
//! S3->SSD `DiskCache`; there is no whole-column payload file anymore.
//!
//! This module contains the small format-free helpers: vector element tags,
//! list flattening, raw row-byte to Arrow array conversion and the exact
//! L2/IP scoring loops.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Float64Array, LargeListArray,
    ListArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, FieldRef};

/// Element width of a stored float-list column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VectorElem {
    F32,
    F64,
}

impl VectorElem {
    fn of_field(field: &FieldRef) -> Option<Self> {
        match field.data_type() {
            DataType::Float32 => Some(VectorElem::F32),
            DataType::Float64 => Some(VectorElem::F64),
            _ => None,
        }
    }

    pub(crate) fn size(self) -> usize {
        match self {
            VectorElem::F32 => 4,
            VectorElem::F64 => 8,
        }
    }
}

/// The element type of a stored float-list column (`List`, `LargeList` or
/// `FixedSizeList` of `Float32`/`Float64`).
pub(crate) fn vector_elem(data_type: &DataType) -> Option<VectorElem> {
    match data_type {
        DataType::FixedSizeList(field, dim) if *dim > 0 => VectorElem::of_field(field),
        DataType::List(field) | DataType::LargeList(field) => VectorElem::of_field(field),
        _ => None,
    }
}

/// The values of one contiguous row run of a stored vector column.
///
/// List columns are only accepted when every row of the run holds exactly the
/// column's vector length and none of the rows is null: the block layout has a
/// fixed row stride, and the fallback row take covers anything else.
pub(crate) fn chunk_values(
    array: &ArrayRef,
    rows: usize,
    dim: usize,
) -> Option<ArrayRef> {
    match array.data_type() {
        DataType::FixedSizeList(_, _) => {
            let list = array.as_any().downcast_ref::<FixedSizeListArray>()?;
            if list.value_length() as usize != dim || list.null_count() != 0 {
                return None;
            }
            let first = list.value_offset(0) as usize;
            let count = rows * dim;
            if first + count > list.values().len() {
                return None;
            }
            Some(list.values().slice(first, count))
        }
        DataType::List(_) => {
            let list = array.as_any().downcast_ref::<ListArray>()?;
            if list.null_count() != 0 {
                return None;
            }
            let offsets = list.value_offsets();
            let first = *offsets.first()? as usize;
            let last = *offsets.get(rows)? as usize;
            if last.checked_sub(first)? != rows * dim {
                return None;
            }
            Some(list.values().slice(first, rows * dim))
        }
        DataType::LargeList(_) => {
            let list = array.as_any().downcast_ref::<LargeListArray>()?;
            if list.null_count() != 0 {
                return None;
            }
            let offsets = list.value_offsets();
            let first = *offsets.first()? as usize;
            let last = *offsets.get(rows)? as usize;
            if last.checked_sub(first)? != rows * dim {
                return None;
            }
            Some(list.values().slice(first, rows * dim))
        }
        _ => None,
    }
}

/// Build an Arrow vector-list array from already-decoded row bytes.
pub(crate) fn take_rows_from_bytes(
    field: &FieldRef,
    dim: usize,
    elem: VectorElem,
    rows: &[Arc<[u8]>],
) -> Option<ArrayRef> {
    let row_bytes = dim * elem.size();
    let values_len = rows.len().checked_mul(dim)?;
    let values: ArrayRef = match elem {
        VectorElem::F32 => {
            let mut flat: Vec<f32> = vec![0.0; values_len];
            let dst = unsafe {
                std::slice::from_raw_parts_mut(
                    flat.as_mut_ptr() as *mut u8,
                    values_len * 4,
                )
            };
            for (position, row) in rows.iter().enumerate() {
                if row.len() != row_bytes {
                    return None;
                }
                dst[position * row_bytes..(position + 1) * row_bytes]
                    .copy_from_slice(row);
            }
            Arc::new(Float32Array::from(flat))
        }
        VectorElem::F64 => {
            let mut flat: Vec<f64> = vec![0.0; values_len];
            let dst = unsafe {
                std::slice::from_raw_parts_mut(
                    flat.as_mut_ptr() as *mut u8,
                    values_len * 8,
                )
            };
            for (position, row) in rows.iter().enumerate() {
                if row.len() != row_bytes {
                    return None;
                }
                dst[position * row_bytes..(position + 1) * row_bytes]
                    .copy_from_slice(row);
            }
            Arc::new(Float64Array::from(flat))
        }
    };
    let count = rows.len();
    match field.data_type() {
        DataType::FixedSizeList(item, size) => Some(Arc::new(FixedSizeListArray::new(
            Arc::clone(item),
            *size,
            values,
            None,
        ))),
        DataType::List(item) => {
            let offsets: Vec<i32> = (0..=count).map(|at| (at * dim) as i32).collect();
            Some(Arc::new(ListArray::new(
                Arc::clone(item),
                OffsetBuffer::new(offsets.into()),
                values,
                None,
            )))
        }
        DataType::LargeList(item) => {
            let offsets: Vec<i64> = (0..=count).map(|at| (at * dim) as i64).collect();
            Some(Arc::new(LargeListArray::new(
                Arc::clone(item),
                OffsetBuffer::new(offsets.into()),
                values,
                None,
            )))
        }
        _ => None,
    }
}

/// Score one decoded row directly from its raw little-endian bytes.
///
/// This is the zero-materialisation path used by single-query exact re-ranking:
/// no per-row `Vec<f32>`, `Arc<[u8]>` or Arrow array is built just to score one
/// candidate.
pub(crate) fn score_row_bytes(
    dim: usize,
    elem: VectorElem,
    row: &[u8],
    query: &[f32],
    ascending: bool,
) -> Option<f32> {
    if query.len() != dim || row.len() != dim.checked_mul(elem.size())? {
        return None;
    }
    let mut lanes = [0.0f32; 8];
    let mut accumulate = |lane: usize, stored: f32, query_value: f32| {
        if ascending {
            let delta = stored - query_value;
            lanes[lane & 7] += delta * delta;
        } else {
            lanes[lane & 7] += stored * query_value;
        }
    };
    match elem {
        VectorElem::F32 => {
            for (lane, (value, &query_value)) in
                row.as_chunks::<4>().0.iter().zip(query).enumerate()
            {
                accumulate(lane, f32::from_le_bytes(*value), query_value);
            }
        }
        VectorElem::F64 => {
            for (lane, (value, &query_value)) in
                row.as_chunks::<8>().0.iter().zip(query).enumerate()
            {
                accumulate(lane, f64::from_le_bytes(*value) as f32, query_value);
            }
        }
    }
    let sum = lanes.iter().sum::<f32>();
    Some(if ascending { sum } else { -sum })
}
