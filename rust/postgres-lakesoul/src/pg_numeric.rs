// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL `numeric_send` encoding for DECIMAL results.
//!
//! The upstream result encoder turns every Arrow `Decimal128` into a
//! `rust_decimal::Decimal` and lets it write the PostgreSQL binary `numeric`
//! payload. That works for nonzero values, but `rust_decimal` serializes zero
//! with display scale `0` no matter which scale the value carries:
//!
//! ```text
//! if self.is_zero() {
//!     return PostgresDecimal { neg: false, weight: 0, scale: 0, digits: vec![] };
//! }
//! ```
//!
//! PostgreSQL keeps the column's display scale (`dscale`) even when the digit
//! array is empty, so `CAST('0' AS DECIMAL(10,2))` is `00 00 00 00 00 00 00 02`
//! (no digits, weight 0, positive, `dscale` 2) and a client decodes scale `2`,
//! not `0`. The response stream rewrite below re-encodes those zero cells from
//! `(mantissa, scale)` in this crate; nonzero payloads are left byte-identical
//! to the upstream encoder, which already preserves their scale.
//!
//! `Decimal128` values are re-encoded here. A `Decimal256` result (precision
//! above 38) is encoded by `arrow-pg` from the Arrow value itself, so it is
//! left untouched; a scale PostgreSQL cannot put in the 14-bit `dscale` field
//! is still rejected.

use bytes::BufMut;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_postgres::pgwire::api::Type;
use datafusion_postgres::pgwire::api::results::{FieldFormat, QueryResponse, Response};
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::data::DataRow;
use futures::StreamExt;

/// PostgreSQL's `NUMERIC_DSCALE_MASK`: the display scale lives in the low
/// 14 bits of the fourth header field.
const NUMERIC_DSCALE_MASK: u32 = 0x3FFF;
/// `NUMERIC_POS` from `numeric.c`.
const NUMERIC_POS: u16 = 0x0000;
/// `NUMERIC_NEG` from `numeric.c`.
const NUMERIC_NEG: u16 = 0x4000;
/// Header size of `numeric_send`: `ndigits`, `weight`, `sign`, `dscale`.
const NUMERIC_HEADER_LEN: usize = 8;

/// Why a DECIMAL value cannot be represented on the PostgreSQL wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumericEncodeError {
    /// The display scale does not fit in PostgreSQL's 14-bit `dscale`.
    ScaleOutOfRange(u32),
    /// The mantissa and scale need more than the digit range this encoder
    /// (and PostgreSQL's `numeric`) can represent.
    OutOfRange,
}

impl NumericEncodeError {
    /// Maps the failure to the SQLSTATE PostgreSQL reports for it.
    fn into_pgwire(self) -> PgWireError {
        let (code, message) = match self {
            Self::ScaleOutOfRange(scale) => (
                "22003",
                format!(
                    "numeric display scale {scale} exceeds PostgreSQL's limit of {NUMERIC_DSCALE_MASK}"
                ),
            ),
            Self::OutOfRange => (
                "22003",
                "decimal value exceeds the digit range PostgreSQL numeric can represent"
                    .to_string(),
            ),
        };
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_string(),
            code.to_string(),
            message,
        )))
    }
}

/// Encodes a `Decimal128` value as a PostgreSQL binary `numeric` payload,
/// following `numeric_send`: `ndigits`, `weight`, `sign`, `dscale`, then
/// base-10000 groups, most significant first.
///
/// This mirrors the canonical grouping `rust_decimal` uses for nonzero values,
/// so re-encoding such a value reproduces its bytes; the difference is that a
/// zero keeps the requested display scale instead of collapsing to zero.
pub(crate) fn encode_numeric(
    mantissa: i128,
    scale: u32,
) -> Result<Vec<u8>, NumericEncodeError> {
    if scale > NUMERIC_DSCALE_MASK {
        return Err(NumericEncodeError::ScaleOutOfRange(scale));
    }

    let negative = mantissa < 0;
    let magnitude = mantissa.unsigned_abs();

    // PostgreSQL stores zero with no groups but keeps `dscale`; the scale is
    // exactly what the upstream encoder drops.
    if magnitude == 0 {
        let mut payload = Vec::with_capacity(NUMERIC_HEADER_LEN);
        push_header(&mut payload, 0, 0, NUMERIC_POS, scale as u16);
        return Ok(payload);
    }

    // Group from the decimal point: the fractional part is padded to a whole
    // number of base-10000 groups, then the digits are split from the right.
    let fractional_groups = scale.div_ceil(4);
    let pad = fractional_groups * 4 - scale;
    let scaled = magnitude
        .checked_mul(10u128.pow(pad))
        .ok_or(NumericEncodeError::OutOfRange)?;

    let mut groups = Vec::new();
    let mut rest = scaled;
    while rest > 0 {
        groups.push((rest % 10000) as u16);
        rest /= 10000;
    }
    groups.reverse();

    let weight = groups.len() as i32 - fractional_groups as i32 - 1;
    let weight = i16::try_from(weight).map_err(|_| NumericEncodeError::OutOfRange)?;

    // A value with an integer part stores no trailing all-zero fractional
    // groups (rust_decimal canonicalizes the same way). A pure fraction keeps
    // every group: the leading zero groups carry the weight and the scale.
    let mut ndigits = groups.len();
    if weight >= 0 {
        let first_fractional = (weight as usize) + 1;
        while ndigits > first_fractional && groups[ndigits - 1] == 0 {
            ndigits -= 1;
        }
    }

    let ndigits_u16 =
        u16::try_from(ndigits).map_err(|_| NumericEncodeError::OutOfRange)?;
    let mut payload = Vec::with_capacity(NUMERIC_HEADER_LEN + ndigits * 2);
    push_header(
        &mut payload,
        ndigits_u16,
        weight,
        if negative { NUMERIC_NEG } else { NUMERIC_POS },
        scale as u16,
    );
    for group in &groups[..ndigits] {
        payload.extend_from_slice(&group.to_be_bytes());
    }
    Ok(payload)
}

fn push_header(payload: &mut Vec<u8>, ndigits: u16, weight: i16, sign: u16, dscale: u16) {
    payload.extend_from_slice(&ndigits.to_be_bytes());
    payload.extend_from_slice(&weight.to_be_bytes());
    payload.extend_from_slice(&sign.to_be_bytes());
    payload.extend_from_slice(&dscale.to_be_bytes());
}

/// Binary DECIMAL column configuration, in output order.
#[derive(Debug, Clone, Copy)]
struct NumericColumn {
    scale: u32,
    /// True for DataFusion's unconstrained `numeric` (`Decimal128(38, 10)` with
    /// no `pg.typmod`): PostgreSQL keeps each value's own dscale, which Arrow's
    /// fixed column scale cannot carry, so the rewrite renders the minimal
    /// scale (trailing fractional zeros removed).
    trim: bool,
}

/// The configuration of each DECIMAL result column, in output order. `None`
/// marks a column that is not a `Decimal128`.
///
/// The rewrite only touches columns the response encodes in binary; the scale
/// is needed before that filter. `Decimal256` is left to the upstream encoder,
/// which now emits the exact Arrow value with its scale.
fn decimal_scale_columns(fields: &[Field]) -> PgWireResult<Vec<Option<NumericColumn>>> {
    fields
        .iter()
        .map(|field| match field.data_type() {
            DataType::Decimal128(precision, scale) => {
                if *scale < 0 {
                    return Err(unsupported_decimal_error(format!(
                        "negative DECIMAL scale {scale} is not supported"
                    )));
                }
                let trim = *precision == 38
                    && *scale == 10
                    && crate::pg_types::pg_typmod(field).is_none();
                Ok(Some(NumericColumn {
                    scale: *scale as u32,
                    trim,
                }))
            }
            // Decimal256 is encoded directly by arrow-pg, which preserves
            // the declared scale; the local rewrite only fixes Decimal128
            // zero values whose scale the upstream rust_decimal path drops.
            DataType::Decimal256(_, _) => Ok(None),
            _ => Ok(None),
        })
        .collect()
}

fn unsupported_decimal_error(message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "0A000".to_string(),
        message,
    )))
}

/// Rewrites the DECIMAL binary cells of a query response so zero values keep
/// their column scale.
///
/// `arrow_types` is the result schema of the statement's logical plan: it is
/// where the scale lives, because the encoded row only carries the value.
/// A response whose column count does not match the plan (a hook answering
/// with its own columns) is returned untouched, and so is every non-`Query`
/// response.
pub(crate) fn rewrite_decimal_scale(
    response: Response,
    fields: &[Field],
) -> PgWireResult<Response> {
    let Response::Query(query) = response else {
        return Ok(response);
    };
    if query.row_schema.len() != fields.len() {
        return Ok(Response::Query(query));
    }

    let scales = decimal_scale_columns(fields)?;
    let columns: Vec<Option<NumericColumn>> = query
        .row_schema
        .iter()
        .zip(scales)
        .map(|(field, scale)| match scale {
            Some(scale) if field.format() == FieldFormat::Binary => Some(scale),
            _ => None,
        })
        .collect();
    if columns.iter().all(Option::is_none) {
        return Ok(Response::Query(query));
    }

    let QueryResponse {
        command_tag,
        row_schema,
        data_rows,
        ..
    } = query;
    let mut rewritten = QueryResponse::new(
        row_schema,
        Box::pin(
            data_rows.map(move |row| row.and_then(|row| rewrite_row(row, &columns))),
        ),
    );
    rewritten.command_tag = command_tag;
    Ok(Response::Query(rewritten))
}

/// Rewrites the zero DECIMAL cells of one row, and trims unconstrained numeric
/// cells to their minimal scale, leaving every other byte alone.
fn rewrite_row(
    mut row: DataRow,
    columns: &[Option<NumericColumn>],
) -> PgWireResult<DataRow> {
    if columns.iter().all(Option::is_none) || row.field_count as usize != columns.len() {
        return Ok(row);
    }

    let mut out = bytes::BytesMut::with_capacity(row.data.len());
    let mut offset = 0usize;
    for column in columns {
        let length = cell_length(&row.data, offset)?;
        let header = &row.data[offset..offset + 4];
        offset += 4;
        let Some(length) = length else {
            out.put_slice(header);
            continue;
        };
        let cell = &row.data[offset..offset + length];
        offset += length;
        let Some(column) = column else {
            out.put_i32(length as i32);
            out.put_slice(cell);
            continue;
        };
        let replacement = if column.trim {
            trim_numeric_payload(cell)
        } else if is_zero_numeric(cell) {
            Some(encode_numeric(0, column.scale).map_err(|e| e.into_pgwire())?)
        } else {
            None
        };
        match replacement {
            Some(payload) => {
                out.put_i32(i32::try_from(payload.len()).map_err(|_| malformed_row())?);
                out.put_slice(&payload);
            }
            None => {
                out.put_i32(length as i32);
                out.put_slice(cell);
            }
        }
    }
    if offset != row.data.len() {
        return Err(malformed_row());
    }
    row.data = out;
    Ok(row)
}

/// Decodes a binary `numeric` payload, removes trailing fractional zeros and
/// re-encodes it at the minimal display scale. Returns `None` when the payload
/// is malformed or already minimal.
fn trim_numeric_payload(cell: &[u8]) -> Option<Vec<u8>> {
    if cell.len() < NUMERIC_HEADER_LEN {
        return None;
    }
    let ndigits = u16::from_be_bytes([cell[0], cell[1]]) as usize;
    let weight = i16::from_be_bytes([cell[2], cell[3]]) as i32;
    let sign = u16::from_be_bytes([cell[4], cell[5]]);
    let dscale = u16::from_be_bytes([cell[6], cell[7]]) as usize;
    if !matches!(sign, NUMERIC_POS | NUMERIC_NEG)
        || cell.len() != NUMERIC_HEADER_LEN + ndigits * 2
    {
        return None;
    }
    let mut digits = String::with_capacity(ndigits * 4);
    for index in 0..ndigits {
        let offset = NUMERIC_HEADER_LEN + index * 2;
        let group = u16::from_be_bytes([cell[offset], cell[offset + 1]]);
        digits.push_str(&format!("{group:04}"));
    }
    let integer_len = (weight + 1) * 4;
    let (integer, fraction) = if integer_len <= 0 {
        (
            "0".to_string(),
            format!("{}{}", "0".repeat((-integer_len) as usize), digits),
        )
    } else if integer_len >= digits.len() as i32 {
        (
            format!(
                "{}{}",
                digits,
                "0".repeat((integer_len as usize) - digits.len())
            ),
            String::new(),
        )
    } else {
        let split = integer_len as usize;
        (digits[..split].to_string(), digits[split..].to_string())
    };
    let mut fraction = fraction;
    if fraction.len() > dscale {
        fraction.truncate(dscale);
    }
    while fraction.len() < dscale {
        fraction.push('0');
    }
    let trimmed = fraction.trim_end_matches('0');
    if trimmed.len() == fraction.len() {
        return None;
    }
    let mantissa_text = {
        let integer = integer.trim_start_matches('0');
        let mut text = String::with_capacity(integer.len() + trimmed.len());
        text.push_str(if integer.is_empty() { "0" } else { integer });
        text.push_str(trimmed);
        text
    };
    let magnitude = mantissa_text.parse::<i128>().ok()?;
    let mantissa = if sign == NUMERIC_NEG && magnitude != 0 {
        -magnitude
    } else {
        magnitude
    };
    encode_numeric(mantissa, trimmed.len() as u32).ok()
}

/// Rewrites text-encoded NUMERIC cells whose column has DataFusion's
/// unconstrained numeric scale (`Decimal(38, 10)`) to the minimal display
/// scale, matching PostgreSQL for `1::numeric` (`1`) and `1.5::numeric`
/// (`1.5`). A declared `numeric(38, 10)` cannot be told apart in the simple
/// protocol, where only the wire type is available; its cells keep the column
/// scale only when they do not carry ten fractional digits.
pub(crate) fn rewrite_numeric_text(response: Response) -> PgWireResult<Response> {
    let Response::Query(query) = response else {
        return Ok(response);
    };
    let columns: Vec<bool> = query
        .row_schema
        .iter()
        .map(|field| {
            field.format() == FieldFormat::Text && *field.datatype() == Type::NUMERIC
        })
        .collect();
    if columns.iter().all(|keep| !*keep) {
        return Ok(Response::Query(query));
    }
    let QueryResponse {
        command_tag,
        row_schema,
        data_rows,
        ..
    } = query;
    let mut rewritten = QueryResponse::new(
        row_schema,
        Box::pin(
            data_rows.map(move |row| row.and_then(|row| rewrite_text_row(row, &columns))),
        ),
    );
    rewritten.command_tag = command_tag;
    Ok(Response::Query(rewritten))
}

fn rewrite_text_row(mut row: DataRow, columns: &[bool]) -> PgWireResult<DataRow> {
    if !columns.iter().any(|keep| *keep) || row.field_count as usize != columns.len() {
        return Ok(row);
    }
    let mut out = bytes::BytesMut::with_capacity(row.data.len());
    let mut offset = 0usize;
    for keep in columns {
        let length = cell_length(&row.data, offset)?;
        let header = &row.data[offset..offset + 4];
        offset += 4;
        let Some(length) = length else {
            out.put_slice(header);
            continue;
        };
        let cell = &row.data[offset..offset + length];
        offset += length;
        let replacement = if *keep {
            trim_numeric_text_cell(cell)
        } else {
            None
        };
        match replacement {
            Some(replacement) => {
                out.put_i32(
                    i32::try_from(replacement.len()).map_err(|_| malformed_row())?,
                );
                out.put_slice(&replacement);
            }
            None => {
                out.put_i32(length as i32);
                out.put_slice(cell);
            }
        }
    }
    if offset != row.data.len() {
        return Err(malformed_row());
    }
    row.data = out;
    Ok(row)
}

fn trim_numeric_text_cell(cell: &[u8]) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(cell).ok()?;
    let (integer, fraction) = text.split_once('.')?;
    if fraction.len() != 10 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let trimmed = fraction.trim_end_matches('0');
    if trimmed.len() == fraction.len() {
        return None;
    }
    let mut out = integer.as_bytes().to_vec();
    if !trimmed.is_empty() {
        out.push(b'.');
        out.extend_from_slice(trimmed.as_bytes());
    }
    Some(out)
}

/// Length of the cell starting at `offset`, or `None` for SQL NULL.
fn cell_length(data: &[u8], offset: usize) -> PgWireResult<Option<usize>> {
    let header = data.get(offset..offset + 4).ok_or_else(malformed_row)?;
    let length = i32::from_be_bytes(header.try_into().expect("four bytes"));
    if length < 0 {
        return Ok(None);
    }
    let length = length as usize;
    if offset + 4 + length > data.len() {
        return Err(malformed_row());
    }
    Ok(Some(length))
}

/// True when `cell` is a zero `numeric` payload (no digit groups).
fn is_zero_numeric(cell: &[u8]) -> bool {
    if cell.len() != NUMERIC_HEADER_LEN {
        return false;
    }
    u16::from_be_bytes([cell[0], cell[1]]) == 0
}

fn malformed_row() -> PgWireError {
    PgWireError::ApiError(Box::new(std::io::Error::other(
        "malformed DataRow while rewriting DECIMAL scale",
    )))
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use bytes::BytesMut;
    use rust_decimal::Decimal;
    use tokio_postgres::types::{ToSql, Type};

    use super::{encode_numeric, trim_numeric_payload, trim_numeric_text_cell};

    /// The bytes the upstream encoder emits for `value` (rust_decimal via
    /// postgres-types). Nonzero values must stay byte-identical to this.
    fn upstream_bytes(value: &str) -> Vec<u8> {
        let decimal = Decimal::from_str(value).expect("fixture parses");
        let mut buffer = BytesMut::new();
        decimal
            .to_sql(&Type::NUMERIC, &mut buffer)
            .expect("decimal encodes");
        buffer.to_vec()
    }

    #[test]
    fn nonzero_values_match_the_upstream_encoder() {
        for value in [
            "1234567.8901",
            "-1234567.8901",
            "-0.01",
            "9999999999999999.9999",
            "-9223372036854775807",
            "0.1",
            "0.01",
            "1",
            "-1",
            "10000",
            "0.0001",
            "12340.56789",
            "1.2",
            "0.00000000000000000001",
        ] {
            let decimal = Decimal::from_str(value).expect("fixture parses");
            let encoded = encode_numeric(decimal.mantissa(), decimal.scale())
                .expect("value is representable");
            assert_eq!(
                encoded,
                upstream_bytes(value),
                "value {value} must keep the upstream bytes"
            );
        }
    }

    #[test]
    fn zero_keeps_the_column_scale() {
        for scale in [0, 2, 3, 4, 20, 28] {
            let encoded = encode_numeric(0, scale).expect("scale is representable");
            assert_eq!(
                encoded,
                vec![0, 0, 0, 0, 0, 0, (scale >> 8) as u8, scale as u8],
                "zero with scale {scale}"
            );
        }
        // The upstream encoder loses the scale of a zero, which is the defect.
        assert_ne!(upstream_bytes("0.00"), encode_numeric(0, 2).unwrap());
    }

    #[test]
    fn scale_outside_the_wire_field_is_rejected() {
        assert!(encode_numeric(0, 0x4000).is_err());
        assert!(encode_numeric(1, u32::MAX).is_err());
    }

    #[test]
    fn negative_mantissa_uses_the_negative_sign() {
        let encoded = encode_numeric(-1, 0).expect("value is representable");
        assert_eq!(&encoded[4..6], &[0x40, 0x00]);
        assert_eq!(encoded[6..8], [0, 0]);
        assert_eq!(encoded[8..], [0, 1]);
        assert_eq!(encoded, upstream_bytes("-1"));
    }
    #[test]
    fn unconstrained_numeric_trims_to_the_minimal_scale() {
        for (mantissa, expected_mantissa, expected_scale) in [
            (10_000_000_000, 1, 0),
            (15_000_000_000, 15, 1),
            (-15_000_000_000, -15, 1),
            (0, 0, 0),
        ] {
            let encoded = encode_numeric(mantissa, 10).unwrap();
            let trimmed = trim_numeric_payload(&encoded).expect("trailing zeros trim");
            assert_eq!(
                trimmed,
                encode_numeric(expected_mantissa, expected_scale).unwrap(),
                "mantissa {mantissa} at scale 10"
            );
        }
        let already_minimal = encode_numeric(1_234_567_891, 10).unwrap();
        assert!(trim_numeric_payload(&already_minimal).is_none());
    }

    #[test]
    fn unconstrained_numeric_text_trims_ten_fractional_zeros() {
        for (text, expected) in [
            ("1.0000000000", Some("1")),
            ("1.5000000000", Some("1.5")),
            ("-2.0000000000", Some("-2")),
            ("0.0000000000", Some("0")),
            ("1.2500000000", Some("1.25")),
            ("1.00", None),
            ("1.000000000", None),
            ("123", None),
        ] {
            let actual = trim_numeric_text_cell(text.as_bytes())
                .map(|bytes| String::from_utf8(bytes).unwrap());
            assert_eq!(actual.as_deref(), expected, "text {text}");
        }
    }
}
