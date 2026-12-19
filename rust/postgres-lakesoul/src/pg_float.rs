// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL `float4out` / `float8out` text formatting for FLOAT results.
//!
//! `pgwire`'s `ToSqlText` for `f32`/`f64` prints the shortest Ryu form
//! verbatim, so an integer-valued float such as `1.0` is sent as `"1.0"`, the
//! exponent has no sign (`1e20`) and infinities use Rust's `"inf"`. PostgreSQL
//! prints `"1"`, `"1e+20"` and `"Infinity"`: fixed notation only within the
//! `%g`-style exponent window (`-4 < point <= FLT_DIG/DBL_DIG`), shortest
//! digits for `extra_float_digits >= 1`, and `DIG + extra_float_digits`
//! significant digits below that.
//!
//! The response stream rewrite below re-encodes the text cells of FLOAT4 /
//! FLOAT8 columns with PostgreSQL's formatting. Binary cells are untouched, and
//! so are non-`Query` responses or responses whose FLOAT columns are encoded in
//! binary.

use bytes::BufMut;
use datafusion_postgres::pgwire::api::Type;
use datafusion_postgres::pgwire::api::results::{FieldFormat, QueryResponse, Response};
use datafusion_postgres::pgwire::error::PgWireResult;
use datafusion_postgres::pgwire::messages::data::DataRow;
use futures::StreamExt;

const FLT_DIG: i32 = f32::DIGITS as i32;
const DBL_DIG: i32 = f64::DIGITS as i32;

#[derive(Debug, Clone, Copy)]
enum FloatKind {
    F32,
    F64,
}

#[derive(Debug, Clone, Copy)]
struct FloatColumn {
    kind: FloatKind,
    extra_float_digits: i8,
}

/// Formats an `f32` the way PostgreSQL's `float4out` does.
pub(crate) fn format_pg_f32(value: f32, extra_float_digits: i8) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-Infinity".to_string()
        } else {
            "Infinity".to_string()
        };
    }
    let extra = extra_float_digits.clamp(-15, 3);
    if extra >= 1 {
        let mut buffer = ryu::Buffer::new();
        let text = buffer.format_finite(value);
        let (is_negative, digits, point) = normalize_decimal(text);
        return format_decimal(is_negative, &digits, point, FLT_DIG);
    }
    let sig_digits = (FLT_DIG + i32::from(extra)).max(1);
    let text = format!("{:.*e}", (sig_digits - 1) as usize, value);
    let (is_negative, digits, point) = normalize_decimal(&text);
    format_decimal(is_negative, &digits, point, sig_digits)
}

/// Formats an `f64` the way PostgreSQL's `float8out` does.
pub(crate) fn format_pg_f64(value: f64, extra_float_digits: i8) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-Infinity".to_string()
        } else {
            "Infinity".to_string()
        };
    }
    let extra = extra_float_digits.clamp(-15, 3);
    if extra >= 1 {
        let mut buffer = ryu::Buffer::new();
        let text = buffer.format_finite(value);
        let (is_negative, digits, point) = normalize_decimal(text);
        return format_decimal(is_negative, &digits, point, DBL_DIG);
    }
    let sig_digits = (DBL_DIG + i32::from(extra)).max(1);
    let text = format!("{:.*e}", (sig_digits - 1) as usize, value);
    let (is_negative, digits, point) = normalize_decimal(&text);
    format_decimal(is_negative, &digits, point, sig_digits)
}

/// Splits a decimal or scientific text into `(negative, digits, point)`, where
/// `digits` has no leading or trailing zeros and `point` is the number of
/// digits left of the decimal point (so `10^(point-1) <= value < 10^point`).
fn normalize_decimal(text: &str) -> (bool, String, i32) {
    let (is_negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => {
            let exponent = text[index + 1..].parse::<i32>().unwrap_or(0);
            (&text[..index], exponent)
        }
        None => (text, 0),
    };
    let (integer, fraction) = match mantissa.find('.') {
        Some(index) => (&mantissa[..index], &mantissa[index + 1..]),
        None => (mantissa, ""),
    };
    let mut digits: Vec<u8> = integer
        .bytes()
        .chain(fraction.bytes())
        .filter(u8::is_ascii_digit)
        .collect();
    let mut point = integer.len() as i32 + exponent;
    let leading = digits
        .iter()
        .position(|byte| *byte != b'0')
        .unwrap_or(digits.len());
    if leading == digits.len() {
        return (is_negative, "0".to_string(), 1);
    }
    digits.drain(..leading);
    point -= leading as i32;
    while digits.last() == Some(&b'0') {
        digits.pop();
    }
    (
        is_negative,
        String::from_utf8(digits).unwrap_or_default(),
        point,
    )
}

/// Formats normalized digits in PostgreSQL's fixed/scientific notation.
fn format_decimal(is_negative: bool, digits: &str, point: i32, dig_limit: i32) -> String {
    let is_fixed = point > -4 && point <= dig_limit;
    let mut out = String::new();
    if is_negative {
        out.push('-');
    }
    if is_fixed {
        if point <= 0 {
            out.push_str("0.");
            for _ in 0..-point {
                out.push('0');
            }
            out.push_str(digits);
        } else if point as usize >= digits.len() {
            out.push_str(digits);
            for _ in 0..(point as usize - digits.len()) {
                out.push('0');
            }
        } else {
            out.push_str(&digits[..point as usize]);
            out.push('.');
            out.push_str(&digits[point as usize..]);
        }
    } else {
        let mut chars = digits.chars();
        if let Some(first) = chars.next() {
            out.push(first);
        }
        let rest: String = chars.collect();
        if !rest.is_empty() {
            out.push('.');
            out.push_str(&rest);
        }
        let exponent = point - 1;
        out.push('e');
        if exponent < 0 {
            out.push('-');
        } else {
            out.push('+');
        }
        out.push_str(&format!("{:02}", exponent.abs()));
    }
    out
}

/// Rewrites text-encoded FLOAT4 / FLOAT8 cells of a query response so they
/// match PostgreSQL's `float4out` / `float8out` text.
// TODO: remove once sunng87/pgwire#512 is fixed and pgwire formats floats itself.
pub(crate) fn rewrite_float_text(response: Response) -> Response {
    let Response::Query(query) = response else {
        return response;
    };
    let columns: Vec<Option<FloatColumn>> = query
        .row_schema
        .iter()
        .map(|field| {
            if field.format() != FieldFormat::Text {
                return None;
            }
            let kind = match *field.datatype() {
                Type::FLOAT4 => FloatKind::F32,
                Type::FLOAT8 => FloatKind::F64,
                _ => return None,
            };
            Some(FloatColumn {
                kind,
                extra_float_digits: field.format_options().extra_float_digits,
            })
        })
        .collect();
    if columns.iter().all(Option::is_none) {
        return Response::Query(query);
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
    Response::Query(rewritten)
}

fn rewrite_row(
    mut row: DataRow,
    columns: &[Option<FloatColumn>],
) -> PgWireResult<DataRow> {
    if row.field_count as usize != columns.len() {
        return Ok(row);
    }
    let mut out = bytes::BytesMut::with_capacity(row.data.len());
    let mut offset = 0usize;
    for column in columns {
        let header = row
            .data
            .get(offset..offset + 4)
            .ok_or_else(malformed_row_err)?;
        let length =
            i32::from_be_bytes(header.try_into().map_err(|_| malformed_row_err())?);
        offset += 4;
        if length < 0 {
            out.put_i32(-1);
            continue;
        }
        let length = length as usize;
        let cell = row
            .data
            .get(offset..offset + length)
            .ok_or_else(malformed_row_err)?;
        offset += length;
        let replacement = column.and_then(|column| rewrite_cell(cell, column));
        match replacement {
            Some(bytes) => {
                out.put_i32(i32::try_from(bytes.len()).map_err(|_| malformed_row_err())?);
                out.put_slice(&bytes);
            }
            None => {
                out.put_i32(length as i32);
                out.put_slice(cell);
            }
        }
    }
    if offset != row.data.len() {
        return Err(malformed_row_err());
    }
    row.data = out;
    Ok(row)
}

fn rewrite_cell(cell: &[u8], column: FloatColumn) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(cell).ok()?;
    let formatted = match column.kind {
        FloatKind::F32 => {
            format_pg_f32(text.parse::<f32>().ok()?, column.extra_float_digits)
        }
        FloatKind::F64 => {
            format_pg_f64(text.parse::<f64>().ok()?, column.extra_float_digits)
        }
    };
    Some(formatted.into_bytes())
}

fn malformed_row_err() -> datafusion_postgres::pgwire::error::PgWireError {
    datafusion_postgres::pgwire::error::PgWireError::ApiError(Box::new(
        std::io::Error::other("malformed DataRow while rewriting FLOAT text"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float4_matches_postgresql_text() {
        for (value, expected) in [
            (1.0f32, "1"),
            (3.0, "3"),
            (1.5, "1.5"),
            (0.0, "0"),
            (-0.0, "-0"),
            (12345.0, "12345"),
            (123456.0, "123456"),
            (999999.0, "999999"),
            (1.0e6, "1e+06"),
            (123456.7, "123456.7"),
            (1.0e14, "1e+14"),
            (1.0e-4, "0.0001"),
            (1.0e-5, "1e-05"),
            (3.1415927, "3.1415927"),
            (1.1754944e-38, "1.1754944e-38"),
            (3.4028235e38, "3.4028235e+38"),
        ] {
            assert_eq!(format_pg_f32(value, 1), expected, "float4 {value}");
        }
        assert_eq!(format_pg_f32(f32::NAN, 1), "NaN");
        assert_eq!(format_pg_f32(f32::INFINITY, 1), "Infinity");
        assert_eq!(format_pg_f32(f32::NEG_INFINITY, 1), "-Infinity");
    }

    #[test]
    fn float8_matches_postgresql_text() {
        for (value, expected) in [
            (1.0f64, "1"),
            (1.5, "1.5"),
            (0.0, "0"),
            (-0.0, "-0"),
            (1.0e14, "100000000000000"),
            (1.0e15, "1e+15"),
            (1.0e16, "1e+16"),
            (1.0e-4, "0.0001"),
            (1.0e-5, "1e-05"),
            (123456.7, "123456.7"),
            (3.141592653589793, "3.141592653589793"),
            (1.2345678901234567, "1.2345678901234567"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
            (5.0e-324, "5e-324"),
        ] {
            assert_eq!(format_pg_f64(value, 1), expected, "float8 {value}");
        }
        assert_eq!(format_pg_f64(f64::NAN, 1), "NaN");
        assert_eq!(format_pg_f64(f64::INFINITY, 1), "Infinity");
        assert_eq!(format_pg_f64(f64::NEG_INFINITY, 1), "-Infinity");
    }

    #[test]
    fn extra_float_digits_rounds_like_postgresql() {
        assert_eq!(format_pg_f64(3.141592653589793, 0), "3.14159265358979");
        assert_eq!(format_pg_f64(3.141592653589793, -3), "3.14159265359");
        assert_eq!(format_pg_f64(1.0, 0), "1");
        assert_eq!(format_pg_f64(1.0e15, 0), "1e+15");
        assert_eq!(format_pg_f64(1.0e-5, 0), "1e-05");
        assert_eq!(format_pg_f32(123456.7, 0), "123457");
        assert_eq!(format_pg_f32(3.1415927, 0), "3.14159");
        assert_eq!(format_pg_f32(1.0e6, 0), "1e+06");
    }

    #[test]
    fn negative_extra_float_digits_uses_precision_exponent_window() {
        assert_eq!(format_pg_f64(1.0e13, -3), "1e+13");
        assert_eq!(format_pg_f32(123456.0, -1), "1.2346e+05");
        assert_eq!(format_pg_f32(12345.0, -2), "1.234e+04");
    }

    #[test]
    fn precision_clamps_to_one_digit() {
        assert_eq!(format_pg_f64(0.3, -15), "0.3");
        assert_eq!(format_pg_f64(123.0, -15), "1e+02");
        assert_eq!(format_pg_f32(0.3, -10), "0.3");
    }
}
