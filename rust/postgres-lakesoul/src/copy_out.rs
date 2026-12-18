// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `COPY ... TO STDOUT` for the PostgreSQL front end.
//!
//! Export is the mirror of the copy-in path in [`crate::copy_in`]: the server
//! answers with `CopyOutResponse`, streams one `CopyData` frame per row and
//! ends with `CopyDone` and a `COPY <rows>` tag. The rows come straight from
//! the DataFusion plan (so a table copy sees staged writes inside a
//! transaction block), and nothing is collected in memory.
//!
//! TEXT (the default), CSV and binary are implemented. The binary path uses
//! the same Arrow-to-PostgreSQL encoder as the wire result path, so UUID,
//! JSONB, numeric, money, arrays and nested values keep their PostgreSQL
//! binary representation. `COPY ... TO` a file or program stays an explicit
//! `0A000` refusal.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use chrono::{DateTime, NaiveDate, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array,
    Date64Array, Decimal128Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, ListArray, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DFSchema, ParamValues, TableReference};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::sqlparser::ast::{
    CopySource, CopyTarget, Ident, ObjectName, Query, Statement, TableObject,
};
use datafusion_postgres::arrow_pg::datatypes::{
    PG_VECTOR_TYPE_OID, arrow_schema_to_pg_fields, is_pg_vector_field,
};
use datafusion_postgres::arrow_pg::encoder::{Encoder, encode_value};
use datafusion_postgres::pgwire::api::ClientInfo;
use datafusion_postgres::pgwire::api::portal::Format;
use datafusion_postgres::pgwire::api::results::{
    CopyEncoder, CopyResponse, FieldInfo, Response,
};
use datafusion_postgres::pgwire::error::{PgWireError, PgWireResult};
use datafusion_postgres::pgwire::messages::copy::CopyData;
use datafusion_postgres::pgwire::types::ToSqlText;
use datafusion_postgres::pgwire::types::format::FormatOptions;
use futures::stream::{self, StreamExt};
use tokio_postgres::types::{IsNull, ToSql};

use crate::copy_in::{CopyFormat, CopyOptions, parse_options};
use crate::ddl::{feature_not_supported, normalize_column_ident};
use crate::insert::{request_context, target_reference};
use crate::pg_error::user_error;

const UNDEFINED_TABLE: &str = "42P01";
const UNDEFINED_COLUMN: &str = "42703";

struct CopyOutRequest {
    sql: String,
    options: CopyOptions,
}

/// Validate a `COPY ... TO STDOUT` without starting it; extended `Parse`
/// runs this so a bad table or column fails before the response.
pub(crate) async fn validate<C>(
    statement: &Statement,
    session_context: &SessionContext,
    client: &C,
) -> PgWireResult<()>
where
    C: ClientInfo + ?Sized,
{
    let request = parse_copy_out(statement, session_context, client).await?;
    session_context
        .sql(&request.sql)
        .await
        .map(|_| ())
        .map_err(|error| PgWireError::ApiError(Box::new(error)))
}

/// Execute a `COPY ... TO STDOUT` and stream its rows.
pub(crate) async fn copy_out<C>(
    statement: &Statement,
    session_context: &SessionContext,
    client: &C,
    params: Option<&ParamValues>,
) -> PgWireResult<Response>
where
    C: ClientInfo + ?Sized,
{
    let request = parse_copy_out(statement, session_context, client).await?;
    let extra_float_digits =
        FormatOptions::from_client_metadata(client.metadata()).extra_float_digits;
    let dataframe: DataFrame = session_context
        .sql(&request.sql)
        .await
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    let dataframe = match params {
        Some(params) => {
            let plan = dataframe
                .logical_plan()
                .clone()
                .replace_params_with_values(params)
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
            session_context
                .execute_logical_plan(plan)
                .await
                .map_err(|error| PgWireError::ApiError(Box::new(error)))?
        }
        None => dataframe,
    };
    let schema: SchemaRef = Arc::new(dataframe.schema().as_arrow().clone());
    let columns = schema.fields().len();
    let mut batches = dataframe
        .execute_stream()
        .await
        .map_err(|error| PgWireError::ApiError(Box::new(error)))?;
    // Peek one batch so an empty binary export can put the PGCOPY header and
    // trailer in one CopyData. `CopyResponse` appends its trailer
    // automatically only for format 1, so the empty case uses format 0 while
    // carrying the binary header and trailer itself.
    let first = batches.next().await;
    let empty_binary = request.options.format == CopyFormat::Binary && first.is_none();
    let batches = stream::iter(first).chain(batches);
    let header_pending = request.options.header;
    let binary_fields = if request.options.format == CopyFormat::Binary {
        Some(Arc::new(arrow_schema_to_pg_fields(
            &schema,
            &Format::UnifiedBinary,
            None,
        )?))
    } else {
        None
    };
    let binary_encoder = binary_fields
        .as_ref()
        .map(|fields| CopyEncoder::new_binary(Arc::clone(fields)));
    let format = i8::from(binary_fields.is_some() && !empty_binary);
    let state = CopyOutState {
        options: request.options,
        schema,
        header_pending,
        batch: None,
        row: 0,
        binary_fields,
        binary_encoder,
        binary_rows: 0,
        extra_float_digits,
    };
    let data_stream = stream::unfold(Some((batches, state)), |state| async move {
        let (mut batches, mut state) = state?;
        loop {
            if let Some(batch) = state.batch.clone()
                && state.row < batch.num_rows()
            {
                if state.options.format == CopyFormat::Binary {
                    let row = state.row;
                    let data = match encode_binary_row(&mut state, &batch, row) {
                        Ok(data) => data,
                        Err(error) => return Some((Err(error), None)),
                    };
                    state.row += 1;
                    state.binary_rows += 1;
                    return Some((Ok(data), Some((batches, state))));
                }
                let mut bytes = match encode_row(
                    &batch,
                    state.row,
                    &state.schema,
                    &state.options,
                    state.extra_float_digits,
                ) {
                    Ok(bytes) => bytes,
                    Err(error) => return Some((Err(error), None)),
                };
                if state.header_pending {
                    state.header_pending = false;
                    let header = encode_header(&state.schema, &state.options);
                    let mut combined =
                        BytesMut::with_capacity(header.len() + bytes.len());
                    combined.extend_from_slice(&header);
                    combined.extend_from_slice(&bytes);
                    bytes = combined.freeze();
                }
                state.row += 1;
                return Some((Ok(CopyData::new(bytes)), Some((batches, state))));
            }
            state.batch = None;
            state.row = 0;
            match batches.next().await {
                Some(Ok(batch)) => {
                    state.batch = Some(batch);
                }
                Some(Err(error)) => {
                    return Some((Err(PgWireError::ApiError(Box::new(error))), None));
                }
                None => {
                    // `CopyEncoder` writes the PGCOPY header with its first
                    // row; an empty result still needs the header before the
                    // trailer that `CopyResponse` appends.
                    if state.options.format == CopyFormat::Binary
                        && state.binary_rows == 0
                    {
                        let mut empty = BytesMut::from(PGCOPY_HEADER);
                        empty.extend_from_slice(&[0xff, 0xff]);
                        return Some((Ok(CopyData::new(empty.freeze())), None));
                    }
                    return None;
                }
            }
        }
    });
    Ok(Response::CopyOut(CopyResponse::new(
        format,
        columns,
        data_stream,
    )))
}

/// Parse the statement and resolve the table/column spelling.
async fn parse_copy_out<C>(
    statement: &Statement,
    session_context: &SessionContext,
    client: &C,
) -> PgWireResult<CopyOutRequest>
where
    C: ClientInfo + ?Sized,
{
    let Statement::Copy {
        source,
        to,
        target,
        options,
        legacy_options,
        values,
    } = statement
    else {
        return Err(user_error(
            "XX000",
            "COPY TO hook received a non-COPY statement".to_string(),
        ));
    };
    if !*to {
        return Err(user_error(
            "XX000",
            "COPY TO hook received COPY ... FROM".to_string(),
        ));
    }
    if !values.is_empty() {
        return Err(feature_not_supported(
            "COPY ... TO STDOUT cannot carry inline data".to_string(),
        ));
    }
    match target {
        CopyTarget::Stdout => {}
        CopyTarget::Stdin => {
            return Err(feature_not_supported(
                "COPY ... TO STDIN is not supported".to_string(),
            ));
        }
        CopyTarget::File { .. } | CopyTarget::Program { .. } => {
            return Err(feature_not_supported(
                "COPY ... TO a file or program is not supported; use COPY ... \
                 TO STDOUT"
                    .to_string(),
            ));
        }
    }
    let options = parse_options(options, legacy_options)?;
    let sql = match source {
        CopySource::Table {
            table_name,
            columns,
        } => table_select(table_name, columns, session_context, client).await?,
        CopySource::Query(query) => query_sql(query)?,
    };
    Ok(CopyOutRequest { sql, options })
}

/// `SELECT <columns> FROM <table>` with the resolved table and column
/// spelling, so missing relations and columns report PostgreSQL's codes.
async fn table_select<C>(
    table_name: &ObjectName,
    columns: &[Ident],
    session_context: &SessionContext,
    client: &C,
) -> PgWireResult<String>
where
    C: ClientInfo + ?Sized,
{
    let (_status, database) = request_context(client)?;
    let (table_ref, written) =
        target_reference(&TableObject::TableName(table_name.clone()), &database)?;
    crate::insert::ensure_target_schema(session_context, &database, &table_ref)?;
    let provider = session_context
        .table_provider(table_ref.clone())
        .await
        .map_err(|error| {
            user_error(
                UNDEFINED_TABLE,
                format!("relation \"{written}\" does not exist: {error}"),
            )
        })?;
    let provider_schema = provider.schema();
    let table_sql = table_reference_sql(&table_ref);
    let column_sql = if columns.is_empty() {
        "*".to_string()
    } else {
        let schema = DFSchema::try_from(provider_schema.clone()).map_err(|error| {
            user_error(
                UNDEFINED_TABLE,
                format!("cannot read the schema of \"{written}\": {error}"),
            )
        })?;
        let mut names = Vec::with_capacity(columns.len());
        for ident in columns {
            let name = normalize_column_ident(ident)?;
            let index = schema.index_of_column_by_name(None, &name).ok_or_else(|| {
                user_error(
                    UNDEFINED_COLUMN,
                    format!("column \"{name}\" of relation \"{written}\" does not exist"),
                )
            })?;
            names.push(quote_ident(provider_schema.field(index).name()));
        }
        names.join(", ")
    };
    Ok(format!("SELECT {column_sql} FROM {table_sql}"))
}

fn query_sql(query: &Query) -> PgWireResult<String> {
    Ok(query.to_string())
}

fn table_reference_sql(table: &TableReference) -> String {
    let mut parts = Vec::new();
    if let Some(catalog) = table.catalog() {
        parts.push(quote_ident(catalog));
    }
    if let Some(schema) = table.schema() {
        parts.push(quote_ident(schema));
    }
    parts.push(quote_ident(table.table()));
    parts.join(".")
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// PostgreSQL's 19-byte PGCOPY header: signature, zero flags and zero
/// extension length. `CopyEncoder` writes it with the first row; an empty
/// export needs it explicitly.
const PGCOPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

struct CopyOutState {
    options: CopyOptions,
    schema: SchemaRef,
    header_pending: bool,
    batch: Option<RecordBatch>,
    row: usize,
    binary_fields: Option<Arc<Vec<FieldInfo>>>,
    binary_encoder: Option<CopyEncoder>,
    binary_rows: usize,
    extra_float_digits: i8,
}

fn encode_binary_row(
    state: &mut CopyOutState,
    batch: &RecordBatch,
    row: usize,
) -> PgWireResult<CopyData> {
    let fields = state.binary_fields.as_ref().ok_or_else(|| {
        PgWireError::ApiError(Box::new(datafusion::error::DataFusionError::Internal(
            "binary COPY has no field metadata".to_string(),
        )))
    })?;
    let encoder = state.binary_encoder.as_mut().ok_or_else(|| {
        PgWireError::ApiError(Box::new(datafusion::error::DataFusionError::Internal(
            "binary COPY has no encoder".to_string(),
        )))
    })?;
    for (index, field) in batch.schema().fields().iter().enumerate() {
        if let DataType::List(inner) = field.data_type()
            && !is_pg_vector_field(field)
            && fields[index].datatype().oid() != PG_VECTOR_TYPE_OID
        {
            encode_binary_list(encoder, batch.column(index), row, inner)?;
        } else {
            encode_value(encoder, batch.column(index), row, field, &fields[index])?;
        }
    }
    Ok(encoder.take_copy())
}

/// Raw binary payload for an element field. `CopyEncoder` owns the row
/// framing; this encoder only collects the element's `ToSql` bytes so the
/// list payload can add its own length prefix.
#[derive(Default)]
struct ElementEncoder {
    buffer: BytesMut,
    is_null: bool,
}

impl Encoder for ElementEncoder {
    type Item = ();

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        let is_null = value
            .to_sql(pg_field.datatype(), &mut self.buffer)
            .map_err(PgWireError::ApiError)?;
        self.is_null = matches!(is_null, IsNull::Yes);
        Ok(())
    }

    fn take_row(&mut self) {}
}

/// A complete PostgreSQL binary array payload. `CopyEncoder` wraps it in the
/// field's int32 length when the row is written.
#[derive(Debug)]
struct BinaryArrayPayload(Bytes);

impl ToSql for BinaryArrayPayload {
    fn to_sql(
        &self,
        _ty: &tokio_postgres::types::Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.put_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(_ty: &tokio_postgres::types::Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        self.to_sql(ty, out)
    }
}

impl ToSqlText for BinaryArrayPayload {
    fn to_sql_text(
        &self,
        _ty: &tokio_postgres::types::Type,
        _out: &mut BytesMut,
        _format_options: &datafusion_postgres::pgwire::types::format::FormatOptions,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        Err("binary array payload has no text encoding".into())
    }
}

/// Encode a one-dimensional PostgreSQL binary array. The generic Arrow list
/// path writes JSONB elements as plain text, but PostgreSQL's binary `jsonb`
/// format requires the one-byte version prefix; encoding each element with
/// its own `FieldInfo` keeps every semantic type (JSONB, UUID, numeric,
/// money) consistent with the scalar result path.
fn encode_binary_list(
    encoder: &mut CopyEncoder,
    array: &ArrayRef,
    row: usize,
    inner: &Field,
) -> PgWireResult<()> {
    if array.is_null(row) {
        return encoder.encode_field(&None::<&[u8]>);
    }
    let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
        PgWireError::ApiError(Box::new(datafusion::error::DataFusionError::Internal(
            "binary COPY list column is not a ListArray".to_string(),
        )))
    })?;
    let values = list.value(row);
    let element_pg = element_field_info(inner)?;
    let mut body = BytesMut::new();
    let mut has_null = false;
    for index in 0..values.len() {
        let mut element = ElementEncoder::default();
        encode_value(&mut element, &values, index, inner, &element_pg)?;
        if element.is_null {
            has_null = true;
            body.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let length = i32::try_from(element.buffer.len()).map_err(|_| {
            user_error(
                "54000",
                format!(
                    "binary array element for column \"{}\" is too large",
                    inner.name()
                ),
            )
        })?;
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(&element.buffer);
    }
    let mut payload = BytesMut::new();
    if values.is_empty() {
        // PostgreSQL encodes an empty array as ndim = 0, with no dimension
        // headers. The element OID still follows the flags.
        payload.put_i32(0);
        payload.put_i32(0);
        payload.put_u32(element_pg.datatype().oid());
    } else {
        payload.put_i32(1);
        payload.put_i32(i32::from(has_null));
        payload.put_u32(element_pg.datatype().oid());
        payload.put_i32(values.len() as i32);
        payload.put_i32(1);
        payload.put_slice(&body);
    }
    encoder.encode_field(&BinaryArrayPayload(payload.freeze()))
}

fn element_field_info(inner: &Field) -> PgWireResult<FieldInfo> {
    let schema = Schema::new(vec![inner.clone()]);
    let mut fields = arrow_schema_to_pg_fields(&schema, &Format::UnifiedBinary, None)?;
    Ok(fields.remove(0))
}

fn encode_header(schema: &SchemaRef, options: &CopyOptions) -> Bytes {
    let mut out = BytesMut::new();
    if options.format != CopyFormat::Csv {
        return out.freeze();
    }
    for (index, field) in schema.fields().iter().enumerate() {
        if index > 0 {
            out.extend_from_slice(&[options.delimiter]);
        }
        encode_csv_field(&mut out, Some(field.name().as_str()), options);
    }
    out.extend_from_slice(b"\n");
    out.freeze()
}

fn encode_row(
    batch: &RecordBatch,
    row: usize,
    schema: &SchemaRef,
    options: &CopyOptions,
    extra_float_digits: i8,
) -> PgWireResult<Bytes> {
    let mut out = BytesMut::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if index > 0 {
            out.extend_from_slice(&[options.delimiter]);
        }
        let value = field_text(batch.column(index), row, field, extra_float_digits)?;
        match options.format {
            CopyFormat::Text => encode_text_field(&mut out, value.as_deref(), options),
            CopyFormat::Csv => encode_csv_field(&mut out, value.as_deref(), options),
            CopyFormat::Binary => {
                return Err(feature_not_supported(
                    "COPY ... TO STDOUT with FORMAT binary is not supported".to_string(),
                ));
            }
        }
    }
    out.extend_from_slice(b"\n");
    Ok(out.freeze())
}

fn encode_text_field(out: &mut BytesMut, value: Option<&str>, options: &CopyOptions) {
    let Some(value) = value else {
        out.extend_from_slice(&options.null);
        return;
    };
    let mut escaped = BytesMut::with_capacity(value.len());
    for &byte in value.as_bytes() {
        match byte {
            b'\\' => escaped.extend_from_slice(b"\\\\"),
            b'\x08' => escaped.extend_from_slice(b"\\b"),
            b'\x0c' => escaped.extend_from_slice(b"\\f"),
            b'\n' => escaped.extend_from_slice(b"\\n"),
            b'\r' => escaped.extend_from_slice(b"\\r"),
            b'\t' => escaped.extend_from_slice(b"\\t"),
            b'\x0b' => escaped.extend_from_slice(b"\\v"),
            byte if byte == options.delimiter => {
                escaped.extend_from_slice(&[b'\\', byte]);
            }
            byte => escaped.extend_from_slice(&[byte]),
        }
    }
    // A data value that would otherwise read back as the null marker gets a
    // protecting backslash, as PostgreSQL's COPY TO does.
    if !options.null.is_empty() && escaped.as_ref() == options.null.as_slice() {
        out.extend_from_slice(b"\\");
    }
    out.extend_from_slice(&escaped);
}

fn encode_csv_field(out: &mut BytesMut, value: Option<&str>, options: &CopyOptions) {
    let Some(value) = value else {
        out.extend_from_slice(&options.null);
        return;
    };
    let null_string = std::str::from_utf8(&options.null).ok();
    let quote = options.quote as char;
    let escape = options.escape as char;
    let needs_quote = value.is_empty()
        || value.bytes().any(|byte| {
            byte == options.delimiter
                || byte == options.quote
                || byte == b'\n'
                || byte == b'\r'
                || (options.escape != options.quote && byte == options.escape)
        })
        || null_string.is_some_and(|null| !null.is_empty() && value == null);
    if !needs_quote {
        out.extend_from_slice(value.as_bytes());
        return;
    }
    out.extend_from_slice(&[options.quote]);
    for character in value.chars() {
        if character == quote {
            if options.escape == options.quote {
                out.extend_from_slice(&[options.quote]);
                out.extend_from_slice(&[options.quote]);
            } else {
                out.extend_from_slice(&[options.escape, options.quote]);
            }
        } else if character == escape && options.escape != options.quote {
            out.extend_from_slice(&[options.escape, options.escape]);
        } else {
            let mut encoded = [0u8; 4];
            out.extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
        }
    }
    out.extend_from_slice(&[options.quote]);
}

fn field_text(
    array: &ArrayRef,
    row: usize,
    field: &Field,
    extra_float_digits: i8,
) -> PgWireResult<Option<String>> {
    let data_type = field.data_type();
    if let Some(kind) = crate::pg_types::pg_type_name(field) {
        match kind {
            "uuid" => {
                return Ok(Some(downcast::<StringArray>(array).value(row).to_string()));
            }
            "varchar" | "bpchar" => {
                return Ok(Some(downcast::<StringArray>(array).value(row).to_string()));
            }
            "money" if matches!(data_type, DataType::Decimal128(_, _)) => {
                let value = downcast::<Decimal128Array>(array).value(row);
                return Ok(Some(money_text(value)));
            }
            _ => {}
        }
    }
    if array.is_null(row) {
        return Ok(None);
    }
    let text = match data_type {
        DataType::Boolean => {
            if downcast::<BooleanArray>(array).value(row) {
                "t".to_string()
            } else {
                "f".to_string()
            }
        }
        DataType::Int8 => downcast::<Int8Array>(array).value(row).to_string(),
        DataType::Int16 => downcast::<Int16Array>(array).value(row).to_string(),
        DataType::Int32 => downcast::<Int32Array>(array).value(row).to_string(),
        DataType::Int64 => downcast::<Int64Array>(array).value(row).to_string(),
        DataType::UInt8 => downcast::<UInt8Array>(array).value(row).to_string(),
        DataType::UInt16 => downcast::<UInt16Array>(array).value(row).to_string(),
        DataType::UInt32 => downcast::<UInt32Array>(array).value(row).to_string(),
        DataType::UInt64 => downcast::<UInt64Array>(array).value(row).to_string(),
        DataType::Float32 => crate::pg_float::format_pg_f32(
            downcast::<Float32Array>(array).value(row),
            extra_float_digits,
        ),
        DataType::Float64 => crate::pg_float::format_pg_f64(
            downcast::<Float64Array>(array).value(row),
            extra_float_digits,
        ),
        DataType::Utf8 => downcast::<StringArray>(array).value(row).to_string(),
        DataType::LargeUtf8 => downcast::<LargeStringArray>(array).value(row).to_string(),
        DataType::Utf8View => downcast::<StringViewArray>(array).value(row).to_string(),
        DataType::Binary => bytea_text(downcast::<BinaryArray>(array).value(row)),
        DataType::LargeBinary => {
            bytea_text(downcast::<LargeBinaryArray>(array).value(row))
        }
        DataType::BinaryView => bytea_text(downcast::<BinaryViewArray>(array).value(row)),
        DataType::Time32(unit) => {
            let nanos = match unit {
                TimeUnit::Second => {
                    i64::from(
                        downcast::<datafusion::arrow::array::Time32SecondArray>(array)
                            .value(row),
                    ) * 1_000_000_000
                }
                TimeUnit::Millisecond => {
                    i64::from(
                        downcast::<datafusion::arrow::array::Time32MillisecondArray>(
                            array,
                        )
                        .value(row),
                    ) * 1_000_000
                }
                _ => return Err(out_of_range()),
            };
            time_text(nanos)?
        }
        DataType::Time64(unit) => {
            let nanos = match unit {
                TimeUnit::Microsecond => {
                    downcast::<datafusion::arrow::array::Time64MicrosecondArray>(array)
                        .value(row)
                        .checked_mul(1_000)
                        .ok_or_else(out_of_range)?
                }
                TimeUnit::Nanosecond => {
                    downcast::<datafusion::arrow::array::Time64NanosecondArray>(array)
                        .value(row)
                }
                _ => return Err(out_of_range()),
            };
            time_text(nanos)?
        }
        DataType::Decimal256(_, scale) => {
            let value =
                downcast::<datafusion::arrow::array::Decimal256Array>(array).value(row);
            decimal256_text(value, *scale)?
        }
        DataType::List(_) | DataType::LargeList(_) => {
            let (DataType::List(inner) | DataType::LargeList(inner)) = data_type else {
                unreachable!()
            };
            let values = match data_type {
                DataType::List(_) => {
                    let list = downcast::<datafusion::arrow::array::ListArray>(array);
                    list.value(row)
                }
                DataType::LargeList(_) => {
                    let list =
                        downcast::<datafusion::arrow::array::LargeListArray>(array);
                    list.value(row)
                }
                _ => unreachable!(),
            };
            array_text(&values, inner, extra_float_digits)?
        }
        DataType::Date32 => date_text(downcast::<Date32Array>(array).value(row))?,
        DataType::Date64 => {
            let millis = downcast::<Date64Array>(array).value(row);
            let timestamp = DateTime::<Utc>::from_timestamp_millis(millis)
                .ok_or_else(|| user_error("22007", "date out of range".to_string()))?;
            timestamp.date_naive().format("%Y-%m-%d").to_string()
        }
        DataType::Timestamp(unit, time_zone) => {
            let micros = match unit {
                TimeUnit::Second => downcast::<TimestampSecondArray>(array)
                    .value(row)
                    .checked_mul(1_000_000)
                    .ok_or_else(out_of_range)?,
                TimeUnit::Millisecond => downcast::<TimestampMillisecondArray>(array)
                    .value(row)
                    .checked_mul(1_000)
                    .ok_or_else(out_of_range)?,
                TimeUnit::Microsecond => {
                    downcast::<TimestampMicrosecondArray>(array).value(row)
                }
                TimeUnit::Nanosecond => {
                    downcast::<TimestampNanosecondArray>(array).value(row) / 1_000
                }
            };
            timestamp_text(micros, time_zone.is_some())?
        }
        DataType::Decimal128(_, scale) => {
            let value = downcast::<Decimal128Array>(array).value(row);
            decimal_text(value, *scale)?
        }
        other => {
            return Err(feature_not_supported(format!(
                "COPY ... TO STDOUT does not support column type {other}"
            )));
        }
    };
    Ok(Some(text))
}

fn time_text(nanos: i64) -> PgWireResult<String> {
    let seconds = nanos.div_euclid(1_000_000_000);
    let sub = nanos.rem_euclid(1_000_000_000);
    let time =
        chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds as u32, sub as u32)
            .ok_or_else(out_of_range)?;
    let mut text = time.format("%H:%M:%S").to_string();
    if sub != 0 {
        let fraction = format!("{sub:09}");
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    Ok(text)
}

fn money_text(value: i128) -> String {
    let negative = value < 0;
    let cents = value.unsigned_abs();
    let whole = cents / 100;
    let fraction = cents % 100;
    let mut whole = whole.to_string();
    let mut grouped = String::new();
    while whole.len() > 3 {
        let split = whole.len() - 3;
        grouped.insert_str(0, &format!(",{}", &whole[split..]));
        whole.truncate(split);
    }
    grouped.insert_str(0, &whole);
    format!(
        "{}${}.{:02}",
        if negative { "-" } else { "" },
        grouped,
        fraction
    )
}

fn decimal256_text(
    value: datafusion::arrow::datatypes::i256,
    scale: i8,
) -> PgWireResult<String> {
    let negative = value < datafusion::arrow::datatypes::i256::ZERO;
    let digits = if negative {
        (-value).to_string()
    } else {
        value.to_string()
    };
    let mut text = if scale <= 0 {
        digits
    } else {
        let scale = scale as usize;
        let mut digits = digits;
        if digits.len() <= scale {
            digits.insert_str(0, &"0".repeat(scale + 1 - digits.len()));
        }
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if negative {
        text.insert(0, '-');
    }
    Ok(text)
}

fn array_text(
    array: &ArrayRef,
    element: &Field,
    extra_float_digits: i8,
) -> PgWireResult<String> {
    let mut out = String::from("{");
    for index in 0..array.len() {
        if index > 0 {
            out.push(',');
        }
        if array.is_null(index) {
            out.push_str("NULL");
            continue;
        }
        let value =
            field_text(array, index, element, extra_float_digits)?.unwrap_or_default();
        let needs_quote = value.is_empty()
            || value.trim() != value
            || value.eq_ignore_ascii_case("NULL")
            || value
                .chars()
                .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\'));
        if needs_quote {
            out.push('"');
            for character in value.chars() {
                if character == '"' || character == '\\' {
                    out.push('\\');
                }
                out.push(character);
            }
            out.push('"');
        } else {
            out.push_str(&value);
        }
    }
    out.push('}');
    Ok(out)
}

fn downcast<T: Array + 'static>(array: &ArrayRef) -> &T {
    array
        .as_any()
        .downcast_ref::<T>()
        .expect("the Arrow array matches its declared type")
}

fn bytea_text(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn date_text(days: i32) -> PgWireResult<String> {
    let date = NaiveDate::from_ymd_opt(1970, 1, 1)
        .expect("the Unix epoch is a date")
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
        .ok_or_else(|| user_error("22007", "date out of range".to_string()))?;
    Ok(date.format("%Y-%m-%d").to_string())
}

fn timestamp_text(micros: i64, has_time_zone: bool) -> PgWireResult<String> {
    let timestamp = DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(out_of_range)?
        .naive_utc();
    let mut text = timestamp.format("%Y-%m-%d %H:%M:%S").to_string();
    let sub_micros = timestamp.and_utc().timestamp_subsec_micros();
    if sub_micros != 0 {
        let fraction = format!("{sub_micros:06}");
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    if has_time_zone {
        text.push_str("+00");
    }
    Ok(text)
}

fn decimal_text(value: i128, scale: i8) -> PgWireResult<String> {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let mut text = if scale <= 0 {
        digits
    } else {
        let scale = scale as usize;
        let mut digits = digits;
        if digits.len() <= scale {
            digits = format!("{}{}", "0".repeat(scale + 1 - digits.len()), digits);
        }
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if negative {
        text.insert(0, '-');
    }
    Ok(text)
}

fn out_of_range() -> PgWireError {
    user_error("22007", "timestamp out of range".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};

    fn text_options() -> CopyOptions {
        CopyOptions {
            format: CopyFormat::Text,
            delimiter: b'\t',
            null: b"\\N".to_vec(),
            quote: b'"',
            escape: b'"',
            header: false,
            force_null: Vec::new(),
        }
    }

    fn csv_options() -> CopyOptions {
        CopyOptions {
            format: CopyFormat::Csv,
            delimiter: b',',
            null: Vec::new(),
            quote: b'"',
            escape: b'"',
            header: true,
            force_null: Vec::new(),
        }
    }

    fn batch() -> (SchemaRef, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let ids = Arc::new(Int32Array::from(vec![Some(1), Some(2), None]));
        let labels = Arc::new(StringArray::from(vec![Some("a\tb"), Some("x,y"), None]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, labels]).unwrap();
        (schema, batch)
    }

    #[test]
    fn array_text_quotes_elements_that_need_it() {
        let element = Field::new("item", DataType::Utf8, true);
        let array: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a,b"),
            Some("NULL"),
            None,
            Some(" lead"),
            Some("{}"),
            Some("plain"),
        ]));
        assert_eq!(
            array_text(&array, &element, 1).unwrap(),
            r#"{"a,b","NULL",NULL," lead","{}",plain}"#
        );
    }

    #[test]
    fn text_escapes_delimiters_and_nulls() {
        let (schema, batch) = batch();
        let options = text_options();
        let first = encode_row(&batch, 0, &schema, &options, 1).unwrap();
        assert_eq!(first.as_ref(), b"1\ta\\tb\n");
        let second = encode_row(&batch, 1, &schema, &options, 1).unwrap();
        assert_eq!(second.as_ref(), b"2\tx,y\n");
        let third = encode_row(&batch, 2, &schema, &options, 1).unwrap();
        assert_eq!(third.as_ref(), b"\\N\t\\N\n");
    }

    #[test]
    fn csv_quotes_commas_and_nulls() {
        let (schema, batch) = batch();
        let options = csv_options();
        assert_eq!(encode_header(&schema, &options).as_ref(), b"id,label\n");
        let first = encode_row(&batch, 0, &schema, &options, 1).unwrap();
        assert_eq!(first.as_ref(), b"1,a\tb\n");
        let second = encode_row(&batch, 1, &schema, &options, 1).unwrap();
        assert_eq!(second.as_ref(), b"2,\"x,y\"\n");
        let third = encode_row(&batch, 2, &schema, &options, 1).unwrap();
        assert_eq!(third.as_ref(), b",\n");
    }

    #[test]
    fn csv_quotes_a_value_equal_to_a_custom_null() {
        let (schema, batch) = batch();
        let mut options = csv_options();
        options.null = b"NULL".to_vec();
        let third = encode_row(&batch, 2, &schema, &options, 1).unwrap();
        assert_eq!(third.as_ref(), b"NULL,NULL\n");
    }

    #[test]
    fn floats_match_postgresql_text_and_extra_float_digits() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f4", DataType::Float32, true),
            Field::new("f8", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(1.0),
                    Some(f32::INFINITY),
                    None,
                ])),
                Arc::new(Float64Array::from(vec![Some(1.0e13), Some(-0.0), None])),
            ],
        )
        .unwrap();
        let options = text_options();
        assert_eq!(
            encode_row(&batch, 0, &schema, &options, 1)
                .unwrap()
                .as_ref(),
            b"1\t10000000000000\n"
        );
        assert_eq!(
            encode_row(&batch, 0, &schema, &options, -3)
                .unwrap()
                .as_ref(),
            b"1\t1e+13\n"
        );
        assert_eq!(
            encode_row(&batch, 1, &schema, &options, 1)
                .unwrap()
                .as_ref(),
            b"Infinity\t-0\n"
        );
        assert_eq!(
            encode_row(&batch, 2, &schema, &options, 1)
                .unwrap()
                .as_ref(),
            b"\\N\t\\N\n"
        );

        let floats: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(1.0),
            Some(f64::INFINITY),
            None,
        ]));
        let element = Field::new("item", DataType::Float64, true);
        assert_eq!(
            array_text(&floats, &element, 1).unwrap(),
            "{1,Infinity,NULL}"
        );
    }

    #[test]
    fn scalars_use_postgres_output_forms() {
        assert_eq!(bytea_text(&[0xde, 0xad]), "\\xdead");
        assert_eq!(decimal_text(123400, 4).unwrap(), "12.3400");
        assert_eq!(decimal_text(-5, 2).unwrap(), "-0.05");
        assert_eq!(timestamp_text(0, true).unwrap(), "1970-01-01 00:00:00+00");
    }
}
