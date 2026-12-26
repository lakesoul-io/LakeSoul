// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Read-only SQL status functions for subscriptions.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::memory::MemTable;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use lakesoul_metadata::{MetaDataClientRef, PooledClient, QueryType};
use rootcause::Report;

use super::mysql::catalog::MySqlOffset;
use super::source::parse_lsn;
use crate::session::PgIdentityConfig;

fn subscription_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("subscription_id", DataType::Utf8, false),
        Field::new("source_kind", DataType::Utf8, false),
        Field::new("slot_name", DataType::Utf8, false),
        Field::new("publication", DataType::Utf8, false),
        Field::new("source_url", DataType::Utf8, false),
        Field::new("enabled", DataType::Boolean, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("last_error", DataType::Utf8, true),
        Field::new("snapshot_mode", DataType::Utf8, false),
        Field::new("snapshot_state", DataType::Utf8, false),
        Field::new("snapshot_complete", DataType::Boolean, false),
        Field::new("snapshot_percent", DataType::Float64, true),
        Field::new("snapshot_rows_done", DataType::Int64, false),
        Field::new("snapshot_rows_estimated", DataType::Int64, true),
        Field::new("snapshot_bytes_done", DataType::Int64, false),
        Field::new("snapshot_bytes_estimated", DataType::Int64, true),
        Field::new("snapshot_tables_done", DataType::Int64, false),
        Field::new("snapshot_tables_total", DataType::Int64, false),
        Field::new(
            "snapshot_started_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "snapshot_completed_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "streaming_started_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("processed_position", DataType::Utf8, true),
        Field::new("source_position", DataType::Utf8, true),
        Field::new("lag_bytes", DataType::Int64, true),
        Field::new("lag_seconds", DataType::Float64, true),
        Field::new(
            "last_commit_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "last_applied_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "metrics_updated_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "updated_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
    ]))
}

fn table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("subscription_id", DataType::Utf8, false),
        Field::new("source_schema", DataType::Utf8, false),
        Field::new("source_table", DataType::Utf8, false),
        Field::new("target_namespace", DataType::Utf8, false),
        Field::new("target_table", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("snapshot_state", DataType::Utf8, false),
        Field::new("snapshot_percent", DataType::Float64, true),
        Field::new("snapshot_rows_done", DataType::Int64, false),
        Field::new("snapshot_rows_estimated", DataType::Int64, true),
        Field::new("snapshot_bytes_done", DataType::Int64, false),
        Field::new("snapshot_bytes_estimated", DataType::Int64, true),
        Field::new(
            "snapshot_started_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new(
            "snapshot_completed_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
        Field::new("data_position", DataType::Utf8, true),
        Field::new("lag_bytes", DataType::Int64, true),
        Field::new("last_error", DataType::Utf8, true),
        Field::new(
            "updated_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        ),
    ]))
}

#[derive(Debug, Clone)]
struct SubscriptionRow {
    subscription_id: String,
    source_kind: String,
    slot_name: String,
    publication: String,
    source_url: String,
    enabled: bool,
    state: String,
    last_error: Option<String>,
    streaming_started_at: Option<i64>,
    updated_at: Option<i64>,
    processed_lsn: u64,
    source_position: Option<String>,
    source_position_sampled_at: Option<i64>,
    lag_bytes: Option<i64>,
    last_commit_at: Option<i64>,
    last_applied_at: Option<i64>,
    mysql_stream_offset: Option<serde_json::Value>,
}

#[derive(Debug, Clone)]
struct TableRow {
    subscription_id: String,
    source_schema: String,
    source_table: String,
    target_namespace: String,
    target_table: String,
    state: String,
    snapshot_state: String,
    snapshot_mode: String,
    snapshot_rows_done: u64,
    snapshot_rows_estimated: Option<u64>,
    snapshot_bytes_done: u64,
    snapshot_bytes_estimated: Option<u64>,
    snapshot_started_at: Option<i64>,
    snapshot_completed_at: Option<i64>,
    data_lsn: u64,
    last_error: Option<String>,
    updated_at: Option<i64>,
    source_kind: String,
    subscription_state: String,
    source_position: Option<String>,
}

#[derive(Debug, Clone)]
struct SubscriptionStatusRow {
    row: SubscriptionRow,
    source_url: String,
    snapshot_mode: String,
    snapshot_state: String,
    snapshot_complete: bool,
    snapshot_percent: Option<f64>,
    snapshot_rows_done: u64,
    snapshot_rows_estimated: Option<u64>,
    snapshot_bytes_done: u64,
    snapshot_bytes_estimated: Option<u64>,
    snapshot_tables_done: u64,
    snapshot_tables_total: u64,
    snapshot_started_at: Option<i64>,
    snapshot_completed_at: Option<i64>,
    processed_position: Option<String>,
    source_position: Option<String>,
    lag_bytes: Option<i64>,
    lag_seconds: Option<f64>,
    last_commit_at: Option<i64>,
    last_applied_at: Option<i64>,
    metrics_updated_at: Option<i64>,
}

#[derive(Debug, Clone)]
struct TableStatusRow {
    row: TableRow,
    snapshot_percent: Option<f64>,
    data_position: Option<String>,
    lag_bytes: Option<i64>,
}

pub(crate) struct SubscriptionsFunction {
    meta: MetaDataClientRef,
}

impl SubscriptionsFunction {
    pub(crate) fn new(meta: MetaDataClientRef) -> Self {
        Self { meta }
    }
}

impl fmt::Debug for SubscriptionsFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SubscriptionsFunction")
    }
}

impl TableFunctionImpl for SubscriptionsFunction {
    fn call_with_args(
        &self,
        args: TableFunctionArgs,
    ) -> DFResult<Arc<dyn TableProvider>> {
        let identity = identity(args.session())?;
        Ok(Arc::new(SubscriptionStatusTable {
            meta: Arc::clone(&self.meta),
            identity,
        }))
    }
}

pub(crate) struct SubscriptionTablesFunction {
    meta: MetaDataClientRef,
}

impl SubscriptionTablesFunction {
    pub(crate) fn new(meta: MetaDataClientRef) -> Self {
        Self { meta }
    }
}

impl fmt::Debug for SubscriptionTablesFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SubscriptionTablesFunction")
    }
}

impl TableFunctionImpl for SubscriptionTablesFunction {
    fn call_with_args(
        &self,
        args: TableFunctionArgs,
    ) -> DFResult<Arc<dyn TableProvider>> {
        let identity = identity(args.session())?;
        Ok(Arc::new(SubscriptionTableStatusTable {
            meta: Arc::clone(&self.meta),
            identity,
        }))
    }
}

fn identity(session: &dyn Session) -> DFResult<PgIdentityConfig> {
    let options = session.config().options();
    let identity = options
        .extensions
        .get::<PgIdentityConfig>()
        .ok_or_else(|| {
            DataFusionError::Plan(
                "this session has no PostgreSQL identity for subscription status"
                    .to_string(),
            )
        })?;
    if identity.user.is_empty() {
        return Err(DataFusionError::Plan(
            "this session has no PostgreSQL user for subscription status".to_string(),
        ));
    }
    Ok(identity.clone())
}

struct SubscriptionStatusTable {
    meta: MetaDataClientRef,
    identity: PgIdentityConfig,
}

impl fmt::Debug for SubscriptionStatusTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionStatusTable")
            .field("user", &self.identity.user)
            .field("database", &self.identity.database)
            .finish()
    }
}

#[async_trait::async_trait]
impl TableProvider for SubscriptionStatusTable {
    fn schema(&self) -> SchemaRef {
        subscription_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pool = metadata_pool(&self.meta).await?;
        let batch = if schema_installed(&pool).await? {
            let subscriptions = load_subscriptions(&pool, &self.identity).await?;
            let tables = load_tables(&pool, &self.identity).await?;
            let mut by_subscription: HashMap<String, Vec<TableRow>> = HashMap::new();
            for table in tables {
                by_subscription
                    .entry(table.subscription_id.clone())
                    .or_default()
                    .push(table);
            }
            subscription_batch(&subscriptions, &by_subscription)?
        } else {
            empty_batch(subscription_schema())?
        };
        let table = MemTable::try_new(subscription_schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

struct SubscriptionTableStatusTable {
    meta: MetaDataClientRef,
    identity: PgIdentityConfig,
}

impl fmt::Debug for SubscriptionTableStatusTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionTableStatusTable")
            .field("user", &self.identity.user)
            .field("database", &self.identity.database)
            .finish()
    }
}

#[async_trait::async_trait]
impl TableProvider for SubscriptionTableStatusTable {
    fn schema(&self) -> SchemaRef {
        table_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pool = metadata_pool(&self.meta).await?;
        let batch = if schema_installed(&pool).await? {
            let tables = load_tables(&pool, &self.identity).await?;
            table_batch(&tables)?
        } else {
            empty_batch(table_schema())?
        };
        let table = MemTable::try_new(table_schema(), vec![vec![batch]])?;
        table.scan(state, projection, filters, limit).await
    }
}

async fn metadata_pool(meta: &MetaDataClientRef) -> DFResult<PooledClient> {
    let pool = meta.pooled_client();
    Ok(pool.lock().await.clone())
}

async fn schema_installed(pool: &PooledClient) -> DFResult<bool> {
    let row = pool
        .query_opt(
            "select to_regclass('subscription.subscriptions') is not null",
            QueryType::RO,
            &[],
        )
        .await
        .map_err(status_error)?;
    Ok(row.map(|row| row.get(0)).unwrap_or(false))
}

fn status_error(error: impl fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!("read subscription status: {error}"))
}

fn visibility_clause(alias: &str, rbac: bool) -> String {
    if rbac {
        format!(
            "where lakesoul_subscription_privilege({alias}.subscription_id, $1) = 'rw'"
        )
    } else {
        String::new()
    }
}

async fn load_subscriptions(
    pool: &PooledClient,
    identity: &PgIdentityConfig,
) -> DFResult<Vec<SubscriptionRow>> {
    let rbac = identity.domain.is_some();
    let sql = format!(
        "select s.subscription_id, s.source_kind, s.slot_name, s.publication, \
                s.source_url, s.enabled, s.state, s.last_error, \
                s.streaming_started_at, s.updated_at, p.processed_lsn::text, \
                p.source_position, p.source_position_sampled_at, p.lag_bytes, \
                p.last_commit_at, p.last_applied_at, m.stream_offset \
         from subscription.subscriptions s \
         left join subscription.progress p on p.subscription_id = s.subscription_id \
         left join subscription.mysql_state m on m.subscription_id = s.subscription_id \
         {} order by s.subscription_id",
        visibility_clause("s", rbac)
    );
    let rows = if rbac {
        pool.query(&sql, QueryType::RO, &[&identity.user])
            .await
            .map_err(status_error)?
    } else {
        pool.query(&sql, QueryType::RO, &[])
            .await
            .map_err(status_error)?
    };
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let processed: Option<String> = row.get(10);
        let processed_lsn = processed
            .as_deref()
            .map(parse_lsn_text)
            .transpose()
            .map_err(status_error)?
            .unwrap_or(0);
        let lag_bytes: Option<i64> = row.get(13);
        result.push(SubscriptionRow {
            subscription_id: row.get(0),
            source_kind: row.get(1),
            slot_name: row.get(2),
            publication: row.get(3),
            source_url: row.get(4),
            enabled: row.get(5),
            state: row.get(6),
            last_error: row.get(7),
            streaming_started_at: row.get(8),
            updated_at: row.get(9),
            processed_lsn,
            source_position: row.get(11),
            source_position_sampled_at: row.get(12),
            lag_bytes,
            last_commit_at: row.get(14),
            last_applied_at: row.get(15),
            mysql_stream_offset: row.get(16),
        });
    }
    Ok(result)
}

async fn load_tables(
    pool: &PooledClient,
    identity: &PgIdentityConfig,
) -> DFResult<Vec<TableRow>> {
    let rbac = identity.domain.is_some();
    let sql = format!(
        "select t.subscription_id, t.source_schema, t.source_table, \
                t.target_namespace, t.target_table, t.state, t.snapshot_state, \
                t.snapshot_mode, t.snapshot_rows_done, t.snapshot_rows_estimated, \
                t.snapshot_bytes_done, t.snapshot_bytes_estimated, \
                t.snapshot_started_at, t.snapshot_completed_at, t.data_lsn::text, \
                t.last_error, t.updated_at, s.source_kind, s.state, p.source_position \
         from subscription.tables t \
         join subscription.subscriptions s on s.subscription_id = t.subscription_id \
         left join subscription.progress p on p.subscription_id = t.subscription_id \
         {} order by t.subscription_id, t.source_schema, t.source_table",
        visibility_clause("t", rbac)
    );
    let rows = if rbac {
        pool.query(&sql, QueryType::RO, &[&identity.user])
            .await
            .map_err(status_error)?
    } else {
        pool.query(&sql, QueryType::RO, &[])
            .await
            .map_err(status_error)?
    };
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let data_lsn_text: String = row.get(14);
        let data_lsn = parse_lsn_text(&data_lsn_text).map_err(status_error)?;
        let rows_done: i64 = row.get(8);
        let rows_est: Option<i64> = row.get(9);
        let bytes_done: i64 = row.get(10);
        let bytes_est: Option<i64> = row.get(11);
        result.push(TableRow {
            subscription_id: row.get(0),
            source_schema: row.get(1),
            source_table: row.get(2),
            target_namespace: row.get(3),
            target_table: row.get(4),
            state: row.get(5),
            snapshot_state: row.get(6),
            snapshot_mode: row.get(7),
            snapshot_rows_done: u64::try_from(rows_done).unwrap_or(0),
            snapshot_rows_estimated: rows_est.and_then(|v| u64::try_from(v).ok()),
            snapshot_bytes_done: u64::try_from(bytes_done).unwrap_or(0),
            snapshot_bytes_estimated: bytes_est.and_then(|v| u64::try_from(v).ok()),
            snapshot_started_at: row.get(12),
            snapshot_completed_at: row.get(13),
            data_lsn,
            last_error: row.get(15),
            updated_at: row.get(16),
            source_kind: row.get(17),
            subscription_state: row.get(18),
            source_position: row.get(19),
        });
    }
    Ok(result)
}

fn parse_lsn_text(value: &str) -> Result<u64, Report> {
    value
        .parse::<u64>()
        .map_err(|error| rootcause::report!("invalid LSN {value:?}: {error}"))
}

fn format_lsn(value: u64) -> String {
    format!("{:X}/{:X}", value >> 32, value & 0xffff_ffff)
}

fn snapshot_percent(
    state: &str,
    rows_done: u64,
    rows_estimated: Option<u64>,
    bytes_done: u64,
    bytes_estimated: Option<u64>,
) -> Option<f64> {
    match state {
        "done" => Some(100.0),
        "pending" => Some(0.0),
        "copying" => {
            let raw = if let Some(estimated) = rows_estimated.filter(|value| *value > 0) {
                rows_done as f64 * 100.0 / estimated as f64
            } else {
                let estimated = bytes_estimated.filter(|value| *value > 0)?;
                bytes_done as f64 * 100.0 / estimated as f64
            };
            Some((raw.clamp(0.0, 99.9) * 100.0).round() / 100.0)
        }
        _ => None,
    }
}

struct SnapshotSummary {
    snapshot_mode: String,
    snapshot_state: String,
    snapshot_complete: bool,
    snapshot_percent: Option<f64>,
    rows_done: u64,
    rows_estimated: Option<u64>,
    bytes_done: u64,
    bytes_estimated: Option<u64>,
    tables_done: u64,
    tables_total: u64,
    started_at: Option<i64>,
    completed_at: Option<i64>,
}

fn summarize_snapshot(tables: &[&TableRow]) -> SnapshotSummary {
    if tables.is_empty() {
        return SnapshotSummary {
            snapshot_mode: "none".to_string(),
            snapshot_state: "pending".to_string(),
            snapshot_complete: false,
            snapshot_percent: None,
            rows_done: 0,
            rows_estimated: None,
            bytes_done: 0,
            bytes_estimated: None,
            tables_done: 0,
            tables_total: 0,
            started_at: None,
            completed_at: None,
        };
    }
    let snapshot_mode = tables[0].snapshot_mode.clone();
    let tables_done = tables
        .iter()
        .filter(|table| table.snapshot_state == "done")
        .count() as u64;
    let tables_total = tables.len() as u64;
    let all_done = tables_done == tables_total || snapshot_mode == "none";
    let failed = tables.iter().any(|table| table.snapshot_state == "failed");
    let copying = tables.iter().any(|table| table.snapshot_state == "copying");
    let snapshot_state = if all_done {
        "done"
    } else if failed {
        "failed"
    } else if copying {
        "copying"
    } else {
        "pending"
    }
    .to_string();
    let snapshot_complete = all_done;
    let rows_done: u64 = tables.iter().map(|table| table.snapshot_rows_done).sum();
    let bytes_done: u64 = tables.iter().map(|table| table.snapshot_bytes_done).sum();
    let effective_rows: Vec<Option<u64>> = tables
        .iter()
        .map(|table| {
            table.snapshot_rows_estimated.or_else(|| {
                (table.snapshot_state == "done").then_some(table.snapshot_rows_done)
            })
        })
        .collect();
    let rows_estimated = effective_rows
        .iter()
        .copied()
        .collect::<Option<Vec<_>>>()
        .map(|values| values.into_iter().sum());
    let effective_bytes: Vec<Option<u64>> = tables
        .iter()
        .map(|table| {
            table.snapshot_bytes_estimated.or_else(|| {
                (table.snapshot_state == "done").then_some(table.snapshot_bytes_done)
            })
        })
        .collect();
    let bytes_estimated = effective_bytes
        .iter()
        .copied()
        .collect::<Option<Vec<_>>>()
        .map(|values| values.into_iter().sum());
    let snapshot_percent = if snapshot_complete {
        Some(100.0)
    } else if failed {
        None
    } else if rows_estimated.is_some_and(|estimated| estimated > 0) {
        let estimated = rows_estimated.unwrap_or(0);
        Some(
            ((rows_done as f64 * 100.0 / estimated as f64).clamp(0.0, 99.9) * 100.0)
                .round()
                / 100.0,
        )
    } else if bytes_estimated.is_some_and(|estimated| estimated > 0) {
        let estimated = bytes_estimated.unwrap_or(0);
        Some(
            ((bytes_done as f64 * 100.0 / estimated as f64).clamp(0.0, 99.9) * 100.0)
                .round()
                / 100.0,
        )
    } else {
        None
    };
    let started_at = tables
        .iter()
        .filter_map(|table| table.snapshot_started_at)
        .min();
    let completed_at = if snapshot_complete {
        tables
            .iter()
            .filter_map(|table| table.snapshot_completed_at)
            .max()
    } else {
        None
    };
    SnapshotSummary {
        snapshot_mode,
        snapshot_state,
        snapshot_complete,
        snapshot_percent,
        rows_done,
        rows_estimated,
        bytes_done,
        bytes_estimated,
        tables_done,
        tables_total,
        started_at,
        completed_at,
    }
}

fn subscription_status_rows(
    subscriptions: &[SubscriptionRow],
    tables: &HashMap<String, Vec<TableRow>>,
) -> Vec<SubscriptionStatusRow> {
    subscriptions
        .iter()
        .map(|subscription| {
            let table_rows = tables
                .get(&subscription.subscription_id)
                .map(|rows| rows.iter().collect::<Vec<_>>())
                .unwrap_or_default();
            let summary = summarize_snapshot(&table_rows);
            let processed_position = if subscription.source_kind == "mysql" {
                subscription
                    .mysql_stream_offset
                    .as_ref()
                    .and_then(|value| MySqlOffset::from_json(value).ok())
                    .map(|offset| format!("{}:{}", offset.binlog_file, offset.binlog_pos))
            } else {
                Some(format_lsn(subscription.processed_lsn))
            };
            let streaming = subscription.state == "streaming";
            let lag_seconds = if streaming {
                match (subscription.last_commit_at, subscription.last_applied_at) {
                    (Some(commit), Some(applied)) => {
                        Some((applied - commit).max(0) as f64 / 1000.0)
                    }
                    _ => None,
                }
            } else {
                None
            };
            SubscriptionStatusRow {
                row: subscription.clone(),
                source_url: super::redacted_source_url(&subscription.source_url),
                snapshot_mode: summary.snapshot_mode,
                snapshot_state: summary.snapshot_state,
                snapshot_complete: summary.snapshot_complete,
                snapshot_percent: summary.snapshot_percent,
                snapshot_rows_done: summary.rows_done,
                snapshot_rows_estimated: summary.rows_estimated,
                snapshot_bytes_done: summary.bytes_done,
                snapshot_bytes_estimated: summary.bytes_estimated,
                snapshot_tables_done: summary.tables_done,
                snapshot_tables_total: summary.tables_total,
                snapshot_started_at: summary.started_at,
                snapshot_completed_at: summary.completed_at,
                processed_position,
                source_position: subscription.source_position.clone(),
                lag_bytes: streaming.then_some(subscription.lag_bytes).flatten(),
                lag_seconds,
                last_commit_at: subscription.last_commit_at,
                last_applied_at: subscription.last_applied_at,
                metrics_updated_at: subscription.source_position_sampled_at,
            }
        })
        .collect()
}

fn subscription_batch(
    subscriptions: &[SubscriptionRow],
    tables: &HashMap<String, Vec<TableRow>>,
) -> DFResult<RecordBatch> {
    let rows = subscription_status_rows(subscriptions, tables);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter(
            rows.iter()
                .map(|row| Some(row.row.subscription_id.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.source_kind.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.slot_name.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.publication.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.source_url.as_str())),
        )),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|row| Some(row.row.enabled)),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.state.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| row.row.last_error.clone()),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.snapshot_mode.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.snapshot_state.as_str())),
        )),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|row| Some(row.snapshot_complete)),
        )),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.snapshot_percent),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| Some(row.snapshot_rows_done as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.snapshot_rows_estimated.map(|v| v as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| Some(row.snapshot_bytes_done as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.snapshot_bytes_estimated.map(|v| v as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| Some(row.snapshot_tables_done as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| Some(row.snapshot_tables_total as i64)),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.snapshot_started_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.snapshot_completed_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.row.streaming_started_at),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| row.processed_position.clone()),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| row.source_position.clone()),
        )),
        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.lag_bytes))),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.lag_seconds),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.last_commit_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.last_applied_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.metrics_updated_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.row.updated_at),
        )),
    ];
    RecordBatch::try_new(subscription_schema(), columns).map_err(Into::into)
}

fn table_batch(tables: &[TableRow]) -> DFResult<RecordBatch> {
    let rows: Vec<TableStatusRow> = tables
        .iter()
        .map(|row| {
            let snapshot_percent = snapshot_percent(
                &row.snapshot_state,
                row.snapshot_rows_done,
                row.snapshot_rows_estimated,
                row.snapshot_bytes_done,
                row.snapshot_bytes_estimated,
            );
            let data_position =
                (row.source_kind == "postgres").then(|| format_lsn(row.data_lsn));
            let lag_bytes = if row.source_kind == "postgres"
                && row.subscription_state == "streaming"
            {
                row.source_position
                    .as_deref()
                    .and_then(|position| parse_lsn(position).ok())
                    .map(|source_lsn| {
                        i64::try_from(source_lsn.saturating_sub(row.data_lsn))
                            .unwrap_or(i64::MAX)
                    })
            } else {
                None
            };
            TableStatusRow {
                row: row.clone(),
                snapshot_percent,
                data_position,
                lag_bytes,
            }
        })
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter(
            rows.iter()
                .map(|row| Some(row.row.subscription_id.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.source_schema.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.source_table.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter()
                .map(|row| Some(row.row.target_namespace.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.target_table.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.state.as_str())),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| Some(row.row.snapshot_state.as_str())),
        )),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.snapshot_percent),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| Some(row.row.snapshot_rows_done as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.row.snapshot_rows_estimated.map(|v| v as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| Some(row.row.snapshot_bytes_done as i64)),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter()
                .map(|row| row.row.snapshot_bytes_estimated.map(|v| v as i64)),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.row.snapshot_started_at),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.row.snapshot_completed_at),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| row.data_position.clone()),
        )),
        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.lag_bytes))),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|row| row.row.last_error.clone()),
        )),
        Arc::new(TimestampMillisecondArray::from_iter(
            rows.iter().map(|row| row.row.updated_at),
        )),
    ];
    RecordBatch::try_new(table_schema(), columns).map_err(Into::into)
}

fn empty_batch(schema: SchemaRef) -> DFResult<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| arrow_array::new_empty_array(field.data_type()))
        .collect::<Vec<_>>();
    RecordBatch::try_new(schema, columns).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;

    use super::*;

    fn table_row(
        state: &str,
        snapshot_state: &str,
        rows_done: u64,
        rows_estimated: Option<u64>,
    ) -> TableRow {
        TableRow {
            subscription_id: "sub".to_string(),
            source_schema: "public".to_string(),
            source_table: "t".to_string(),
            target_namespace: "default".to_string(),
            target_table: "t".to_string(),
            state: state.to_string(),
            snapshot_state: snapshot_state.to_string(),
            snapshot_mode: "managed".to_string(),
            snapshot_rows_done: rows_done,
            snapshot_rows_estimated: rows_estimated,
            snapshot_bytes_done: 0,
            snapshot_bytes_estimated: None,
            snapshot_started_at: Some(10),
            snapshot_completed_at: (snapshot_state == "done").then_some(20),
            data_lsn: 0,
            last_error: None,
            updated_at: Some(20),
            source_kind: "postgres".to_string(),
            subscription_state: "snapshotting".to_string(),
            source_position: None,
        }
    }

    #[test]
    fn snapshot_percent_uses_rows_then_bytes_and_caps_at_99_9() {
        assert_eq!(
            snapshot_percent("copying", 50, Some(100), 0, None),
            Some(50.0)
        );
        assert_eq!(
            snapshot_percent("copying", 200, Some(100), 0, None),
            Some(99.9)
        );
        assert_eq!(
            snapshot_percent("copying", 0, None, 25, Some(100)),
            Some(25.0)
        );
        assert_eq!(snapshot_percent("copying", 0, None, 0, None), None);
        assert_eq!(snapshot_percent("done", 0, None, 0, None), Some(100.0));
        assert_eq!(snapshot_percent("pending", 0, None, 0, None), Some(0.0));
        assert_eq!(snapshot_percent("failed", 10, Some(100), 0, None), None);
    }

    #[test]
    fn subscription_snapshot_summary_aggregates_tables() {
        let done = table_row("snapshotting", "done", 100, Some(100));
        let copying = table_row("snapshotting", "copying", 50, Some(100));
        let summary = summarize_snapshot(&[&done, &copying]);
        assert_eq!(summary.snapshot_state, "copying");
        assert!(!summary.snapshot_complete);
        assert_eq!(summary.snapshot_percent, Some(75.0));
        assert_eq!(summary.tables_done, 1);
        assert_eq!(summary.tables_total, 2);

        let summary = summarize_snapshot(&[&done, &done]);
        assert_eq!(summary.snapshot_state, "done");
        assert!(summary.snapshot_complete);
        assert_eq!(summary.snapshot_percent, Some(100.0));

        let failed = table_row("snapshotting", "failed", 50, Some(100));
        let summary = summarize_snapshot(&[&done, &failed]);
        assert_eq!(summary.snapshot_state, "failed");
        assert_eq!(summary.snapshot_percent, None);
    }

    #[test]
    fn subscription_status_computes_lag_only_while_streaming() {
        let table = table_row("streaming", "done", 10, Some(10));
        let mut tables = HashMap::new();
        tables.insert("sub".to_string(), vec![table]);
        let subscription = SubscriptionRow {
            subscription_id: "sub".to_string(),
            source_kind: "postgres".to_string(),
            slot_name: "slot".to_string(),
            publication: "pub".to_string(),
            source_url: "postgresql://user:secret@db.internal:5432/app".to_string(),
            enabled: true,
            state: "streaming".to_string(),
            last_error: None,
            streaming_started_at: Some(100),
            updated_at: Some(200),
            processed_lsn: (0x16u64 << 32) | 0xB374D848,
            source_position: Some("16/B374D848".to_string()),
            source_position_sampled_at: Some(200),
            lag_bytes: Some(128),
            last_commit_at: Some(1_000),
            last_applied_at: Some(3_500),
            mysql_stream_offset: None,
        };
        let rows = subscription_status_rows(std::slice::from_ref(&subscription), &tables);
        assert_eq!(rows[0].lag_bytes, Some(128));
        assert_eq!(rows[0].lag_seconds, Some(2.5));
        assert_eq!(rows[0].processed_position.as_deref(), Some("16/B374D848"));

        let mut stopped = subscription;
        stopped.state = "stopped".to_string();
        let rows = subscription_status_rows(&[stopped], &tables);
        assert_eq!(rows[0].lag_bytes, None);
        assert_eq!(rows[0].lag_seconds, None);
    }

    #[test]
    fn table_status_computes_postgres_lag_and_ignores_mysql() {
        let mut pg = table_row("streaming", "done", 10, Some(10));
        pg.subscription_state = "streaming".to_string();
        pg.source_position = Some("0/100".to_string());
        pg.data_lsn = 0x40;
        let batch = table_batch(&[pg]).unwrap();
        let lag = batch
            .column(15)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(lag.value(0), 0x100 - 0x40);

        let mut mysql = table_row("streaming", "done", 10, Some(10));
        mysql.source_kind = "mysql".to_string();
        mysql.subscription_state = "streaming".to_string();
        mysql.source_position = Some("mysql-bin.000002:100".to_string());
        let batch = table_batch(&[mysql]).unwrap();
        let lag = batch
            .column(15)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(lag.is_null(0));
    }

    #[test]
    fn builds_subscription_batch_with_all_columns() {
        let table = table_row("streaming", "done", 10, Some(10));
        let mut tables = HashMap::new();
        tables.insert("sub".to_string(), vec![table]);
        let subscription = SubscriptionRow {
            subscription_id: "sub".to_string(),
            source_kind: "postgres".to_string(),
            slot_name: "slot".to_string(),
            publication: "pub".to_string(),
            source_url: "postgresql://user:secret@db.internal:5432/app".to_string(),
            enabled: true,
            state: "streaming".to_string(),
            last_error: None,
            streaming_started_at: Some(100),
            updated_at: Some(200),
            processed_lsn: 0x100,
            source_position: Some("0/100".to_string()),
            source_position_sampled_at: Some(200),
            lag_bytes: Some(0),
            last_commit_at: Some(1_000),
            last_applied_at: Some(2_000),
            mysql_stream_offset: None,
        };
        let batch = subscription_batch(&[subscription], &tables).unwrap();
        assert_eq!(batch.num_columns(), subscription_schema().fields().len());
        assert_eq!(batch.num_rows(), 1);
        let source_url = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(source_url.value(0), "postgresql://db.internal:5432/app");
        let percent = batch
            .column(11)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(percent.value(0), 100.0);
        let lag_seconds = batch
            .column(24)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(lag_seconds.value(0), 1.0);
    }

    #[test]
    fn formats_and_parses_lsn_positions() {
        let lsn = (0x16u64 << 32) | 0xB374D848;
        assert_eq!(format_lsn(lsn), "16/B374D848");
        assert_eq!(parse_lsn(&format_lsn(lsn)).unwrap(), lsn);
    }
}
