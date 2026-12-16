// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Per-batch LakeSoul sink and the shared writer primitives used by the
//! initial snapshot.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::MemoryPool;
use lakesoul_common::misc::SecretMap;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_io::writer::async_writer::FlushOutput;
use lakesoul_metadata_proto::entity::{
    CommitOp, DataCommitInfo, DataFileOp, FileOp, Uuid,
};
use rootcause::{bail, report};

use super::decode::KeyValue;
use super::plan::{RowState, TablePlan, commit_id_for};
use crate::Result;

/// Streaming batches are bounded by both `commit_rows` and this byte budget.
/// A TOAST payload can be large enough that 50,000 rows would otherwise pin
/// an unbounded amount of memory before the next commit.
pub const STREAM_BATCH_MAX_BYTES: usize = 64 * 1024 * 1024;

pub struct TableSink {
    pub plan: TablePlan,
    rows: HashMap<Vec<KeyValue>, RowState>,
    memory_pool: Arc<dyn MemoryPool>,
    buffered_bytes: usize,
}

impl TableSink {
    pub fn new(plan: TablePlan, memory_pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            plan,
            rows: HashMap::new(),
            memory_pool,
            buffered_bytes: 0,
        }
    }

    pub fn apply(&mut self, key: Vec<KeyValue>, state: RowState) {
        self.buffered_bytes += state.values.iter().map(scalar_size).sum::<usize>();
        self.rows.insert(key, state);
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Replace the plan after a target schema change. The caller must flush
    /// the sink first so no row state still references the old field layout.
    pub fn replace_plan(&mut self, plan: TablePlan) {
        debug_assert!(self.rows.is_empty());
        self.plan = plan;
    }

    pub fn pending_rows(&self) -> usize {
        self.rows.len()
    }

    pub fn should_flush(&self, max_rows: usize) -> bool {
        !self.rows.is_empty()
            && (self.pending_rows() >= max_rows
                || self.buffered_bytes >= STREAM_BATCH_MAX_BYTES)
    }

    /// Write and publish the batch. Returns the LSN that became durable, or
    /// `None` when the batch was empty.
    pub async fn flush(&mut self, batch_lsn: u64) -> Result<Option<u64>> {
        if self.rows.is_empty() {
            return Ok(None);
        }
        let row_count = self.rows.len();
        let states: Vec<&RowState> = self.rows.values().collect();
        let batch = build_batch(&self.plan.schema, self.plan.cdc_index, &states)?;
        let outputs = write_files(
            &self.plan.table,
            &self.plan.target_table,
            batch,
            &self.memory_pool,
        )
        .await?;
        commit_outputs(
            &self.plan.table,
            &self.plan.target_table,
            outputs,
            batch_lsn,
            row_count,
        )
        .await?;
        self.rows.clear();
        self.buffered_bytes = 0;
        Ok(Some(batch_lsn))
    }
}

/// Build a full-schema batch. `states` are in arbitrary order (the writer
/// sorts by primary key); the CDC column is filled from each row's operation.
pub(crate) fn build_batch(
    schema: &SchemaRef,
    cdc_index: usize,
    states: &[&RowState],
) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let scalars: Vec<ScalarValue> = states
            .iter()
            .map(|state| {
                if index == cdc_index {
                    ScalarValue::Utf8(Some(state.op.as_str().to_string()))
                } else {
                    state.values[index].clone()
                }
            })
            .collect();
        let array = ScalarValue::iter_to_array(scalars)
            .map_err(|error| report!("build target column {}: {error}", field.name()))?;
        columns.push(array);
    }
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| report!("build target batch: {error}"))
}

fn scalar_size(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(Some(value)) | ScalarValue::LargeUtf8(Some(value)) => {
            value.len()
        }
        ScalarValue::Binary(Some(value)) | ScalarValue::LargeBinary(Some(value)) => {
            value.len()
        }
        ScalarValue::Utf8View(Some(value)) => value.len(),
        _ => 16,
    }
}

pub(crate) async fn write_files(
    table: &LakeSoulTable,
    target_table: &str,
    batch: RecordBatch,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<FlushOutput>> {
    let mut writer = table
        .get_writer_with_memory_pool(SecretMap::new(), Arc::clone(memory_pool))
        .await
        .map_err(|error| report!("create LakeSoul writer for {target_table}: {error}"))?;
    const CHUNK_ROWS: usize = 8192;
    let mut offset = 0;
    while offset < batch.num_rows() {
        let length = CHUNK_ROWS.min(batch.num_rows() - offset);
        let chunk = batch.slice(offset, length);
        if let Err(error) = writer.write_record_batch(chunk).await {
            let _ = writer.abort_and_close().await;
            return Err(report!("write batch into {target_table}: {error}"));
        }
        offset += length;
    }
    writer
        .flush_and_close()
        .await
        .map_err(|error| report!("flush batch into {target_table}: {error}"))
}

pub(crate) async fn commit_outputs(
    table: &LakeSoulTable,
    target_table: &str,
    outputs: Vec<FlushOutput>,
    lsn: u64,
    row_count: usize,
) -> Result<()> {
    commit_outputs_with_id(
        table,
        target_table,
        outputs,
        commit_id_for(lsn),
        row_count,
        Some(lsn),
    )
    .await
}

/// Commit files with a caller-supplied commit id. The MySQL subscriber uses a
/// local sequence in `low`; PG keeps using `commit_outputs` above.
pub(crate) async fn commit_outputs_with_id(
    table: &LakeSoulTable,
    target_table: &str,
    outputs: Vec<FlushOutput>,
    commit_id: Uuid,
    row_count: usize,
    sequence: Option<u64>,
) -> Result<()> {
    let started = std::time::Instant::now();
    let table_info = table.table_info();
    let file_paths: Vec<String> = outputs
        .iter()
        .map(|output| output.file_path.clone())
        .collect();
    let mut files_by_partition: BTreeMap<String, Vec<DataFileOp>> = BTreeMap::new();
    for output in outputs {
        files_by_partition
            .entry(output.partition_desc.clone())
            .or_default()
            .push(DataFileOp {
                path: output.file_path.clone(),
                file_op: FileOp::Add.into(),
                size: output.object_meta.size as i64,
                file_exist_cols: output.file_exist_cols.join(","),
            });
    }
    if files_by_partition.is_empty() {
        bail!("target {target_table} produced no files for {row_count} rows");
    }
    let commits: Vec<DataCommitInfo> = files_by_partition
        .into_iter()
        .map(|(partition_desc, file_ops)| DataCommitInfo {
            table_id: table_info.table_id.clone(),
            partition_desc,
            pinned: false,
            commit_id: Some(commit_id),
            file_ops,
            commit_op: CommitOp::AppendCommit.into(),
            timestamp: chrono::Utc::now().timestamp_millis(),
            committed: false,
            domain: table_info.domain.clone(),
        })
        .collect();

    let ids: Vec<(String, uuid::Uuid)> = commits
        .iter()
        .map(|commit| {
            let id = commit.commit_id.expect("commit id assigned above");
            (
                commit.partition_desc.clone(),
                uuid::Uuid::from_u64_pair(id.high, id.low),
            )
        })
        .collect();
    if let Err(error) = table.client().commit_data_commit_infos(commits).await {
        let error = report!(
            "commit {row_count} rows into {target_table} at sequence \
             {sequence:?}: {error}"
        );
        if commit_is_definitely_unpublished(table, &table_info.table_id, &ids).await {
            let mut cleanup_errors = Vec::new();
            if let Err(cleanup) = table
                .client()
                .delete_staged_data_commit_infos(&table_info.table_id, &ids)
                .await
            {
                cleanup_errors.push(format!("delete staged metadata: {cleanup}"));
            }
            if let Err(cleanup) = table.remove_unreferenced_files(&file_paths).await {
                cleanup_errors.push(format!("delete unreferenced files: {cleanup}"));
            }
            if !cleanup_errors.is_empty() {
                return Err(report!("{error}; {}", cleanup_errors.join("; ")));
            }
        }
        return Err(error);
    }

    tracing::info!(
        table = %target_table,
        rows = row_count,
        sequence = sequence.unwrap_or(0),
        elapsed_ms = started.elapsed().as_millis(),
        "published subscription batch"
    );
    Ok(())
}

/// Whether every commit id of this batch is definitely absent from the
/// target's published metadata. A query failure is treated as unknown so the
/// files are never deleted when publication may have succeeded.
async fn commit_is_definitely_unpublished(
    table: &LakeSoulTable,
    table_id: &str,
    ids: &[(String, uuid::Uuid)],
) -> bool {
    let primary = table.client().primary_only().await;
    for (partition_desc, commit_id) in ids {
        match primary
            .get_single_data_commit_info(table_id, partition_desc, &commit_id.to_string())
            .await
        {
            Ok(Some(info)) if info.committed => return false,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    use arrow_schema::{DataType, Field, Schema};
    use chrono::{DateTime, Utc};
    use lakesoul_common::ser::arrow_java::schema_to_metadata_parts;
    use lakesoul_metadata::{
        MetaDataClient, PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env,
    };
    use lakesoul_metadata_proto::entity::TableInfo;
    use object_store::ObjectMeta;

    use crate::subscribe::plan::commit_id_for;

    #[tokio::test]
    async fn definite_subscription_failure_cleans_staged_rows_and_files() -> Result<()> {
        let client = Arc::new(
            MetaDataClient::from_env()
                .await
                .map_err(|error| report!("create metadata client: {error}"))?,
        );
        let suffix = uuid::Uuid::new_v4().simple();
        let table_name = format!("sub_sink_retry_{suffix}");
        let table_id = format!("table_{suffix}");
        let dir = tempfile::tempdir()?;
        let table_path = format!("file://{}", dir.path().display());
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let (table_schema, schema_ipc, schema_hash) = schema_to_metadata_parts(&schema);
        client
            .create_table(TableInfo {
                table_id: table_id.clone(),
                table_name: table_name.clone(),
                table_namespace: "default".to_string(),
                table_path: table_path.clone(),
                table_schema,
                table_schema_arrow_ipc: schema_ipc,
                table_schema_arrow_ipc_json_hash: schema_hash,
                properties: "{}".to_string(),
                partitions: ";".to_string(),
                domain: "public".to_string(),
                pg_schema: "public".to_string(),
                ..Default::default()
            })
            .await
            .map_err(|error| report!("create target table: {error}"))?;
        let table = LakeSoulTable::for_namespace_and_name(
            "default",
            &table_name,
            Some(Arc::clone(&client)),
        )
        .await
        .map_err(|error| report!("load target table: {error:?}"))?;

        let config: tokio_postgres::Config =
            pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)
                .map_err(|error| report!("read metadata config: {error}"))?
                .parse()?;
        let (pg, connection) = config.connect(tokio_postgres::NoTls).await?;
        let connection_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let fault = format!("sub_sink_retry_{suffix}");
        pg.batch_execute(&format!(
            "
            CREATE FUNCTION public.{fault}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                IF NEW.table_id = '{table_id}' THEN
                    RAISE EXCEPTION USING MESSAGE = 'injected subscription commit failure';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER {fault} BEFORE INSERT ON public.partition_info
                FOR EACH ROW EXECUTE FUNCTION public.{fault}();"
        ))
        .await?;

        let file = dir.path().join("data.parquet");
        std::fs::write(&file, b"data")?;
        let file_path = format!("file://{}", file.display());
        let output = FlushOutput {
            partition_desc: "p1".to_string(),
            file_path: file_path.clone(),
            object_meta: ObjectMeta {
                location: object_store::path::Path::from(file_path.as_str()),
                last_modified: DateTime::<Utc>::from(SystemTime::UNIX_EPOCH),
                size: 4,
                e_tag: None,
                version: None,
            },
            file_exist_cols: vec!["id".to_string()],
            row_count: 1,
            other_info: HashMap::new(),
        };
        let result = commit_outputs_with_id(
            &table,
            &table_name,
            vec![output],
            commit_id_for(42),
            1,
            Some(42),
        )
        .await;
        let staged: i64 = pg
            .query_one(
                "SELECT count(*) FROM public.data_commit_info WHERE table_id = $1",
                &[&table_id],
            )
            .await?
            .get(0);
        let partitions: i64 = pg
            .query_one(
                "SELECT count(*) FROM public.partition_info WHERE table_id = $1",
                &[&table_id],
            )
            .await?
            .get(0);
        let _ = pg
            .batch_execute(&format!(
                "DROP TRIGGER {fault} ON public.partition_info; \
                 DROP FUNCTION public.{fault}();"
            ))
            .await;
        drop(pg);
        connection_task.abort();
        let _ = client.drop_table(&table_name, "default").await;

        let error = result.expect_err("injected publication failure must fail");
        assert!(
            format!("{error:?}").contains("injected subscription commit failure"),
            "unexpected error: {error:?}"
        );
        assert_eq!(partitions, 0, "failed commit published partition rows");
        assert_eq!(staged, 0, "failed commit left staged data commits");
        assert!(!file.exists(), "failed commit left an unreferenced file");
        Ok(())
    }
}
