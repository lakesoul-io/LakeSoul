// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Real Vortex pending-input estimates and optional microbatch worker admission.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Float32Builder, Int64Array, ListBuilder, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config, vector_maintenance, vector_microbatch,
    vector_worker,
};
use lakesoul_metadata::index_source::canonical_source_path;
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceRequest, VectorMicrobatchCandidate,
    VectorMicrobatchPolicy,
};
use lakesoul_metadata::{MetaDataClientRef, VectorBatchMetadata};
use rootcause::Report;

type Result<T> = std::result::Result<T, Report>;
const DIM: usize = 8;

fn rows(values: &[(i64, Option<f32>)]) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for (_, value) in values {
        if let Some(value) = value {
            for _ in 0..DIM {
                vectors.values().append_value(*value);
            }
        }
        vectors.append(value.is_some());
    }
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "vec",
                DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
                true,
            ),
            Field::new("payload", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(
                values.iter().map(|v| v.0).collect::<Vec<_>>(),
            )),
            Arc::new(vectors.finish()),
            Arc::new(Int64Array::from(
                values.iter().map(|v| v.0).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

struct Fixture {
    _root: tempfile::TempDir,
    client: MetaDataClientRef,
    ctx: Arc<SessionContext>,
    table: LakeSoulTable,
    table_id: String,
    table_path: String,
    name: String,
}

fn rows_in_partition(part: i64, values: &[(i64, Option<f32>)]) -> RecordBatch {
    let base = rows(values);
    let mut fields = base.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("part", DataType::Int64, false)));
    let mut columns = base.columns().to_vec();
    columns.push(Arc::new(Int64Array::from(vec![part; base.num_rows()])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

impl Fixture {
    async fn new() -> Result<Self> {
        Self::with_range_partitions(&[]).await
    }

    async fn with_range_partitions(parts: &[i64]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let client = Arc::new(MetaDataClient::from_env().await?);
        let ctx = create_lakesoul_session_ctx_with_config(
            client.clone(),
            &CoreArgs::default(),
            create_lakesoul_session_config()?.with_batch_size(256),
        )?;
        let name = format!("microbatch_inputs_{}", uuid::Uuid::new_v4().simple());
        let location = root.path().join(&name);
        let config = serde_json::json!([{"column":"vec","dim":DIM,"nlist":4,"total_bits":7,"metric":"L2","rebuild_mode":"none","gc_enabled":false}]);
        let (column, partition) = if parts.is_empty() {
            ("", "")
        } else {
            (", part BIGINT NOT NULL", " PARTITIONED BY (part)")
        };
        ctx.sql(&format!("CREATE EXTERNAL TABLE \"lakesoul\".default.{name} (id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[], payload BIGINT{column}) STORED AS LAKESOUL{partition} LOCATION '{}' OPTIONS ('vector_index_columns' '{config}', 'hashBucketNum' '1', 'file_format' 'vortex', 'vector_index_maintenance' 'deferred', 'vector_maintenance' '{{\"mode\":\"balanced\"}}')", location.display())).await?.collect().await?;
        let mut info = client
            .get_table_info_by_table_name(&name, "default")
            .await?
            .unwrap();
        let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        properties["vector_index_maintenance"] = serde_json::json!("deferred");
        properties["vector_maintenance"] = serde_json::json!({"mode":"balanced"});
        let updated = properties.to_string();
        assert!(
            client
                .update_table_properties_if_unchanged(
                    &info.table_id,
                    &info.properties,
                    &updated
                )
                .await?
        );
        info.properties = updated;
        let table = LakeSoulTable::try_new_with_client_and_table_info(
            client.clone(),
            info.clone(),
        )
        .await?;
        let base = (0..64)
            .map(|id| (id, Some(1.0 + id as f32)))
            .collect::<Vec<_>>();
        if parts.is_empty() {
            table.execute_upsert(rows(&base)).await?;
        } else {
            for &part in parts {
                table.execute_upsert(rows_in_partition(part, &base)).await?;
            }
        }
        let built = vector_maintenance::maintain_verified_vector_indexes(
            &client,
            &info.table_id,
            &["id".to_owned()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!(built.published, parts.len().max(1));
        // Initial one-segment clusters have no physical debt. Acknowledge only
        // the pre-existing CONSO action, never Native DATA or a source watermark.
        for partition in client
            .vector_batch_metadata(&info.table_id)
            .await?
            .unwrap()
            .partitions
        {
            if let Some(claim) = client
                .claim_maintenance_actions_for_partition(
                    "microbatch-initial-no-debt",
                    &info.table_id,
                    &partition.partition_desc,
                    Duration::from_secs(120),
                    MaintenanceActions::CONSOLIDATE,
                )
                .await?
            {
                assert!(
                    client
                        .complete_vector_actions(
                            &claim,
                            MaintenanceActions::CONSOLIDATE,
                            false,
                        )
                        .await?
                );
            }
        }
        Ok(Self {
            _root: root,
            client,
            ctx,
            table,
            table_id: info.table_id,
            table_path: info.table_path,
            name,
        })
    }

    async fn snapshot(&self) -> Result<VectorBatchMetadata> {
        Ok(self
            .client
            .vector_batch_metadata(&self.table_id)
            .await?
            .unwrap())
    }

    async fn enqueue(&self) -> Result<Vec<VectorMicrobatchCandidate>> {
        let source = self.snapshot().await?;
        self.client
            .enqueue_vector_microbatch(&MaintenanceRequest::new(
                &self.table_id,
                "-5",
                source.partitions[0].version,
                0,
                MaintenanceActions::INDEX_CATCHUP,
                0,
            )?)
            .await?;
        Ok(self
            .client
            .vector_microbatch_candidates(Some(&self.table_id), 16)
            .await?)
    }

    async fn run(
        &self,
        policy: VectorMicrobatchPolicy,
    ) -> Result<vector_worker::VectorWorkerReport> {
        let config = vector_worker::VectorWorkerConfig {
            table_id: Some(self.table_id.clone()),
            bounded_consolidation: true,
            microbatch: Some(policy),
            ..Default::default()
        };
        vector_worker::run_vector_maintenance_once(
            self.client.clone(),
            "microbatch-inputs-worker",
            HashMap::new(),
            &config,
        )
        .await
    }

    async fn cleanup(self) -> Result<()> {
        self.client
            .delete_table_by_table_id_cascade(&self.table_id, &self.table_path)
            .await?;
        Ok(())
    }
}

fn same_native(left: &VectorBatchMetadata, right: &VectorBatchMetadata) {
    assert_eq!(left.table_info, right.table_info);
    assert_eq!(left.partitions, right.partitions);
    assert_eq!(left.data_files, right.data_files);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_pending_vortex_rows_trigger_without_counting_versions_or_distinct_keys()
-> Result<()> {
    let fixture = Fixture::new().await?;
    let before = fixture.snapshot().await?;
    fixture
        .table
        .execute_upsert(rows(&[(0, Some(100.0)), (64, Some(0.5))]))
        .await?;
    fixture
        .table
        .execute_upsert(rows(&[(0, None), (65, Some(0.25))]))
        .await?;
    let source = fixture.snapshot().await?;
    assert_eq!(
        source.partitions[0].version - before.partitions[0].version,
        2
    );
    let candidates = fixture.enqueue().await?;
    assert_eq!(candidates.len(), 1);
    let mut policy = VectorMicrobatchPolicy {
        min_rows: Some(5),
        min_bytes: None,
        max_wait: Duration::from_secs(60),
    };
    let estimates = vector_microbatch::estimate_candidates(
        &fixture.client,
        &HashMap::new(),
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(estimates.len(), 1);
    assert_eq!(
        estimates[0].pending_rows,
        Some(4),
        "physical two-file input contains four rows, even though key0 repeats"
    );
    let pending_bytes = source
        .data_files
        .iter()
        .filter(|file| !before.data_files.iter().any(|old| old.path == file.path))
        .map(|file| u64::try_from(file.size).unwrap())
        .sum::<u64>();
    assert_eq!(estimates[0].pending_bytes, Some(pending_bytes));
    let waiting = fixture.run(policy.clone()).await?;
    assert_eq!((waiting.claimed, waiting.microbatch_waiting), (0, 1));
    assert!(
        fixture
            .client
            .maintenance_status(&fixture.table_id, "-5")
            .await?
            .unwrap()
            .lease_owner
            .is_none()
    );
    policy.min_rows = Some(4);
    let published = fixture.run(policy).await?;
    assert_eq!(published.catchup.delta, 1);
    same_native(&source, &fixture.snapshot().await?);
    let truth = fixture.ctx.sql(&format!("SELECT id FROM \"lakesoul\".default.{} ORDER BY array_distance(vec, ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]) LIMIT 1", fixture.name)).await?.collect().await?;
    assert_eq!(
        truth[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        65
    );
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_pending_bytes_trigger_with_row_estimation_disabled() -> Result<()> {
    let fixture = Fixture::new().await?;
    fixture
        .table
        .execute_upsert(rows(&[(0, Some(100.0)), (64, Some(0.5))]))
        .await?;
    let source = fixture.snapshot().await?;
    let candidates = fixture.enqueue().await?;
    let mut policy = VectorMicrobatchPolicy {
        min_rows: None,
        min_bytes: Some(u64::MAX),
        max_wait: Duration::from_secs(60),
    };
    let estimates = vector_microbatch::estimate_candidates(
        &fixture.client,
        &HashMap::new(),
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(estimates[0].pending_rows, None);
    let bytes = estimates[0]
        .pending_bytes
        .expect("known stored pending bytes");
    assert!(bytes > 0);
    assert_eq!(fixture.run(policy.clone()).await?.microbatch_waiting, 1);
    policy.min_bytes = Some(bytes);
    assert_eq!(fixture.run(policy).await?.catchup.delta, 1);
    same_native(&source, &fixture.snapshot().await?);
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_column_input_executes_without_an_undercounted_suffix_estimate()
-> Result<()> {
    let fixture = Fixture::new().await?;
    let partial = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![0])),
            Arc::new(Int64Array::from(vec![999])),
        ],
    )?;
    fixture.table.execute_upsert(partial).await?;
    let source = fixture.snapshot().await?;
    assert!(
        source
            .data_files
            .iter()
            .any(|file| !file.file_exist_cols.split(',').any(|name| name == "vec"))
    );
    let candidates = fixture.enqueue().await?;
    let policy = VectorMicrobatchPolicy {
        min_rows: Some(u64::MAX),
        min_bytes: Some(u64::MAX),
        max_wait: Duration::from_secs(60),
    };
    let estimates = vector_microbatch::estimate_candidates(
        &fixture.client,
        &HashMap::new(),
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(
        (estimates[0].pending_rows, estimates[0].pending_bytes),
        (None, None)
    );
    let bounded = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &HashMap::new(),
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(bounded, estimates);
    let native_files = source
        .data_files
        .iter()
        .map(|file| {
            let path = canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(path)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let report = fixture.run(policy).await?;
    assert_eq!(
        report.claimed, 1,
        "unknown enabled estimates execute immediately"
    );
    assert_eq!(report.catchup.published, 1);
    same_native(&source, &fixture.snapshot().await?);
    for (path, bytes) in native_files {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_suffix_keeps_physical_estimates_at_256_and_257_files() -> Result<()> {
    let fixture = Fixture::new().await?;
    for revision in 0..254 {
        fixture
            .table
            .execute_upsert(rows(&[(0, Some(100.0 + revision as f32))]))
            .await?;
    }
    let base_report = vector_maintenance::maintain_verified_vector_indexes(
        &fixture.client,
        &fixture.table_id,
        &["id".into()],
        &HashMap::new(),
    )
    .await?;
    assert_eq!(base_report.published, 1, "{base_report:?}");
    let base = fixture.snapshot().await?;
    assert_eq!(base.data_files.len(), 255);

    let options = HashMap::new();
    let policy = VectorMicrobatchPolicy {
        min_rows: Some(4),
        min_bytes: None,
        max_wait: Duration::from_secs(60),
    };
    fixture
        .table
        .execute_upsert(rows(&[(0, Some(600.0)), (64, Some(0.5))]))
        .await?;
    let first = fixture.snapshot().await?;
    assert_eq!(first.data_files.len(), 256);
    let candidates = fixture.enqueue().await?;
    assert_eq!(candidates.len(), 1);
    let original = vector_microbatch::estimate_candidates(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    let bounded = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(bounded, original);
    assert_eq!(bounded[0].pending_rows, Some(2));
    assert_eq!(
        bounded[0].pending_bytes,
        Some(first.data_files[255].size as u64)
    );

    fixture
        .table
        .execute_upsert(rows(&[(0, None), (65, Some(0.25))]))
        .await?;
    let second = fixture.snapshot().await?;
    assert_eq!(second.data_files.len(), 257);
    assert!(second.data_files.starts_with(&first.data_files));
    assert_eq!(second.partitions[0].version, base.partitions[0].version + 2);
    let stale = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(
        (stale[0].pending_rows, stale[0].pending_bytes),
        (None, None)
    );
    let candidates = fixture.enqueue().await?;
    let original = vector_microbatch::estimate_candidates(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(
        (original[0].pending_rows, original[0].pending_bytes),
        (None, None)
    );
    let bounded = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(bounded[0].pending_rows, Some(4));
    let expected_bytes = second.data_files[255..]
        .iter()
        .map(|file| file.size as u64)
        .sum();
    assert_eq!(bounded[0].pending_bytes, Some(expected_bytes));

    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(fixture.table_id.clone()),
        bounded_consolidation: true,
        microbatch: Some(policy),
        microbatch_bounded_suffix: true,
        ..Default::default()
    };
    let report = vector_worker::run_vector_maintenance_once(
        fixture.client.clone(),
        "bounded-suffix-file-count",
        options,
        &config,
    )
    .await?;
    assert_eq!(
        (
            report.microbatch_estimated,
            report.catchup.delta,
            report.failed
        ),
        (1, 1, 0),
        "{report:?}"
    );
    same_native(&second, &fixture.snapshot().await?);
    let table = &fixture.name;
    let results = fixture
        .ctx
        .sql(&format!(
            "SELECT id FROM \"lakesoul\".default.{table} \
         WHERE id = 0 AND vec IS NULL OR id = 65 AND vec IS NOT NULL ORDER BY id"
        ))
        .await?
        .collect()
        .await?;
    let ids = results
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [0, 65]);
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_suffix_rejects_a_rewritten_base_under_the_same_uuid() -> Result<()> {
    let fixture = Fixture::new().await?;
    let base = fixture.snapshot().await?;
    let head = base.index_views.values().next().unwrap().commit_id;
    let base_uuid = base.partitions[0].snapshot[0];
    let base_uuid = uuid::Uuid::from_u64_pair(base_uuid.high, base_uuid.low).to_string();
    fixture
        .table
        .execute_upsert(rows(&[(0, Some(42.0))]))
        .await?;
    let candidates = fixture.enqueue().await?;
    assert_eq!(candidates.len(), 1);
    let candidate = &candidates[0];
    let files = fixture
        .client
        .vector_microbatch_suffix(candidate, &[head])
        .await?
        .unwrap();
    assert_eq!(files.len(), 1);
    let current = fixture.snapshot().await?;
    assert_eq!(
        files[0].path,
        canonical_source_path(&current.data_files[1].path)?
    );

    // Corrupt only an owned fixture's historical descriptor, not its UUID or
    // current frontier. Restore it before checking the source or cleaning up.
    let pool = fixture.client.pooled_client().lock().await.clone();
    let change_path = "update public.data_commit_info set file_ops[1].path = $3 \
        where table_id = $1 and partition_desc = '-5' and commit_id = $2::text::uuid";
    let rewritten = format!(
        "{}/part-unproved_0.vortex",
        fixture.table_path.trim_end_matches('/')
    );
    assert_eq!(
        pool.execute(
            change_path,
            lakesoul_metadata::QueryType::RW,
            &[&fixture.table_id, &base_uuid, &rewritten]
        )
        .await?,
        1
    );
    let rejected = fixture
        .client
        .vector_microbatch_suffix(candidate, &[head])
        .await;
    assert_eq!(
        pool.execute(
            change_path,
            lakesoul_metadata::QueryType::RW,
            &[&fixture.table_id, &base_uuid, &base.data_files[0].path]
        )
        .await?,
        1
    );
    assert!(rejected?.is_none());

    // Additive descriptors alone are not evidence of an append-only version.
    // Keep the same UUIDs, paths and frontier, but make one intervening
    // version nonadditive, then restore the fixture before cleanup.
    let version = current.partitions[0].version;
    let operation = lakesoul_metadata_proto::entity::CommitOp::try_from(
        current.partitions[0].commit_op,
    )
    .unwrap()
    .as_str_name();
    assert!(matches!(operation, "AppendCommit" | "MergeCommit"));
    let change_op = "update public.partition_info set commit_op = $3 \
        where table_id = $1 and partition_desc = '-5' and version = $2";
    assert_eq!(
        pool.execute(
            change_op,
            lakesoul_metadata::QueryType::RW,
            &[&fixture.table_id, &version, &"CompactionCommit"]
        )
        .await?,
        1
    );
    let rejected = fixture
        .client
        .vector_microbatch_suffix(candidate, &[head])
        .await;
    assert_eq!(
        pool.execute(
            change_op,
            lakesoul_metadata::QueryType::RW,
            &[&fixture.table_id, &version, &operation]
        )
        .await?,
        1
    );
    assert!(rejected?.is_none());
    same_native(&current, &fixture.snapshot().await?);
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_suffix_waits_at_32_versions_and_executes_at_33() -> Result<()> {
    let fixture = Fixture::new().await?;
    for revision in 0..32 {
        fixture
            .table
            .execute_upsert(rows(&[(0, Some(1000.0 + revision as f32))]))
            .await?;
    }
    let options = HashMap::new();
    let policy = VectorMicrobatchPolicy {
        min_rows: Some(u64::MAX),
        min_bytes: Some(u64::MAX),
        max_wait: Duration::from_secs(60),
    };
    let candidates = fixture.enqueue().await?;
    assert_eq!(candidates.len(), 1);
    let estimates = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(estimates[0].pending_rows, Some(32));
    assert!(estimates[0].pending_bytes.is_some_and(|bytes| bytes > 0));
    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(fixture.table_id.clone()),
        bounded_consolidation: true,
        microbatch: Some(policy),
        microbatch_bounded_suffix: true,
        ..Default::default()
    };
    let waiting = vector_worker::run_vector_maintenance_once(
        fixture.client.clone(),
        "bounded-suffix-32",
        options.clone(),
        &config,
    )
    .await?;
    assert_eq!(
        (waiting.claimed, waiting.microbatch_waiting),
        (0, 1),
        "{waiting:?}"
    );
    fixture
        .table
        .execute_upsert(rows(&[(0, Some(1032.0))]))
        .await?;
    let source = fixture.snapshot().await?;
    let running = vector_worker::run_vector_maintenance_once(
        fixture.client.clone(),
        "bounded-suffix-33",
        options,
        &config,
    )
    .await?;
    assert_eq!(
        (
            running.microbatch_estimated,
            running.microbatch_waiting,
            running.claimed,
            running.catchup.delta,
            running.failed
        ),
        (0, 0, 1, 1, 0),
        "{running:?}"
    );
    same_native(&source, &fixture.snapshot().await?);
    fixture.cleanup().await
}

async fn enqueue_part(
    fixture: &Fixture,
    source: &VectorBatchMetadata,
    part: &str,
) -> Result<()> {
    let version = source
        .partitions
        .iter()
        .find(|item| item.partition_desc == part)
        .unwrap()
        .version;
    fixture
        .client
        .enqueue_vector_microbatch(&MaintenanceRequest::new(
            &fixture.table_id,
            part,
            version,
            0,
            MaintenanceActions::INDEX_CATCHUP,
            0,
        )?)
        .await?;
    Ok(())
}

fn head_for(source: &VectorBatchMetadata, part: &str) -> i64 {
    let suffix = format!("/_vector_index/vec/{part}/0");
    source
        .index_views
        .iter()
        .find(|(prefix, _)| prefix.ends_with(&suffix))
        .unwrap()
        .1
        .commit_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_partition_waits_without_blocking_large_sibling_or_losing_its_deadline()
-> Result<()> {
    const SMALL: &str = "part=1";
    const HOT: &str = "part=2";
    const UNTOUCHED: &str = "part=3";
    let fixture = Fixture::with_range_partitions(&[1, 2, 3]).await?;
    let base = fixture.snapshot().await?;
    let small_head = head_for(&base, SMALL);
    let cold_head = head_for(&base, UNTOUCHED);
    fixture
        .table
        .execute_upsert(rows_in_partition(1, &[(0, None)]))
        .await?;
    let dirty_small = fixture.snapshot().await?;
    enqueue_part(&fixture, &dirty_small, SMALL).await?;
    let candidates = fixture
        .client
        .vector_microbatch_candidates(Some(&fixture.table_id), 16)
        .await?;
    assert_eq!(candidates.len(), 1);
    let small_candidate = &candidates[0];
    assert_eq!(small_candidate.status.partition_desc, SMALL);
    let original_anchor = small_candidate.status.progress["vector_microbatch_v1"].clone();
    assert!(original_anchor.is_object());
    let expected_files = fixture
        .client
        .vector_microbatch_suffix(small_candidate, &[small_head])
        .await?
        .unwrap();
    assert_eq!(expected_files.len(), 1);
    assert_eq!(
        expected_files[0].path,
        canonical_source_path(
            &dirty_small
                .data_files
                .iter()
                .filter(|file| file.partition_desc == SMALL)
                .nth(1)
                .unwrap()
                .path
        )?
    );

    // A large sibling's updates and due queue row must not contaminate the
    // target prefix/shard or consume its bounded statistics budget.
    for revision in 0..256 {
        fixture
            .table
            .execute_upsert(rows_in_partition(2, &[(0, Some(200.0 + revision as f32))]))
            .await?;
    }
    let source = fixture.snapshot().await?;
    assert_eq!(
        source
            .data_files
            .iter()
            .filter(|file| file.partition_desc == HOT)
            .count(),
        257
    );
    assert_eq!(source.data_files.len(), 260);
    enqueue_part(&fixture, &source, HOT).await?;
    assert_eq!(
        fixture
            .client
            .vector_microbatch_suffix(small_candidate, &[small_head])
            .await?,
        Some(expected_files.clone())
    );
    let candidates = fixture
        .client
        .vector_microbatch_candidates(Some(&fixture.table_id), 16)
        .await?;
    let parts: Vec<_> = candidates
        .iter()
        .map(|candidate| candidate.status.partition_desc.as_str())
        .collect();
    assert_eq!(parts, [SMALL, HOT]);
    let options = HashMap::new();
    let policy = VectorMicrobatchPolicy {
        min_rows: Some(2),
        min_bytes: None,
        max_wait: Duration::from_secs(60),
    };
    let whole = vector_microbatch::estimate_candidates(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert!(
        whole.iter().all(|estimate| estimate.pending_rows.is_none()
            && estimate.pending_bytes.is_none())
    );
    let local = vector_microbatch::estimate_candidates_with_bounded_suffix(
        &fixture.client,
        &options,
        &candidates,
        &policy,
    )
    .await;
    assert_eq!(
        (local[0].pending_rows, local[0].pending_bytes),
        (Some(1), Some(expected_files[0].size as u64))
    );
    assert_eq!(
        (local[1].pending_rows, local[1].pending_bytes),
        (None, None)
    );

    let config = vector_worker::VectorWorkerConfig {
        table_id: Some(fixture.table_id.clone()),
        bounded_consolidation: true,
        max_segments_per_cluster: 2,
        microbatch: Some(policy),
        microbatch_bounded_suffix: true,
        ..Default::default()
    };
    let first = vector_worker::run_vector_maintenance_once(
        fixture.client.clone(),
        "partition-fairness-first",
        options.clone(),
        &config,
    )
    .await?;
    assert_eq!(
        (
            first.failed,
            first.claimed,
            first.microbatch_waiting,
            first.catchup.delta
        ),
        (0, 1, 1, 1),
        "{first:?}"
    );
    let served_hot = fixture.snapshot().await?;
    assert_ne!(head_for(&served_hot, HOT), head_for(&base, HOT));
    assert_eq!(head_for(&served_hot, SMALL), small_head);
    assert_eq!(head_for(&served_hot, UNTOUCHED), cold_head);
    let hot_status = fixture
        .client
        .maintenance_status(&fixture.table_id, HOT)
        .await?
        .unwrap();
    assert!(
        hot_status
            .requested_actions
            .contains(MaintenanceActions::CONSOLIDATE)
    );
    let waiting = fixture
        .client
        .maintenance_status(&fixture.table_id, SMALL)
        .await?
        .unwrap();
    assert!(waiting.lease_owner.is_none());
    assert!(waiting.lease_until.is_none());
    assert_eq!(waiting.progress["vector_microbatch_v1"], original_anchor);
    assert_eq!(
        fixture
            .client
            .vector_microbatch_suffix(small_candidate, &[small_head])
            .await?,
        Some(expected_files)
    );
    same_native(&source, &served_hot);

    // Only the fixture's vector-owned age is advanced; the pending hot
    // partition still has work when the second worker identity resumes.
    let pool = fixture.client.pooled_client().lock().await.clone();
    assert_eq!(pool.execute(
        r#"update public.maintenance_queue set progress=jsonb_set(progress,
           '{vector_microbatch_v1,pending_since_db}',
           to_jsonb(to_char((clock_timestamp()-interval '61 seconds') at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')))
           where table_id=$1 and partition_desc=$2"#,
        lakesoul_metadata::QueryType::RW, &[&fixture.table_id, &SMALL],
    ).await?, 1);
    let second = vector_worker::run_vector_maintenance_once(
        fixture.client.clone(),
        "partition-fairness-restart",
        options,
        &config,
    )
    .await?;
    assert_eq!(
        (
            second.failed,
            second.claimed,
            second.microbatch_waiting,
            second.catchup.delta
        ),
        (0, 1, 0, 1),
        "{second:?}"
    );
    let final_source = fixture.snapshot().await?;
    same_native(&source, &final_source);
    assert_ne!(head_for(&final_source, SMALL), small_head);
    assert_eq!(head_for(&final_source, HOT), head_for(&served_hot, HOT));
    assert_eq!(head_for(&final_source, UNTOUCHED), cold_head);
    assert!(
        fixture
            .client
            .vector_microbatch_suffix(small_candidate, &[small_head])
            .await?
            .is_none()
    );
    let sql = format!(
        "SELECT part, vec[1] AS x FROM \"lakesoul\".default.{} WHERE id=0 ORDER BY part",
        fixture.name
    );
    let values = fixture.ctx.sql(&sql).await?.collect().await?;
    let actual = values
        .iter()
        .flat_map(|batch| {
            let parts = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let vectors = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .unwrap();
            parts.iter().zip(vectors.iter())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            (Some(1), None),
            (Some(2), Some(455.0)),
            (Some(3), Some(1.0))
        ]
    );
    fixture.cleanup().await
}
