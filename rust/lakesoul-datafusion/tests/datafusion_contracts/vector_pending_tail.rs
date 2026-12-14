// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Pending-tail queries against UUID-named local Vortex tables.
//!
//! Requires the existing metadata test database. Run separately with
//! `LAKESOUL_VECTOR_LAZY_INDEX=0` and `=1`, and with
//! `LAKESOUL_VECTOR_PREPARED_EXCLUSIONS=0` for the same-binary keyed control.
//! The tests themselves never change process-wide configuration.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, Float32Array, Float32Builder, Int64Array, ListArray, ListBuilder, RecordBatch,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config, vector_consolidation, vector_maintenance,
};
use lakesoul_io::index::key::KeyLayout;
use lakesoul_io::vector::search::{LoadedShard, load_typed_shard};
use lakesoul_metadata::VectorBatchMetadata;
use lakesoul_metadata::index_catalog::{IndexCommitView, VectorSegmentEntry};
use lakesoul_metadata::index_source::{
    INDEX_SOURCE_PROTOCOL_VERSION, IndexSourceSnapshot,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_vector::{IndexKey, SegmentEntry};
use rootcause::Report;

type Result<T> = std::result::Result<T, Report>;
const DIM: usize = 8;
const NLIST: usize = 4;
const BASE_ROWS: usize = 64;
const ZERO_QUERY: &str = "ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]";
type HitSignature = Vec<(IndexKey, u32, u64, u32)>;

// Use a fresh snapshot cache for each case so other contract suites cannot
// evict its cold and warm plans from the two-entry process-wide cache.
const CHILD: &str = "LAKESOUL_TEST_VECTOR_PENDING_TAIL_CHILD";

fn run_isolated_case(test: &str) -> bool {
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    super::run_isolated_test(&format!("vector_pending_tail::{test}"), |command| {
        command.env(CHILD, "1");
    });
    true
}

struct QueryResult {
    ids: Vec<i64>,
    tail: usize,
    mor: usize,
    index_only: usize,
    snapshot_cache_hit: usize,
    prepared_shards: usize,
    prepared_reserved_bytes: usize,
    diagnostics: HashMap<String, usize>,
}

impl QueryResult {
    fn diagnostic(&self, name: &str) -> usize {
        self.diagnostics.get(name).copied().unwrap_or_default()
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "vec",
            DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
            true,
        ),
        Field::new("payload", DataType::Int64, true),
    ]))
}

fn batch(rows: &[(i64, Option<f32>)]) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for (_, radius) in rows {
        if let Some(radius) = radius {
            for _ in 0..DIM {
                vectors.values().append_value(*radius);
            }
        }
        vectors.append(radius.is_some());
    }
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(vectors.finish()),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn metric(plan: &dyn ExecutionPlan, name: &str) -> usize {
    let here = plan
        .metrics()
        .map(|metrics| {
            metrics
                .iter()
                .filter(|metric| metric.value().name() == name)
                .map(|metric| metric.value().as_usize())
                .sum::<usize>()
        })
        .unwrap_or(0);
    here + plan
        .children()
        .iter()
        .map(|child| metric(child.as_ref(), name))
        .sum::<usize>()
}

fn diagnostic_metrics(plan: &dyn ExecutionPlan, values: &mut HashMap<String, usize>) {
    if let Some(metrics) = plan.metrics() {
        for metric in metrics.iter() {
            let name = metric.value().name();
            if name.starts_with("vector_diag_") {
                *values.entry(name.to_owned()).or_default() += metric.value().as_usize();
            }
        }
    }
    for child in plan.children() {
        diagnostic_metrics(child.as_ref(), values);
    }
}

fn diagnostics_enabled() -> bool {
    std::env::var("LAKESOUL_VECTOR_DIAGNOSTICS").is_ok_and(|value| value == "1")
}

fn base_hits(shard: &LoadedShard) -> Result<HitSignature> {
    let query = [0.0; DIM];
    let mut hits = shard.search_batch(&[query.as_slice()], BASE_ROWS, NLIST, 1)?;
    Ok(hits
        .remove(0)
        .into_iter()
        .map(|hit| (hit.key, hit.version, hit.birth_version, hit.score.to_bits()))
        .collect())
}

struct Fixture {
    _root: tempfile::TempDir,
    client: Arc<MetaDataClient>,
    ctx: Arc<SessionContext>,
    table: LakeSoulTable,
    name: String,
    info: TableInfo,
    prefix: String,
    base_view: IndexCommitView<VectorSegmentEntry>,
    base_proof: IndexSourceSnapshot,
    base_shard: LoadedShard,
    original_hits: HitSignature,
}

impl Fixture {
    async fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let client = Arc::new(MetaDataClient::from_env().await?);
        let ctx = create_lakesoul_session_ctx_with_config(
            client.clone(),
            &CoreArgs::default(),
            create_lakesoul_session_config()?.with_batch_size(256),
        )?;
        let name = format!("vector_pending_tail_{}", uuid::Uuid::new_v4().simple());
        let config = serde_json::json!([{
            "column":"vec", "dim":DIM, "nlist":NLIST, "total_bits":7,
            "metric":"L2", "rebuild_mode":"none", "gc_enabled":false,
        }]);
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE \"lakesoul\".default.{name} (\
             id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[], payload BIGINT) \
             STORED AS LAKESOUL LOCATION '{}' OPTIONS (\
             'vector_index_columns' '{config}', 'hashBucketNum' '1', \
             'file_format' 'vortex', 'vector_index_maintenance' 'deferred', \
             'vector_maintenance' '{{\"mode\":\"balanced\"}}')",
            root.path().join(&name).display(),
        ))
        .await?
        .collect()
        .await?;
        let mut info = client
            .get_table_info_by_table_name(&name, "default")
            .await?
            .expect("new table metadata");
        // Preserve every factory-created property while pinning deferred setup.
        let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        properties["vector_index_maintenance"] = serde_json::json!("deferred");
        properties["vector_maintenance"] = serde_json::json!({"mode":"balanced"});
        let deferred = properties.to_string();
        assert!(
            client
                .update_table_properties_if_unchanged(
                    &info.table_id,
                    &info.properties,
                    &deferred,
                )
                .await?
        );
        info.properties = deferred;
        let table = LakeSoulTable::try_new_with_client_and_table_info(
            client.clone(),
            info.clone(),
        )
        .await?;
        // A large gap separates base vectors from every winning tail vector.
        // No result relies on exact zero scores or a quantization-error bound.
        let rows: Vec<_> = (0..BASE_ROWS as i64)
            .map(|id| {
                (
                    id,
                    Some(match id {
                        0 => 0.125,
                        1 => 4.0,
                        _ => 1000.0 + id as f32 * 16.0,
                    }),
                )
            })
            .collect();
        table.execute_upsert(batch(&rows)).await?;
        let report = vector_maintenance::maintain_verified_vector_indexes(
            &client,
            &info.table_id,
            &["id".into()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!((report.published, report.rebuilt), (1, 1));
        let prefix = lakesoul_io::index::prefix::canonical_index_prefix(
            &info.table_path,
            "-5",
            0,
            lakesoul_common::IndexKind::Vector,
            "vec",
        )?;
        let catalog = client.vector_index_catalog();
        let base_view = catalog.resolve(&prefix).await?.expect("published base");
        let base_proof = catalog
            .source_store()
            .await
            .lookup(base_view.commit_id)
            .await?
            .expect("verified base proof");
        assert_eq!(base_proof.protocol_version, INDEX_SOURCE_PROTOCOL_VERSION);
        assert!(base_proof.visibility_complete);
        // Use the reader's registered store allocation so this retained shard
        // shares the exact cache namespace used by the SQL query.
        let location = ListingTableUrl::parse(&info.table_path)?;
        let store = ctx
            .state()
            .runtime_env()
            .object_store(location.object_store())?;
        let segments: Vec<_> = base_view
            .segments
            .iter()
            .map(|segment| SegmentEntry {
                cluster_id: segment.cluster_id,
                segment_version: segment.segment_version,
                segment_filename: segment.filename.clone(),
                num_vectors: segment.num_vectors,
                file_size: segment.file_size,
                data_files: segment.data_files.clone(),
                birth_version: segment.birth_version,
            })
            .collect();
        let base_shard = load_typed_shard(
            &store,
            &prefix,
            base_view.commit_id,
            base_view.version,
            &base_view.header,
            &segments,
            base_view.mutation_head.as_deref(),
            base_view.mutation_records,
            KeyLayout::from_schema(schema().as_ref(), &["id".into()])?.kind_hash(),
        )
        .await?
        .expect("load immutable base cache entry");
        let original_hits = base_hits(&base_shard)?;
        assert_eq!(original_hits.len(), BASE_ROWS);
        ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
            .await?
            .collect()
            .await?;
        ctx.sql(&format!("SET lakesoul_vector_search.nprobe = {NLIST}"))
            .await?
            .collect()
            .await?;
        let fixture = Self {
            _root: root,
            client,
            ctx,
            table,
            name,
            info,
            prefix,
            base_view,
            base_proof,
            base_shard,
            original_hits,
        };
        let base = fixture.query(1).await?;
        assert_eq!(base.ids, vec![0]);
        assert_eq!((base.tail, base.mor), (0, 0));
        assert_eq!((base.prepared_shards, base.prepared_reserved_bytes), (0, 0));
        assert!(
            base.index_only > 0,
            "warm the verified base before appending a suffix"
        );
        Ok(fixture)
    }

    async fn query_plan(&self, k: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let sql = format!(
            "SELECT id FROM \"lakesoul\".default.{} ORDER BY array_distance(vec,{ZERO_QUERY}) LIMIT {k}",
            self.name,
        );
        Ok(self.ctx.sql(&sql).await?.create_physical_plan().await?)
    }

    async fn query(&self, k: usize) -> Result<QueryResult> {
        self.collect_query(self.query_plan(k).await?).await
    }

    async fn collect_query(&self, plan: Arc<dyn ExecutionPlan>) -> Result<QueryResult> {
        let batches = collect(plan.clone(), self.ctx.task_ctx()).await?;
        let ids = batches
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
            .collect();
        let mut diagnostics = HashMap::new();
        diagnostic_metrics(plan.as_ref(), &mut diagnostics);
        Ok(QueryResult {
            ids,
            tail: metric(plan.as_ref(), "verified_source_index_with_tail"),
            mor: metric(plan.as_ref(), "verified_source_mor_fallback"),
            index_only: metric(plan.as_ref(), "verified_source_index_only"),
            snapshot_cache_hit: metric(plan.as_ref(), "pending_tail_snapshot_cache_hit"),
            prepared_shards: metric(plan.as_ref(), "pending_tail_prepared_shards"),
            prepared_reserved_bytes: metric(
                plan.as_ref(),
                "pending_tail_prepared_reserved_bytes",
            ),
            diagnostics,
        })
    }

    async fn exact_visible_ids(&self, k: usize) -> Result<Vec<i64>> {
        // Plain native MOR scan, with no vector marker or distance-sort pushdown.
        let batches = self.table.to_dataframe(&self.ctx).await?.collect().await?;
        let mut seen = HashSet::new();
        let mut scored = Vec::new();
        for batch in batches {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let vectors = batch
                .column_by_name("vec")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let id = ids.value(row);
                assert!(seen.insert(id), "native MOR resolves each key once");
                if vectors.is_null(row) {
                    continue;
                }
                let vector = vectors.value(row);
                let values = vector.as_any().downcast_ref::<Float32Array>().unwrap();
                assert_eq!(values.len(), DIM);
                assert_eq!(values.null_count(), 0);
                let distance: f64 = values
                    .values()
                    .iter()
                    .map(|value| f64::from(*value).powi(2))
                    .sum();
                scored.push((distance, id));
            }
        }
        scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        Ok(scored.into_iter().take(k).map(|(_, id)| id).collect())
    }

    async fn assert_base_unchanged(&self) -> Result<()> {
        let catalog = self.client.vector_index_catalog();
        let view = catalog
            .resolve(&self.prefix)
            .await?
            .expect("base remains published");
        assert_eq!(view.commit_id, self.base_view.commit_id);
        assert_eq!(
            (view.generation, view.version),
            (self.base_view.generation, self.base_view.version)
        );
        assert_eq!(view.header, self.base_view.header);
        assert_eq!(view.segments, self.base_view.segments);
        assert_eq!(
            (view.mutation_head, view.mutation_records),
            (
                self.base_view.mutation_head.clone(),
                self.base_view.mutation_records
            )
        );
        assert_eq!(
            catalog.source_store().await.lookup(view.commit_id).await?,
            Some(self.base_proof.clone())
        );
        assert_eq!(
            base_hits(&self.base_shard)?,
            self.original_hits,
            "request-local exclusions must not mutate eager or lazy cached base data"
        );
        Ok(())
    }

    async fn check(&self, expected: &[i64], supported: bool) -> Result<()> {
        let truth = self.exact_visible_ids(expected.len()).await?;
        assert_eq!(truth, expected, "native visible fixture truth");
        let cache_expected = !std::env::var("LAKESOUL_VECTOR_SNAPSHOT_CACHE")
            .is_ok_and(|value| value == "0")
            && lakesoul_vector::cache_config::config().snapshot_bytes() >= 1 << 20;
        let prepare_expected = cache_expected
            && !std::env::var("LAKESOUL_VECTOR_PREPARED_EXCLUSIONS")
                .is_ok_and(|value| value == "0");
        for run in 0..3 {
            let query = self.query(expected.len()).await?;
            assert_eq!(
                query.ids, truth,
                "replanned query must match current native MOR truth"
            );
            assert_eq!(
                query.ids.iter().copied().collect::<HashSet<_>>().len(),
                query.ids.len()
            );
            if supported {
                assert!(
                    query.tail > 0,
                    "bounded full-column suffix must use the tail route"
                );
                assert_eq!(
                    query.mor, 0,
                    "supported tail must avoid full-source MOR fallback"
                );
                if cache_expected {
                    assert_eq!(
                        query.snapshot_cache_hit,
                        (run != 0) as usize,
                        "only repeated queries on the same source may reuse the tail snapshot"
                    );
                }
            } else {
                assert_eq!(
                    query.tail, 0,
                    "partial physical input must not enter the tail route"
                );
                assert!(
                    query.mor > 0,
                    "partial input requires full-source native MOR"
                );
                if diagnostics_enabled() {
                    assert_eq!(query.diagnostic("vector_diag_reject_tail_admission"), 1);
                    assert_eq!(query.diagnostic("vector_diag_tail_read_ns"), 0);
                }
            }
            if supported && prepare_expected {
                assert_eq!(query.prepared_shards, 1);
                assert!(query.prepared_reserved_bytes > 0);
            } else if !supported
                || std::env::var("LAKESOUL_VECTOR_PREPARED_EXCLUSIONS")
                    .is_ok_and(|value| value == "0")
            {
                assert_eq!(
                    (query.prepared_shards, query.prepared_reserved_bytes),
                    (0, 0)
                );
            }
            self.assert_base_unchanged().await?;
        }
        Ok(())
    }

    async fn cleanup(&self) -> Result<()> {
        self.client
            .delete_table_by_table_id_cascade(&self.info.table_id, &self.info.table_path)
            .await?;
        Ok(())
    }
}

fn assert_same_native_source(
    expected: &VectorBatchMetadata,
    actual: &VectorBatchMetadata,
) {
    assert_eq!(actual.table_info, expected.table_info);
    // Full partition records retain UUID order; data-file descriptors retain
    // MOR precedence. Index views are independent derived state and may advance.
    assert_eq!(actual.partitions, expected.partitions);
    assert_eq!(actual.data_files, expected.data_files);
}

async fn changed_snapshot_case(
    fixture: &Fixture,
    width: usize,
    warm: bool,
) -> Result<()> {
    let base_rows: Vec<_> = (0..BASE_ROWS as i64)
        .map(|id| {
            (
                id,
                Some(match id {
                    0 => 0.125,
                    1 => 4.0,
                    _ => 1000.0 + id as f32 * 16.0,
                }),
            )
        })
        .collect();
    for _ in 0..3 {
        fixture.table.execute_upsert(batch(&base_rows)).await?;
        let built = vector_maintenance::maintain_verified_vector_indexes(
            fixture.client.as_ref(),
            &fixture.info.table_id,
            &["id".into()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!((built.published, built.delta), (1, 1));
    }
    let catalog = fixture.client.vector_index_catalog();
    let cut = catalog
        .resolve_vector_primary(&fixture.prefix)
        .await?
        .unwrap();
    let source = catalog.source_store().await;
    let proof = source.lookup(cut.commit_id).await?.unwrap();
    let mut counts = HashMap::<u32, usize>::new();
    for entry in &cut.segments {
        *counts.entry(entry.cluster_id).or_default() += 1;
    }
    assert_eq!(counts.len(), NLIST);
    assert!(
        counts.values().all(|count| *count >= 4),
        "hot runs: {counts:?}"
    );

    fixture
        .table
        .execute_upsert(batch(&[
            (0, Some(20_000.0)),
            (100, Some(0.5)),
            (101, Some(1.0)),
            (102, Some(2.0)),
        ]))
        .await?;
    // No writer is admitted until this complete S declaration, native oracle,
    // and physical query plan have all been captured.
    let planned_source = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    let truth_s = fixture.exact_visible_ids(3).await?;
    assert_eq!(truth_s, [100, 101, 102]);
    if warm {
        let cache_expected = !std::env::var("LAKESOUL_VECTOR_SNAPSHOT_CACHE")
            .is_ok_and(|value| value == "0")
            && lakesoul_vector::cache_config::config().snapshot_bytes() >= 1 << 20;
        let prepared_expected = cache_expected
            && !std::env::var("LAKESOUL_VECTOR_PREPARED_EXCLUSIONS")
                .is_ok_and(|value| value == "0");
        for run in 0..2 {
            let visible = fixture.query(3).await?;
            assert_eq!(visible.ids, truth_s);
            assert_eq!((visible.tail, visible.mor), (1, 0));
            if cache_expected && run == 1 {
                assert_eq!(visible.snapshot_cache_hit, 1);
            }
            if prepared_expected {
                assert_eq!(visible.prepared_shards, 1);
                assert!(visible.prepared_reserved_bytes > 0);
            }
        }
    }
    let plan_s = fixture.query_plan(3).await?;
    let after_plan = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    assert_same_native_source(&planned_source, &after_plan);
    let source_bytes = planned_source
        .data_files
        .iter()
        .map(|file| {
            let path =
                lakesoul_metadata::index_source::canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(&path)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let version_s = planned_source.partitions[0].version;
    fixture
        .client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &fixture.info.table_id,
            "-5",
            version_s,
            proof.index_epoch,
            MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;
    let claim = fixture
        .client
        .claim_maintenance_actions_for_partition(
            "planned-vector-snapshot",
            &fixture.info.table_id,
            "-5",
            Duration::from_secs(120),
            MaintenanceActions::CONSOLIDATE,
        )
        .await?
        .ok_or_else(|| rootcause::report!("test consolidation claim unavailable"))?;
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_runs_per_publication = width;
    budget.max_runs = 4;
    budget.max_duration = Duration::from_secs(60);
    let barrier = tokio::sync::Barrier::new(3);
    let (native_committed, native_ack) = tokio::sync::oneshot::channel();
    let (index_published, index_ack) = tokio::sync::oneshot::channel();
    let writer = async {
        barrier.wait().await;
        fixture
            .table
            .execute_upsert(batch(&[
                (100, Some(30_000.0)),
                (101, None),
                (102, Some(31_000.0)),
                (103, Some(0.25)),
                (104, Some(0.75)),
                (105, Some(1.5)),
            ]))
            .await?;
        let receipt = fixture
            .client
            .vector_batch_metadata(&fixture.info.table_id)
            .await?
            .ok_or_else(|| rootcause::report!("native writer receipt disappeared"))?;
        let _ = native_committed.send(receipt.partitions[0].version);
        Ok::<_, Report>(receipt)
    };
    let consolidation = async {
        barrier.wait().await;
        let report = vector_consolidation::consolidate_claimed_vector_runs(
            fixture.client.as_ref(),
            &claim,
            &HashMap::new(),
            2,
            &budget,
        )
        .await?;
        let published = catalog
            .resolve_vector_primary(&fixture.prefix)
            .await?
            .ok_or_else(|| rootcause::report!("consolidated index disappeared"))?;
        let _ = index_published.send((published.commit_id, report.published_runs));
        Ok::<_, Report>((report, published))
    };
    let collector = async {
        barrier.wait().await;
        // A timeout stops only this delayed collector. Both admitted sibling
        // futures remain owned by join! and drain before any result is checked.
        let (version, (commit_id, runs)) =
            tokio::time::timeout(Duration::from_secs(70), async {
                let version = native_ack.await.map_err(|error| {
                    rootcause::report!("native writer acknowledgement failed: {error}")
                })?;
                let publication = index_ack.await.map_err(|error| {
                    rootcause::report!(
                        "index publication acknowledgement failed: {error}"
                    )
                })?;
                Ok::<_, Report>((version, publication))
            })
            .await
            .map_err(|_| {
                rootcause::report!("scheduled snapshot acknowledgements timed out")
            })??;
        if version <= version_s || commit_id <= cut.commit_id || runs == 0 {
            return Err(rootcause::report!(
                "query must run after real DATA and CID advances"
            ));
        }
        fixture.collect_query(plan_s).await
    };
    let (written, consolidated, visible) = tokio::join!(writer, consolidation, collector);
    // No cleanup/completion is attempted until writer and consolidation have
    // returned, including when acknowledgement or query collection failed.
    let released = match &consolidated {
        Ok((report, _)) if !report.remaining => {
            fixture
                .client
                .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
                .await?
        }
        _ => {
            fixture
                .client
                .fail_maintenance(
                    &claim,
                    "scheduled snapshot fixture done; remaining consolidation debt",
                )
                .await?
        }
    };
    let receipt = written?;
    let (report, published) = consolidated?;
    let visible = visible?;
    assert!(
        released,
        "the isolated claim must be released before table cleanup"
    );
    assert_eq!(report.published_runs, width);
    assert_eq!(published.generation, cut.generation);
    assert_eq!(published.header, cut.header);
    assert_eq!(published.mutation_head, cut.mutation_head);
    assert_eq!(published.mutation_records, cut.mutation_records);
    assert_eq!(source.lookup(published.commit_id).await?, Some(proof));
    assert_eq!(
        visible.ids, truth_s,
        "saved plan must read its own S snapshot"
    );
    assert_eq!(visible.ids.iter().collect::<HashSet<_>>().len(), 3);
    assert_eq!((visible.tail, visible.index_only), (0, 0));
    assert!(
        visible.mor > 0,
        "a moved native frontier must retain conservative MOR"
    );
    let current = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    assert_same_native_source(&receipt, &current);
    for (path, bytes) in source_bytes {
        assert_eq!(
            std::fs::read(path)?,
            bytes,
            "old S Vortex bytes must be immutable"
        );
    }
    let truth_s1 = fixture.exact_visible_ids(3).await?;
    assert_eq!(truth_s1, [103, 104, 105]);
    assert_eq!(fixture.query(3).await?.ids, truth_s1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_planned_snapshot_survives_changed_data_and_concurrent_consolidation()
-> Result<()> {
    if run_isolated_case(
        "cold_planned_snapshot_survives_changed_data_and_concurrent_consolidation",
    ) {
        return Ok(());
    }
    for width in [1, 4] {
        let fixture = Fixture::new().await?;
        let result = changed_snapshot_case(&fixture, width, false).await;
        let cleaned = fixture.cleanup().await;
        result?;
        cleaned?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_planned_snapshot_survives_changed_data_and_concurrent_consolidation()
-> Result<()> {
    if run_isolated_case(
        "warm_planned_snapshot_survives_changed_data_and_concurrent_consolidation",
    ) {
        return Ok(());
    }
    for width in [1, 4] {
        let fixture = Fixture::new().await?;
        let result = changed_snapshot_case(&fixture, width, true).await;
        let cleaned = fixture.cleanup().await;
        result?;
        cleaned?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vector_diagnostics_attribute_cold_warm_and_moved_plan() -> Result<()> {
    if run_isolated_case("vector_diagnostics_attribute_cold_warm_and_moved_plan") {
        return Ok(());
    }
    let fixture = Fixture::new().await?;
    fixture
        .table
        .execute_upsert(batch(&[
            (0, None),
            (100, Some(0.5)),
            (101, Some(1.0)),
            (102, Some(2.0)),
        ]))
        .await?;
    // The new tail misses the snapshot cache. Remove only this fixture's
    // payload caches so the first query also exercises the cold shard load.
    lakesoul_io::index::cache::invalidate(
        lakesoul_common::IndexKind::Vector,
        &fixture.prefix,
    )
    .await;
    lakesoul_io::vector::search::invalidate_lazy_shard(&fixture.prefix);
    let truth = fixture.exact_visible_ids(3).await?;
    assert_eq!(truth, [100, 101, 102]);
    let cold = fixture.query(3).await?;
    let warm = fixture.query(3).await?;
    for visible in [&cold, &warm] {
        assert_eq!(visible.ids, truth);
        assert_eq!((visible.tail, visible.mor, visible.index_only), (1, 0, 0));
    }
    let cache_expected = !std::env::var("LAKESOUL_VECTOR_SNAPSHOT_CACHE")
        .is_ok_and(|value| value == "0")
        && lakesoul_vector::cache_config::config().snapshot_bytes() >= 1 << 20;
    if diagnostics_enabled() {
        assert_eq!(cold.diagnostic("vector_diag_snapshot_cache_miss"), 1);
        assert_eq!(cold.diagnostic("vector_diag_payload_cache_miss"), 1);
        for timer in [
            "snapshot",
            "heads",
            "pin",
            "payload_load",
            "tail_read",
            "probe",
            "view_resolve",
            "proof_lookup",
            "native_capture",
            "native_recheck",
        ] {
            assert!(
                cold.diagnostic(&format!("vector_diag_{timer}_ns")) > 0,
                "{timer}"
            );
        }
        let lazy =
            std::env::var("LAKESOUL_VECTOR_LAZY_INDEX").is_ok_and(|value| value == "1");
        assert_eq!(
            cold.diagnostic("vector_diag_eager_shard_loader_started"),
            usize::from(!lazy)
        );
        assert_eq!(
            cold.diagnostic("vector_diag_lazy_shard_loader_started"),
            usize::from(lazy)
        );
        assert_eq!(cold.diagnostic("vector_diag_mutation_load_ns"), 0);
        if lazy {
            assert_eq!(
                cold.diagnostic("vector_diag_eager_segment_load_and_assembly_ns"),
                0
            );
        } else {
            assert!(
                cold.diagnostic("vector_diag_eager_segment_load_and_assembly_ns") > 0
            );
        }
        if cache_expected {
            assert_eq!(warm.diagnostic("vector_diag_snapshot_cache_hit"), 1);
            assert_eq!(warm.diagnostic("vector_diag_snapshot_cache_miss"), 0);
            assert_eq!(warm.diagnostic("vector_diag_payload_cache_miss"), 0);
            assert_eq!(warm.diagnostic("vector_diag_payload_load_ns"), 0);
            assert_eq!(warm.diagnostic("vector_diag_tail_read_ns"), 0);
            assert_eq!(warm.diagnostic("vector_diag_pin_ns"), 0);
            for timer in [
                "view_resolve",
                "proof_lookup",
                "native_capture",
                "native_recheck",
                "mutation_load",
                "eager_segment_load_and_assembly",
            ] {
                assert_eq!(warm.diagnostic(&format!("vector_diag_{timer}_ns")), 0);
            }
            assert_eq!(warm.diagnostic("vector_diag_eager_shard_loader_started"), 0);
            assert_eq!(warm.diagnostic("vector_diag_lazy_shard_loader_started"), 0);
        }
    } else {
        assert!(cold.diagnostics.is_empty() && warm.diagnostics.is_empty());
    }

    // The execution still reads its originally planned native files; only
    // verified index acceleration is rejected after the native head advances.
    let stale_plan = fixture.query_plan(3).await?;
    fixture
        .table
        .execute_upsert(batch(&[(103, Some(0.25))]))
        .await?;
    let stale = fixture.collect_query(stale_plan).await?;
    assert_eq!(stale.ids, truth);
    assert_eq!((stale.tail, stale.mor, stale.index_only), (0, 1, 0));
    if diagnostics_enabled() {
        assert_eq!(stale.diagnostic("vector_diag_reject_current_plan_moved"), 1);
        assert_eq!(stale.diagnostic("vector_diag_pin_ns"), 0);
        assert_eq!(stale.diagnostic("vector_diag_probe_ns"), 0);
    } else {
        assert!(stale.diagnostics.is_empty());
    }
    fixture.assert_base_unchanged().await?;
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_upserts_shadow_base_and_previous_tail_outside_tail_top_k() -> Result<()>
{
    if run_isolated_case(
        "repeated_upserts_shadow_base_and_previous_tail_outside_tail_top_k",
    ) {
        return Ok(());
    }
    let fixture = Fixture::new().await?;
    fixture
        .table
        .execute_upsert(batch(&[
            (0, Some(20_000.0)),
            (100, Some(0.5)),
            (101, Some(1.0)),
            (102, Some(2.0)),
        ]))
        .await?;
    // Old base key 0 was nearest, but its replacement is outside tail top-k.
    fixture.check(&[100, 101, 102], true).await?;
    fixture
        .table
        .execute_upsert(batch(&[
            (1, None),
            (100, Some(30_000.0)),
            (101, Some(0.25)),
            (102, Some(31_000.0)),
            (103, Some(0.75)),
            (104, Some(64.0)),
        ]))
        .await?;
    // Base key 1 would beat key 104, but was not shadowed by the first
    // suffix. A stale prepared mask would return it in place of key 104.
    fixture.check(&[101, 103, 104], true).await?;
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_null_tail_vector_excludes_the_old_nearest_key() -> Result<()> {
    if run_isolated_case("explicit_null_tail_vector_excludes_the_old_nearest_key") {
        return Ok(());
    }
    let fixture = Fixture::new().await?;
    fixture
        .table
        .execute_upsert(batch(&[
            (0, None),
            (100, Some(0.25)),
            (101, Some(0.5)),
            (102, Some(1.0)),
        ]))
        .await?;
    fixture.check(&[100, 101, 102], true).await?;
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_column_tail_preserves_inherited_vector_via_full_mor() -> Result<()> {
    if run_isolated_case("partial_column_tail_preserves_inherited_vector_via_full_mor") {
        return Ok(());
    }
    let fixture = Fixture::new().await?;
    fixture
        .table
        .execute_upsert(batch(&[(63, Some(20_000.0))]))
        .await?;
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
    let current = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    assert!(
        current
            .data_files
            .iter()
            .any(|file| !file.file_exist_cols.split(',').any(|name| name == "vec")),
        "fixture must contain a physically absent vector column, not an explicit NULL"
    );
    fixture.check(&[0], false).await?;
    fixture.cleanup().await
}
