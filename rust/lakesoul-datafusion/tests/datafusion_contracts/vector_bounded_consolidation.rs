// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Bounded encoded consolidation against isolated UUID-named Vortex tables.
//!
//! Requires the existing metadata test database. No table-wide cleanup is run.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, Float32Array, Float32Builder, Int64Array, ListArray, ListBuilder, RecordBatch,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use lakesoul_common::IndexKind;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config, vector_consolidation, vector_maintenance,
};
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::index_catalog::{IndexCommitView, VectorSegmentEntry};
use lakesoul_metadata::index_source::IndexSourceSnapshot;
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_metadata_proto::entity::TableInfo;
use lakesoul_vector::rabitq::ivf::lazy::LazyIvfIndex;
use lakesoul_vector::rabitq::mutation::{MutationState, load_state};
use lakesoul_vector::rabitq::segment::IndexStore;
use lakesoul_vector::{
    IndexHeader, IndexKey, IvfRabitqIndex, SearchParams, SegmentEntry,
};
use object_store::{ObjectStore, ObjectStoreExt};
use rootcause::Report;

type Result<T> = std::result::Result<T, Report>;
const DIM: usize = 8;
const NLIST: usize = 4;
const ROWS: i64 = 64;
const QUERY: [f32; DIM] = [0.0; DIM];
const TOP: &str = "ARRAY[0.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]";
type ScoreSignature = BTreeMap<IndexKey, u32>;
type NativeFileSignature = Vec<(String, i64, u64)>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "vec",
            DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
            true,
        ),
    ]))
}

fn vector_batch(ids: &[i64], revision: usize) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for id in ids {
        for dim in 0..DIM {
            let value = if revision == 0 && *id == 0 {
                0.0
            } else {
                1.0 + revision as f32 * 0.2 + *id as f32 * 0.01 + dim as f32 * 0.001
            };
            vectors.values().append_value(value);
        }
        vectors.append(true);
    }
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap()
}

fn vector_batch_values(rows: &[(i64, f32)]) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for (_, value) in rows {
        for _ in 0..DIM {
            vectors.values().append_value(*value);
        }
        vectors.append(true);
    }
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(vectors.finish()),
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

fn entries(view: &IndexCommitView<VectorSegmentEntry>) -> Vec<SegmentEntry> {
    view.segments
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
        .collect()
}

fn score_signature(results: Vec<lakesoul_vector::SearchResult>) -> ScoreSignature {
    results
        .into_iter()
        .map(|hit| (hit.id, hit.score.to_bits()))
        .collect()
}

fn ids_from_hits(results: &[lakesoul_vector::SearchResult]) -> HashSet<IndexKey> {
    results.iter().map(|hit| hit.id.clone()).collect()
}

struct Fixture {
    _root: tempfile::TempDir,
    client: Arc<MetaDataClient>,
    ctx: Arc<SessionContext>,
    table: LakeSoulTable,
    info: TableInfo,
    name: String,
    prefix: String,
    store: Arc<dyn ObjectStore>,
    buckets: usize,
}

impl Fixture {
    async fn new() -> Result<Self> {
        Self::with_layout(1, NLIST).await
    }

    async fn with_layout(buckets: usize, nlist: usize) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let client = Arc::new(MetaDataClient::from_env().await?);
        let ctx = create_lakesoul_session_ctx_with_config(
            client.clone(),
            &CoreArgs::default(),
            create_lakesoul_session_config()?.with_batch_size(256),
        )?;
        let name = format!("vector_bounded_{}", uuid::Uuid::new_v4().simple());
        let config = serde_json::json!([{
            "column": "vec",
            "dim": DIM,
            "nlist": nlist,
            "total_bits": 7,
            "metric": "L2",
            "rebuild_mode": "none",
            "gc_enabled": false,
        }]);
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE \"lakesoul\".default.{name} (\
             id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[]) STORED AS LAKESOUL \
             LOCATION '{}' OPTIONS ('vector_index_columns' '{config}', \
             'hashBucketNum' '{buckets}', 'file_format' 'vortex', \
             'vector_index_maintenance' 'deferred', \
             'vector_maintenance' '{{\"mode\":\"balanced\"}}')",
            root.path().join(&name).display(),
        ))
        .await?
        .collect()
        .await?;
        let mut info = client
            .get_table_info_by_table_name(&name, "default")
            .await?
            .expect("created table metadata");
        let mut properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        properties["vector_index_maintenance"] = serde_json::json!("deferred");
        properties["vector_maintenance"] = serde_json::json!({"mode":"balanced"});
        let properties = properties.to_string();
        assert!(
            client
                .update_table_properties_if_unchanged(
                    &info.table_id,
                    &info.properties,
                    &properties,
                )
                .await?
        );
        info.properties = properties;
        let table = LakeSoulTable::try_new_with_client_and_table_info(
            client.clone(),
            info.clone(),
        )
        .await?;
        let ids: Vec<_> = (0..ROWS * buckets as i64).collect();
        table.execute_upsert(vector_batch(&ids, 0)).await?;
        let build = vector_maintenance::maintain_verified_vector_indexes(
            client.as_ref(),
            &info.table_id,
            &["id".into()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!((build.published, build.rebuilt), (buckets, buckets));
        let prefix =
            canonical_index_prefix(&info.table_path, "-5", 0, IndexKind::Vector, "vec")?;
        let store = lakesoul_datafusion::index::store_for_files(
            &info.table_path,
            &HashMap::new(),
        )?;
        ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
            .await?
            .collect()
            .await?;
        ctx.sql(&format!("SET lakesoul_vector_search.nprobe = {nlist}"))
            .await?
            .collect()
            .await?;
        Ok(Self {
            _root: root,
            client,
            ctx,
            table,
            info,
            name,
            prefix,
            store,
            buckets,
        })
    }

    async fn add_verified_rewrites(&self, count: usize) -> Result<()> {
        let ids: Vec<_> = (0..ROWS * self.buckets as i64).collect();
        for _ in 0..count {
            self.table.execute_upsert(vector_batch(&ids, 0)).await?;
            let report = vector_maintenance::maintain_verified_vector_indexes(
                self.client.as_ref(),
                &self.info.table_id,
                &["id".into()],
                &HashMap::new(),
            )
            .await?;
            assert_eq!(
                report.published, self.buckets,
                "each source advance produces a verified delta: {report:?}"
            );
            assert_eq!(
                report.delta, self.buckets,
                "fixture expects one genuine delta publication per bucket"
            );
        }
        Ok(())
    }

    async fn claim_consolidation(
        &self,
    ) -> Result<lakesoul_metadata::maintenance::MaintenanceClaim> {
        let snapshot = self
            .client
            .vector_batch_metadata(&self.info.table_id)
            .await?
            .unwrap();
        let partition = &snapshot.partitions[0];
        self.client
            .enqueue_maintenance(&MaintenanceRequest::new(
                &self.info.table_id,
                &partition.partition_desc,
                partition.version,
                0,
                MaintenanceActions::CONSOLIDATE,
                i32::MAX,
            )?)
            .await?;
        self.client
            .claim_maintenance_actions_for_partition(
                &format!("bounded-vector-{}", uuid::Uuid::new_v4().simple()),
                &self.info.table_id,
                &partition.partition_desc,
                Duration::from_secs(120),
                MaintenanceActions::CONSOLIDATE,
            )
            .await?
            .ok_or_else(|| {
                rootcause::report!("test consolidation claim was not available")
            })
    }

    async fn indexed_query(&self, top_k: usize) -> Result<(Vec<i64>, usize, usize)> {
        let sql = format!(
            "SELECT id FROM \"lakesoul\".default.{} ORDER BY array_distance(vec,{TOP}) LIMIT {top_k}",
            self.name,
        );
        let plan = self.ctx.sql(&sql).await?.create_physical_plan().await?;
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
        Ok((
            ids,
            metric(plan.as_ref(), "verified_source_index_with_tail"),
            metric(plan.as_ref(), "verified_source_mor_fallback"),
        ))
    }

    async fn native_nearest_ids(&self, top_k: usize) -> Result<Vec<i64>> {
        let batches = self.table.to_dataframe(&self.ctx).await?.collect().await?;
        let mut ids = HashSet::new();
        let mut scored = Vec::new();
        for batch in batches {
            let id_array = batch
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
                let id = id_array.value(row);
                assert!(
                    ids.insert(id),
                    "native merge-on-read returns one row per primary key"
                );
                if vectors.is_null(row) {
                    continue;
                }
                let values = vectors.value(row);
                let values = values.as_any().downcast_ref::<Float32Array>().unwrap();
                let distance = values
                    .values()
                    .iter()
                    .map(|value| f64::from(*value).powi(2))
                    .sum::<f64>();
                scored.push((distance, id));
            }
        }
        scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        Ok(scored.into_iter().take(top_k).map(|(_, id)| id).collect())
    }

    async fn exact_view(&self) -> Result<IndexCommitView<VectorSegmentEntry>> {
        Ok(self
            .client
            .vector_index_catalog()
            .resolve(&self.prefix)
            .await?
            .expect("published vector commit"))
    }

    async fn source_proof(&self, commit_id: i64) -> Result<IndexSourceSnapshot> {
        self.client
            .vector_index_catalog()
            .source_store()
            .await
            .lookup(commit_id)
            .await?
            .ok_or_else(|| rootcause::report!("commit has no verified source proof"))
    }

    async fn native_file_signature(&self) -> Result<NativeFileSignature> {
        let snapshot = self
            .client
            .vector_batch_metadata(&self.info.table_id)
            .await?
            .unwrap();
        let mut files = snapshot
            .data_files
            .iter()
            .map(|file| {
                let path =
                    lakesoul_metadata::index_source::canonical_source_path(&file.path)?;
                let bytes = std::fs::metadata(&path)?.len();
                Ok((path, file.size, bytes))
            })
            .collect::<Result<Vec<_>>>()?;
        files.sort();
        Ok(files)
    }

    async fn cleanup(&self) -> Result<()> {
        self.client
            .delete_table_by_table_id_cascade(&self.info.table_id, &self.info.table_path)
            .await?;
        Ok(())
    }
}

fn make_segment_entries(view: &IndexCommitView<VectorSegmentEntry>) -> Vec<SegmentEntry> {
    entries(view)
}

async fn mutation_for(
    fixture: &Fixture,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> Result<MutationState> {
    let store = IndexStore::new(fixture.store.clone(), fixture.prefix.clone());
    match view.mutation_head.as_deref() {
        Some(head) => load_state(&store, Some(head), view.mutation_records, view.version)
            .await
            .map_err(|error| rootcause::report!("load vector mutation state: {error}")),
        None => Ok(MutationState::default()),
    }
}

async fn old_lazy_index(
    fixture: &Fixture,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> Result<LazyIvfIndex> {
    let header = IndexHeader::deserialize(&view.header)
        .map_err(|error| rootcause::report!("decode old vector header: {error}"))?;
    let mutation = mutation_for(fixture, view).await?;
    LazyIvfIndex::open(
        fixture.store.clone(),
        &fixture.prefix,
        view.commit_id,
        &header,
        &make_segment_entries(view),
        Some(mutation),
    )
    .await
    .map_err(|error| rootcause::report!("open pinned lazy vector view: {error}"))
}

async fn eager_index(
    fixture: &Fixture,
    view: &IndexCommitView<VectorSegmentEntry>,
) -> Result<IvfRabitqIndex> {
    let header = IndexHeader::deserialize(&view.header)
        .map_err(|error| rootcause::report!("decode vector header: {error}"))?;
    let segments = make_segment_entries(view);
    let mutation = mutation_for(fixture, view).await?;
    IvfRabitqIndex::load_from_segments_with_mutations(
        &IndexStore::new(fixture.store.clone(), fixture.prefix.clone()),
        &header,
        &segments,
        Some(&mutation),
    )
    .await
    .map_err(|error| rootcause::report!("load vector snapshot: {error}"))
}

async fn enqueue_consolidation_for_fixture(
    fixture: &Fixture,
) -> Result<lakesoul_metadata::maintenance::MaintenanceClaim> {
    fixture.claim_consolidation().await
}

async fn compact(
    fixture: &Fixture,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
    budget: &vector_consolidation::VectorConsolidationBudget,
) -> Result<vector_consolidation::BoundedConsolidationReport> {
    vector_consolidation::consolidate_claimed_vector_runs(
        fixture.client.as_ref(),
        claim,
        &HashMap::new(),
        2,
        budget,
    )
    .await
}

fn segment_path(prefix: &str, filename: &str) -> object_store::path::Path {
    object_store::path::Path::from(format!("{}/{filename}", prefix.trim_end_matches('/')))
}

/// Stored object name of a catalog segment descriptor: packed publications
/// reference `<pack>#<offset>:<len>` while the object itself has no range.
fn segment_object_name(filename: &str) -> &str {
    lakesoul_vector::rabitq::segment::parse_pack_segment_ref(filename)
        .map(|(pack, _, _)| pack)
        .unwrap_or(filename)
}

async fn segment_object_exists(fixture: &Fixture, filename: &str) -> Result<bool> {
    let path = segment_path(&fixture.prefix, segment_object_name(filename));
    Ok(fixture.store.get(&path).await.is_ok())
}

/// Run one bounded page of the only supported vector-object deletion path.
///
/// Generic/legacy shard sweeps refuse vector prefixes (the vector GC contracts
/// pin that down): physical vector cleanup is driven by the durable retirement
/// registry. Artifacts replaced inside the current generation are deliberately
/// not reclaimable there — only a generation switch makes older objects
/// eligible — so this page must never delete the shard's live segments.
async fn collect_registry_retirements(
    fixture: &Fixture,
    catalog: &lakesoul_metadata::index_catalog::VectorCatalog,
) -> Result<lakesoul_datafusion::vector_gc_engine::IndexGcPageReport> {
    lakesoul_datafusion::vector_gc_engine::gc_proven_vector_page(
        &fixture.store,
        catalog,
        &fixture.prefix,
        Duration::ZERO,
        1,
        None,
        256,
    )
    .await?
    .ok_or_else(|| {
        rootcause::report!("registry-backed vector GC admission was not discoverable")
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encoded_runs_preserve_lagging_source_pending_tail_and_pinned_lazy_cut()
-> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_verified_rewrites(3).await?;
    let before = fixture.exact_view().await?;
    assert!(before.mutation_head.is_some() && before.mutation_records >= 3);
    let before_proof = fixture.source_proof(before.commit_id).await?;
    assert!(before_proof.visibility_complete);
    let mut per_cluster = HashMap::<u32, usize>::new();
    for segment in &before.segments {
        *per_cluster.entry(segment.cluster_id).or_default() += 1;
    }
    assert!(
        per_cluster.values().any(|count| *count >= 4),
        "fixture needs base + three delta runs: {per_cluster:?}"
    );

    // The old CID and its lazy handle are held across same-generation publication.
    let catalog = fixture.client.vector_index_catalog();
    let pin = catalog
        .acquire_pinned_read_views(
            &[(fixture.prefix.clone(), before.commit_id)],
            "bounded-consolidation-lazy-reader",
        )
        .await?;
    let old_lazy = old_lazy_index(&fixture, &before).await?;

    // Advance native DATA only after the proof was published. The index source
    // intentionally remains behind while a full-column suffix carries the truth.
    fixture
        .table
        .execute_upsert(vector_batch_values(&[(0, 20_000.0), (64, 0.01)]))
        .await?;
    let native_before = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    let current_version = native_before.partitions[0].version;
    assert!(before_proof.source_partition_version < current_version);
    let native_bytes = fixture.native_file_signature().await?;
    assert_eq!(fixture.native_nearest_ids(1).await?, vec![64]);
    let (before_ids, before_tail, before_mor) = fixture.indexed_query(1).await?;
    assert_eq!(before_ids, vec![64]);
    assert!(
        before_tail > 0,
        "the unindexed full-column suffix remains visible"
    );
    assert_eq!(
        before_mor, 0,
        "the verified source cut should use its bounded tail"
    );

    let claim = enqueue_consolidation_for_fixture(&fixture).await?;
    assert_eq!(claim.index_epoch, before_proof.index_epoch);
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_runs = 8;
    budget.max_duration = Duration::from_secs(60);
    let mut report = compact(&fixture, &claim, &budget).await?;
    assert_eq!(
        report.published_runs, 1,
        "one cluster is admitted per shard and pass: {report:?}"
    );
    let hot_clusters = per_cluster.values().filter(|count| **count > 2).count();
    if hot_clusters > 1 {
        assert!(
            report.remaining,
            "other dirty clusters remain after the first bounded pass"
        );
    }
    let mut runs = report.published_runs;
    for _ in 1..NLIST {
        if !report.remaining {
            break;
        }
        report = compact(&fixture, &claim, &budget).await?;
        runs += report.published_runs;
    }
    assert!(
        !report.remaining,
        "bounded passes must finish the finite fixture: {report:?}"
    );
    assert_eq!(
        runs, hot_clusters,
        "each dirty cluster is rewritten exactly once"
    );

    let after = fixture.exact_view().await?;
    assert_eq!(
        after.generation, before.generation,
        "encoded run replacement stays in its generation"
    );
    assert!(after.version > before.version);
    assert_eq!(
        after.header, before.header,
        "the existing quantization/codebook is fixed"
    );
    assert_eq!(after.mutation_head, before.mutation_head);
    assert_eq!(after.mutation_records, before.mutation_records);
    assert!(
        after.segments.len() < before.segments.len(),
        "published replacement reduces segment count"
    );
    assert_eq!(
        fixture.source_proof(after.commit_id).await?,
        before_proof,
        "consolidation does not catch the index source up to newer native files"
    );
    let current_after = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    assert_eq!(current_after.partitions[0].version, current_version);
    assert_eq!(
        fixture.native_file_signature().await?,
        native_bytes,
        "index consolidation/GC must not change native Vortex byte counts"
    );
    assert_eq!(fixture.native_nearest_ids(1).await?, vec![64]);

    let (after_ids, after_tail, after_mor) = fixture.indexed_query(1).await?;
    assert_eq!(
        after_ids,
        vec![64],
        "pending native suffix remains query-visible"
    );
    assert!(after_tail > 0);
    assert_eq!(after_mor, 0);
    assert_eq!(after_ids, before_ids);

    let old_names: HashSet<_> = before
        .segments
        .iter()
        .map(|segment| segment.filename.as_str())
        .collect();
    let new_names: HashSet<_> = after
        .segments
        .iter()
        .map(|segment| segment.filename.as_str())
        .collect();
    let obsolete: Vec<_> = old_names.difference(&new_names).copied().collect();
    assert!(
        !obsolete.is_empty(),
        "fixture needs old delta objects to fence"
    );
    let pinned_page = collect_registry_retirements(&fixture, &catalog).await?;
    assert_eq!(
        (pinned_page.objects_deleted, pinned_page.commits_deleted),
        (0, 0),
        "a same-generation replacement is not reclaimable, let alone while pinned"
    );
    for name in &obsolete {
        assert!(
            segment_object_exists(&fixture, name).await?,
            "the exact pinned old CID keeps {name} alive"
        );
    }
    // Fixed-codebook compaction must retain the old ANN outputs for every live
    // key, even though each cluster has been repacked into a new run segment.
    let old_hits = old_lazy
        .search(&QUERY, ROWS as usize, NLIST, 1)
        .map_err(|error| rootcause::report!("read pinned old lazy cut: {error}"))?;
    assert_eq!(old_hits.len(), ROWS as usize);
    assert_eq!(ids_from_hits(&old_hits).len(), ROWS as usize);
    let new_index = eager_index(&fixture, &after).await?;
    let new_hits = new_index
        .search(&QUERY, SearchParams::new(ROWS as usize, NLIST))
        .map_err(|error| {
            rootcause::report!("search compacted fixed-codebook index: {error}")
        })?;
    assert_eq!(
        score_signature(old_hits),
        score_signature(new_hits),
        "encoded replacement preserves the previous live-key distance scores"
    );

    // The old LazyIvfIndex reads the pinned cluster payloads above. After the
    // pin is released the registry still keeps same-generation replacements
    // fenced: the protocol only reclaims objects whose generation was switched
    // out, so the pass must be a no-op and must not touch the live view either.
    pin.release().await?;
    let released_page = collect_registry_retirements(&fixture, &catalog).await?;
    assert_eq!(
        (released_page.objects_deleted, released_page.commits_deleted),
        (0, 0),
        "only a generation switch makes replaced vector objects reclaimable"
    );
    for name in &obsolete {
        assert!(
            segment_object_exists(&fixture, name).await?,
            "same-generation objects are fenced, never deleted in place: {name}"
        );
    }
    for segment in &after.segments {
        assert!(
            segment_object_exists(&fixture, &segment.filename).await?,
            "the current index view remains intact"
        );
    }
    assert_eq!(
        fixture.native_file_signature().await?,
        native_bytes,
        "vector-index GC is isolated from native Vortex files"
    );
    assert!(
        fixture
            .client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn final_catchup_requeues_four_bucket_debt_until_idle_without_more_native_writes()
-> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;

    let f = Fixture::with_layout(4, 1).await?;
    f.add_verified_rewrites(7).await?;
    let catalog = f.client.vector_index_catalog();
    let mut before = BTreeMap::new();
    for bucket in 0..4 {
        let prefix = canonical_index_prefix(
            &f.info.table_path,
            "-5",
            bucket,
            IndexKind::Vector,
            "vec",
        )?;
        let view = catalog.resolve(&prefix).await?.unwrap();
        assert_eq!(
            view.segments.len(),
            8,
            "one base and seven deltas in bucket {bucket}"
        );
        before.insert(prefix, view);
    }
    let ids: Vec<_> = (0..ROWS * 4).collect();
    f.table.execute_upsert(vector_batch(&ids, 0)).await?;
    // This is the last native write. All subsequent calls must service only
    // vector maintenance, including the debt created after consolidation ran.
    let native_before = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let target = native_before.partitions[0].version;
    // A deferred declaration starts at epoch 0, but the first worker build
    // flips `vector_index_available` (an epoch-bumping table-property change)
    // before capturing its source proof, so the steady-state target epoch is
    // the one currently persisted. Derive it instead of assuming 0.
    let target_epoch = {
        let info = f
            .client
            .get_table_info_by_table_id(&f.info.table_id)
            .await?
            .expect("fixture table metadata");
        serde_json::from_str::<serde_json::Value>(&info.properties)?
            .get("vector_index_epoch")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0)
    };
    let native_files = f.native_file_signature().await?;
    let native_contents = native_before
        .data_files
        .iter()
        .map(|file| {
            let path =
                lakesoul_metadata::index_source::canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(path)?))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let config = VectorWorkerConfig {
        table_id: Some(f.info.table_id.clone()),
        bounded_consolidation: true,
        ..Default::default()
    };
    let crossed = run_vector_maintenance_once(
        f.client.clone(),
        "final-catchup",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(crossed.failed, 0, "{crossed:?}");
    assert_eq!(crossed.catchup.published, 4, "{crossed:?}");
    assert_eq!(
        crossed.consolidated_runs, 0,
        "the pre-catchup shards are within threshold"
    );
    assert_eq!(crossed.yielded, 1);
    let status = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(status.requested_actions, MaintenanceActions::CONSOLIDATE);
    assert_eq!(status.state, MaintenanceState::Pending);
    assert_eq!(status.completed_source_version, target);
    assert_eq!(status.completed_index_epoch, target_epoch);
    let target_key = format!("v{target}:e{target_epoch}");
    let checkpoint = &status.progress["targets"][&target_key]["vector_consolidation"];
    assert_eq!(checkpoint["pass_has_debt"], true);
    assert_eq!(checkpoint["remaining"], true);
    let mut crossed_proofs = BTreeMap::new();
    for (prefix, base) in &before {
        let view = catalog.resolve(prefix).await?.unwrap();
        assert_eq!(view.generation, base.generation);
        assert_eq!(
            view.segments.len(),
            9,
            "the final catchup crosses the threshold"
        );
        let proof = f.source_proof(view.commit_id).await?;
        assert_eq!(proof.source_partition_version, target);
        assert!(proof.visibility_complete);
        crossed_proofs.insert(prefix.clone(), proof);
    }
    assert_eq!(f.native_nearest_ids(1).await?, vec![0]);
    assert_eq!(f.indexed_query(1).await?.0, vec![0]);

    let mut runs = 0;
    let mut idle = false;
    for pass in 0..12 {
        let report = run_vector_maintenance_once(
            f.client.clone(),
            &format!("drain-debt-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(
            report.catchup,
            vector_maintenance::VerifiedMaintenanceReport::default(),
            "consolidation must not replay catchup"
        );
        runs += report.consolidated_runs;
        let status = f
            .client
            .maintenance_status(&f.info.table_id, "-5")
            .await?
            .unwrap();
        assert_eq!(status.completed_source_version, target);
        assert_eq!(status.completed_index_epoch, target_epoch);
        if status.state == MaintenanceState::Idle {
            assert_eq!(status.requested_actions.bits(), 0);
            idle = true;
            break;
        }
        assert_eq!(status.requested_actions, MaintenanceActions::CONSOLIDATE);
    }
    assert!(
        idle,
        "finite four-bucket debt must terminate after native writes stop"
    );
    assert_eq!(runs, 4, "each one-cluster bucket needs one encoded rewrite");
    for (prefix, base) in &before {
        let after = catalog.resolve(prefix).await?.unwrap();
        assert!(after.segments.len() <= 8);
        assert_eq!(after.generation, base.generation);
        assert_eq!(after.header, base.header);
        assert_eq!(
            f.source_proof(after.commit_id).await?,
            crossed_proofs[prefix]
        );
    }
    let stable = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    assert_eq!(
        stable.partitions, native_before.partitions,
        "native versions and snapshot UUID order stay fixed"
    );
    assert_eq!(stable.data_files, native_before.data_files);
    assert_eq!(f.native_file_signature().await?, native_files);
    for (path, bytes) in native_contents {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    assert_eq!(f.indexed_query(1).await?.0, vec![0]);
    let restart = run_vector_maintenance_once(
        f.client.clone(),
        "debt-idle",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(
        restart.claimed, 0,
        "no publication and no debt converge to idle"
    );
    f.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_poll_follows_productive_consolidation_with_remaining_debt() -> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;

    let fixture = Fixture::with_layout(8, 1).await?;
    fixture.add_verified_rewrites(7).await?;
    let ids = (0..ROWS * 8).collect::<Vec<_>>();
    fixture.table.execute_upsert(vector_batch(&ids, 1)).await?;
    let before = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    let config = VectorWorkerConfig {
        table_id: Some(fixture.info.table_id.clone()),
        bounded_consolidation: true,
        ready_consolidation_poll: Some(Duration::from_millis(250)),
        ..Default::default()
    };
    let catchup = run_vector_maintenance_once(
        fixture.client.clone(),
        "ready-poll-catchup",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(catchup.catchup.delta, 8, "{catchup:?}");
    assert!(!catchup.catchup_elapsed.is_zero());
    assert_eq!(catchup.consolidation_published_work, Default::default());
    assert_eq!(catchup.ready_consolidation_claims, 0);
    let cut = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    let mut ready_claims = 0;
    let mut runs = 0;
    let mut work = lakesoul_vector::compaction::EncodedCompactionStats::default();
    let mut idle = false;
    for pass in 0..12 {
        let report = run_vector_maintenance_once(
            fixture.client.clone(),
            &format!("ready-poll-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.catchup.published, 0, "{report:?}");
        assert_eq!(report.catchup_elapsed, Duration::ZERO);
        assert!(!report.consolidation_elapsed.is_zero());
        assert_eq!(report.consolidation_admitted_runs, report.consolidated_runs);
        assert_eq!(report.consolidation_publication_conflicts, 0);
        let published = report.consolidation_published_work;
        assert_eq!(published.segments_after, report.consolidated_runs);
        work.physical_before += published.physical_before;
        work.live_after += published.live_after;
        work.bytes_before += published.bytes_before;
        work.bytes_after += published.bytes_after;
        work.segments_before += published.segments_before;
        work.segments_after += published.segments_after;
        runs += report.consolidated_runs;
        ready_claims += report.ready_consolidation_claims;
        let status = fixture
            .client
            .maintenance_status(&fixture.info.table_id, "-5")
            .await?
            .unwrap();
        assert_eq!(
            status.completed_source_version,
            before.partitions[0].version
        );
        if status.state == MaintenanceState::Idle {
            assert_eq!(report.ready_consolidation_claims, 0);
            idle = true;
            break;
        }
        assert_eq!(status.requested_actions, MaintenanceActions::CONSOLIDATE);
    }
    assert!(
        idle && ready_claims > 0,
        "idle={idle}, ready_claims={ready_claims}"
    );
    assert_eq!(runs, 8);
    let after = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    assert_eq!(after.partitions, before.partitions);
    assert_eq!(after.data_files, before.data_files);
    let delta_totals = |snapshot: &lakesoul_metadata::VectorBatchMetadata| {
        snapshot
            .index_views
            .values()
            .flat_map(|view| &view.segments)
            .filter(|entry| entry.segment_version > 0)
            .fold((0usize, 0usize, 0u64), |(segments, rows, bytes), entry| {
                (
                    segments + 1,
                    rows + entry.num_vectors as usize,
                    bytes + entry.file_size,
                )
            })
    };
    assert_eq!(
        (
            work.segments_before,
            work.physical_before,
            work.bytes_before
        ),
        delta_totals(&cut)
    );
    assert_eq!(
        (work.segments_after, work.live_after, work.bytes_after),
        delta_totals(&after)
    );
    assert!(work.physical_before > work.live_after);
    assert_eq!(
        fixture.indexed_query(1).await?.0,
        fixture.native_nearest_ids(1).await?
    );
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_catchup_only_requeues_only_consolidation() -> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;
    let f = Fixture::new().await?;
    if let Some(claim) = f
        .client
        .claim_maintenance_actions_for_partition(
            "finish-fixture-conso",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            MaintenanceActions::CONSOLIDATE,
        )
        .await?
    {
        assert!(
            f.client
                .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
                .await?
        );
    }
    f.table
        .execute_upsert(vector_batch(&(0..ROWS).collect::<Vec<_>>(), 0))
        .await?;
    let native = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let version = native.partitions[0].version;
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            version,
            0,
            MaintenanceActions::INDEX_CATCHUP,
            0,
        )?)
        .await?;
    let config = VectorWorkerConfig {
        table_id: Some(f.info.table_id.clone()),
        bounded_consolidation: true,
        ..Default::default()
    };
    let caught = run_vector_maintenance_once(
        f.client.clone(),
        "catchup-only",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(caught.failed, 0, "{caught:?}");
    assert_eq!(caught.catchup.published, 1);
    assert_eq!(caught.consolidated_runs, 0);
    let pending = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(pending.requested_actions, MaintenanceActions::CONSOLIDATE);
    assert_eq!(pending.completed_source_version, version);
    let checked = run_vector_maintenance_once(
        f.client.clone(),
        "conso-only",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(checked.failed, 0, "{checked:?}");
    assert_eq!(
        checked.catchup,
        vector_maintenance::VerifiedMaintenanceReport::default()
    );
    let idle = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(idle.state, MaintenanceState::Idle);
    assert_eq!(idle.requested_actions.bits(), 0);
    assert_eq!(idle.completed_source_version, version);
    let stable = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    assert_eq!(stable.partitions, native.partitions);
    assert_eq!(stable.data_files, native.data_files);
    f.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catchup_only_crash_before_receipt_keeps_consolidation_durable() -> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;

    let f = Fixture::with_layout(4, 1).await?;
    f.add_verified_rewrites(7).await?;
    // Remove the setup's pending consolidation bit so the crash occurs on
    // a genuinely catchup-only captured mask.
    if let Some(claim) = f
        .client
        .claim_maintenance_actions_for_partition(
            "finish-crash-fixture",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            MaintenanceActions::CONSOLIDATE,
        )
        .await?
    {
        assert!(
            f.client
                .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
                .await?
        );
    }
    f.table
        .execute_upsert(vector_batch(&(0..ROWS * 4).collect::<Vec<_>>(), 0))
        .await?;
    // No native writes occur after this final threshold-crossing source version.
    let native = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let version = native.partitions[0].version;
    let native_files = f.native_file_signature().await?;
    let native_bytes = native
        .data_files
        .iter()
        .map(|file| {
            let path =
                lakesoul_metadata::index_source::canonical_source_path(&file.path)?;
            Ok((path.clone(), std::fs::read(path)?))
        })
        .collect::<Result<Vec<_>>>()?;
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            version - 1,
            0,
            MaintenanceActions::INDEX_CATCHUP,
            0,
        )?)
        .await?;
    let abandoned = f
        .client
        .claim_maintenance_actions_for_partition(
            "crash-after-publish",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            MaintenanceActions::INDEX_CATCHUP,
        )
        .await?
        .unwrap();
    assert_eq!(abandoned.actions, MaintenanceActions::INDEX_CATCHUP);
    // Production now performs this durable enqueue before constructing the
    // catchup future. Simulate the same boundary with real queue state.
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            abandoned.source_version,
            abandoned.index_epoch,
            MaintenanceActions::CONSOLIDATE,
            abandoned.priority,
        )?)
        .await?;
    let protected = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(protected.lease_token, abandoned.lease_token);
    assert_eq!(
        protected.requested_actions,
        MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE
    );
    let publication = vector_maintenance::maintain_claimed_vector_indexes(
        f.client.as_ref(),
        &abandoned,
        &["id".into()],
        &HashMap::new(),
    )
    .await?;
    assert_eq!(publication.published, 4);
    assert!(abandoned.source_version < version);
    // The worker published the current snapshot while owning an earlier
    // target. Coalescing a newer queue target has no post-publication receipt.
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            version,
            0,
            MaintenanceActions::INDEX_CATCHUP,
            0,
        )?)
        .await?;
    // Stop here: no post-publication marker and no queue completion. Expire
    // only this test claim instead of cancelling uploads or sleeping for TTL.
    let pool = f.client.pooled_client().lock().await.clone();
    assert_eq!(pool.execute(
        "update maintenance_queue set lease_until=clock_timestamp()-interval '1 second' where table_id=$1 and partition_desc='-5' and lease_token=$2",
        lakesoul_metadata::QueryType::RW, &[&f.info.table_id,&abandoned.lease_token],
    ).await?, 1);
    let status = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert!(status.completed_source_version < version);
    assert_eq!(status.desired_source_version, version);
    assert_eq!(
        status.progress["targets"][format!("v{version}:e0")],
        serde_json::Value::Null
    );
    assert_eq!(
        status.progress["targets"][abandoned.target_key()]["vector_consolidation"],
        serde_json::Value::Null
    );
    let catalog = f.client.vector_index_catalog();
    let mut proofs = BTreeMap::new();
    for bucket in 0..4 {
        let prefix = canonical_index_prefix(
            &f.info.table_path,
            "-5",
            bucket,
            IndexKind::Vector,
            "vec",
        )?;
        let view = catalog.resolve(&prefix).await?.unwrap();
        assert_eq!(view.segments.len(), 9);
        proofs.insert(prefix, f.source_proof(view.commit_id).await?);
    }
    let config = VectorWorkerConfig {
        table_id: Some(f.info.table_id.clone()),
        bounded_consolidation: true,
        ..Default::default()
    };
    let resumed = run_vector_maintenance_once(
        f.client.clone(),
        "recover-crash-window",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(resumed.failed, 0, "{resumed:?}");
    assert_eq!(
        resumed.catchup.published, 0,
        "retry observes the already committed source proof"
    );
    assert!(
        resumed.consolidated_runs > 0,
        "durable intent must survive the missing receipt"
    );
    assert_eq!(
        resumed.deferred_catchup, 1,
        "a published physical stage yields catch-up to its own pass: {resumed:?}"
    );
    let mut catchup_noop = 0;
    let mut idle = false;
    for pass in 0..12 {
        let status = f
            .client
            .maintenance_status(&f.info.table_id, "-5")
            .await?
            .unwrap();
        if status.state == MaintenanceState::Idle {
            assert_eq!(status.requested_actions.bits(), 0);
            assert_eq!(status.completed_source_version, version);
            idle = true;
            break;
        }
        let report = run_vector_maintenance_once(
            f.client.clone(),
            &format!("crash-debt-drain-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.catchup.published, 0);
        catchup_noop += report.catchup.noop;
    }
    assert!(idle);
    assert_eq!(
        catchup_noop, 4,
        "the deferred catch-up pass observes the committed proof for all four buckets"
    );
    for (prefix, proof) in proofs {
        let view = catalog.resolve(&prefix).await?.unwrap();
        assert!(view.segments.len() <= 8);
        assert_eq!(f.source_proof(view.commit_id).await?, proof);
    }
    let stable = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    assert_eq!(stable.partitions, native.partitions);
    assert_eq!(stable.data_files, native.data_files);
    assert_eq!(f.native_file_signature().await?, native_files);
    for (path, bytes) in native_bytes {
        assert_eq!(std::fs::read(path)?, bytes);
    }
    f.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consolidation_cursor_survives_small_pages_new_target_and_backoff() -> Result<()>
{
    use lakesoul_metadata::maintenance::MaintenanceState;
    let f = Fixture::with_layout(4, 1).await?;
    f.add_verified_rewrites(3).await?;
    let native = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let version = native.partitions[0].version;
    let completed_before = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    let mut claim = f.claim_consolidation().await?;
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_shards = 1;
    budget.max_runs = 1;
    budget.max_duration = Duration::from_secs(60);
    let first = compact(&f, &claim, &budget).await?;
    assert_eq!(first.published_runs, 1);
    assert!(first.remaining);
    let first_cursor = first.resume_after.clone().expect("other buckets remain");
    let receipt = serde_json::json!({"vector_consolidation":{
        "bounded":true,"remaining":first.remaining,"resume_after":first.resume_after,
        "pass_has_debt":first.pass_has_debt,"index_epoch":claim.index_epoch,
        "cursor_lease_token":claim.lease_token.to_string()
    }});
    assert!(
        f.client
            .record_maintenance_progress(&claim, &receipt)
            .await?
    );

    // Coalesce newer DATA while the current owner is running. Its physical
    // cursor must survive both the new target and a failed job retry.
    f.table
        .execute_upsert(vector_batch(&(0..ROWS * 4).collect::<Vec<_>>(), 0))
        .await?;
    let newer = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let newer_version = newer.partitions[0].version;
    assert!(newer_version > version);
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            newer_version,
            0,
            MaintenanceActions::CONSOLIDATE,
            0,
        )?)
        .await?;
    let running = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(running.lease_token, claim.lease_token);
    assert_eq!(running.state, MaintenanceState::Running);
    assert!(
        f.client
            .fail_maintenance(&claim, "injected consolidation retry")
            .await?
    );
    let failed = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(failed.state, MaintenanceState::Backoff);
    assert_eq!(failed.attempts, 1);
    assert!(
        failed
            .last_error
            .as_deref()
            .unwrap_or_default()
            .contains("injected")
    );
    let pool = f.client.pooled_client().lock().await.clone();
    // Move only the isolated queue retry deadline; no sleep or native state
    // mutation is needed to make the fixture deterministic.
    pool.execute(
        "update maintenance_queue set next_run_at=clock_timestamp()+interval '1 hour' where table_id=$1 and partition_desc='-5'",
        lakesoul_metadata::QueryType::RW, &[&f.info.table_id],
    ).await?;
    assert!(
        f.client
            .claim_maintenance_actions_for_partition(
                "not-due",
                &f.info.table_id,
                "-5",
                Duration::from_secs(120),
                MaintenanceActions::CONSOLIDATE,
            )
            .await?
            .is_none()
    );
    pool.execute(
        "update maintenance_queue set next_run_at=clock_timestamp() where table_id=$1 and partition_desc='-5'",
        lakesoul_metadata::QueryType::RW, &[&f.info.table_id],
    ).await?;
    let old_claim = claim;
    claim = f
        .client
        .claim_maintenance_actions_for_partition(
            "resumed-small-page",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            MaintenanceActions::CONSOLIDATE,
        )
        .await?
        .unwrap();
    assert!(claim.lease_token > old_claim.lease_token);
    assert_eq!(claim.source_version, newer_version);
    assert_eq!(claim.actions, MaintenanceActions::CONSOLIDATE);
    let stored =
        &claim.progress["targets"][old_claim.target_key()]["vector_consolidation"];
    assert_eq!(stored["resume_after"], first_cursor);
    assert!(
        !f.client
            .record_maintenance_progress(&old_claim, &receipt)
            .await?
    );

    let snapshot_bytes = f.native_file_signature().await?;
    let mut visited = vec![first_cursor.clone()];
    budget.start_after = Some(first_cursor);
    budget.prior_page_debt = first.pass_has_debt;
    for page in 0..4 {
        let result = compact(&f, &claim, &budget).await?;
        assert_eq!(
            result.published_runs, 1,
            "each next page visits the next hot bucket: {result:?}"
        );
        if let Some(cursor) = &result.resume_after {
            assert!(visited.last().is_none_or(|previous| previous < cursor));
            visited.push(cursor.clone());
        }
        if !result.remaining {
            assert!(
                page < 3,
                "the first page already serviced one of four buckets"
            );
            break;
        }
        budget.start_after = result.resume_after;
        budget.prior_page_debt = result.pass_has_debt;
    }
    for bucket in 0..4 {
        let prefix = canonical_index_prefix(
            &f.info.table_path,
            "-5",
            bucket,
            IndexKind::Vector,
            "vec",
        )?;
        let view = f
            .client
            .vector_index_catalog()
            .resolve(&prefix)
            .await?
            .unwrap();
        assert_eq!(view.segments.len(), 2, "later buckets must not be starved");
        assert_eq!(
            f.source_proof(view.commit_id)
                .await?
                .source_partition_version,
            version
        );
    }
    assert!(
        f.client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    let done = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(
        done.completed_source_version,
        completed_before.completed_source_version
    );
    assert_eq!(
        done.completed_index_epoch,
        completed_before.completed_index_epoch
    );
    assert!(done.completed_source_version < newer_version);
    let after = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    assert_eq!(after.partitions, newer.partitions);
    assert_eq!(after.data_files, newer.data_files);
    assert_eq!(f.native_file_signature().await?, snapshot_bytes);
    f.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_byte_run_budget_defers_without_partial_publication() -> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_verified_rewrites(3).await?;
    let before = fixture.exact_view().await?;
    let proof = fixture.source_proof(before.commit_id).await?;
    let claim = enqueue_consolidation_for_fixture(&fixture).await?;
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_runs = 8;
    budget.max_duration = Duration::from_secs(60);
    budget.run.max_input_bytes = 1;
    let report = compact(&fixture, &claim, &budget).await?;
    assert_eq!(
        report.published_runs, 0,
        "a real delta run exceeds one byte: {report:?}"
    );
    assert_eq!(report.published_shards, 0);
    assert_eq!(report.admitted_runs, 0);
    assert_eq!(report.publication_conflicts, 0);
    assert_eq!(report.published_work, Default::default());
    assert_eq!(report.deferred_shards, 1);
    assert_eq!(report.budget_skipped_shards, 0);
    // Debt convergence (see `debt_convergence_tests`): the shard records debt
    // and is deferred, but a pass that published nothing must settle instead of
    // re-queueing forever; a later native advance re-enqueues consolidation.
    assert!(report.pass_has_debt);
    assert!(!report.remaining);
    let after = fixture.exact_view().await?;
    assert_eq!(
        after.commit_id, before.commit_id,
        "budget rejection cannot publish a partial view"
    );
    assert_eq!(after.segments, before.segments);
    assert_eq!(after.header, before.header);
    assert_eq!(after.mutation_head, before.mutation_head);
    assert_eq!(fixture.source_proof(after.commit_id).await?, proof);
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_worker_separates_physical_progress_from_data_catchup() -> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;
    let f = Fixture::new().await?;
    f.add_verified_rewrites(3).await?;
    let mask = MaintenanceActions::INDEX_CATCHUP | MaintenanceActions::CONSOLIDATE;
    // The fixture's index is currently proven current, so finish any older
    // queued vector work before advancing DATA without indexing it.
    if let Some(claim) = f
        .client
        .claim_maintenance_actions_for_partition(
            "bounded-worker-baseline",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            mask,
        )
        .await?
    {
        assert!(f.client.complete_maintenance(&claim).await?);
    }
    let old = f.exact_view().await?;
    let proof = f.source_proof(old.commit_id).await?;
    f.table
        .execute_upsert(vector_batch_values(&[(0, 50.0), (64, 0.0)]))
        .await?;
    let native = f
        .client
        .vector_batch_metadata(&f.info.table_id)
        .await?
        .unwrap();
    let target = native.partitions[0].version;
    assert!(target > proof.source_partition_version);
    // Explicitly cancel only old vector actions without acknowledging DATA;
    // this leaves a genuine consolidation-only request for the worker.
    if let Some(claim) = f
        .client
        .claim_maintenance_actions_for_partition(
            "bounded-worker-cancel-catchup",
            &f.info.table_id,
            "-5",
            Duration::from_secs(120),
            mask,
        )
        .await?
    {
        assert!(
            f.client
                .complete_vector_actions(&claim, claim.actions, false)
                .await?
        );
    }
    f.client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &f.info.table_id,
            "-5",
            target,
            0,
            MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;
    let before = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    let config = VectorWorkerConfig {
        table_id: Some(f.info.table_id.clone()),
        max_segments_per_cluster: 2,
        bounded_consolidation: true,
        ..Default::default()
    };
    let mut rewritten = 0;
    for pass in 0..NLIST {
        let report = run_vector_maintenance_once(
            f.client.clone(),
            &format!("bounded-worker-pass-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(
            report.catchup.published, 0,
            "conso-only must not force catchup: {report:?}"
        );
        assert_eq!(
            report.catchup.noop, 0,
            "even no-op catchup must not be invoked: {report:?}"
        );
        rewritten += report.consolidated_runs;
        let status = f
            .client
            .maintenance_status(&f.info.table_id, "-5")
            .await?
            .unwrap();
        assert_eq!(
            status.completed_source_version,
            before.completed_source_version
        );
        assert_eq!(status.completed_index_epoch, before.completed_index_epoch);
    }
    assert!(rewritten > 0);
    let consolidated = f.exact_view().await?;
    assert_eq!(consolidated.generation, old.generation);
    assert_eq!(consolidated.header, old.header);
    assert_eq!(consolidated.mutation_head, old.mutation_head);
    assert_eq!(f.source_proof(consolidated.commit_id).await?, proof);
    let pending = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(pending.state, MaintenanceState::Pending);
    assert_eq!(pending.requested_actions.bits(), 0);
    assert!(pending.completed_source_version < target);
    let (ids, tail, mor) = f.indexed_query(1).await?;
    assert_eq!(ids, vec![64]);
    assert!(tail > 0);
    assert_eq!(mor, 0);
    // A separate reconciliation pass can now discover and perform catchup.
    let caught = run_vector_maintenance_once(
        f.client.clone(),
        "bounded-worker-catchup",
        HashMap::new(),
        &config,
    )
    .await?;
    assert_eq!(caught.failed, 0, "{caught:?}");
    assert!(caught.catchup.published > 0, "{caught:?}");
    let mut done = f
        .client
        .maintenance_status(&f.info.table_id, "-5")
        .await?
        .unwrap();
    assert_eq!(done.requested_actions, MaintenanceActions::CONSOLIDATE);
    assert!(done.completed_source_version >= target);
    for pass in 0..NLIST + 2 {
        if done.state == MaintenanceState::Idle {
            break;
        }
        let checked = run_vector_maintenance_once(
            f.client.clone(),
            &format!("bounded-worker-after-catchup-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(checked.failed, 0, "{checked:?}");
        assert_eq!(checked.catchup.published, 0);
        assert_eq!(checked.catchup.noop, 0);
        done = f
            .client
            .maintenance_status(&f.info.table_id, "-5")
            .await?
            .unwrap();
    }
    assert_eq!(done.state, MaintenanceState::Idle);
    assert_eq!(f.native_nearest_ids(1).await?, vec![64]);
    let latest = f.exact_view().await?;
    assert_eq!(
        f.source_proof(latest.commit_id)
            .await?
            .source_partition_version,
        target
    );
    f.cleanup().await?;
    Ok(())
}

/// Deterministic A/B for automatic consolidation: two identical fixtures are
/// driven to the same segment floor, one with the legacy threshold-only budget
/// and one with the occupancy-watermark policy. The watermark arm may use the
/// larger bounded passes that the worker enables in automatic mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watermark_consolidation_needs_fewer_rounds_than_the_legacy_threshold()
-> Result<()> {
    async fn drive(
        rewrites: usize,
        policy: Option<vector_consolidation::ConsolidationWatermark>,
    ) -> Result<(usize, usize, usize)> {
        let fixture = Fixture::with_layout(1, NLIST).await?;
        fixture.add_verified_rewrites(rewrites).await?;
        let before = fixture.exact_view().await?;
        let claim = enqueue_consolidation_for_fixture(&fixture).await?;
        let mut budget = vector_consolidation::VectorConsolidationBudget::default();
        budget.max_duration = Duration::from_secs(120);
        if policy.is_some() {
            budget.max_runs = 8;
            budget.max_shards = 16;
        }
        budget.watermark = policy;
        let mut rounds = 0usize;
        let mut runs = 0usize;
        let mut report = compact(&fixture, &claim, &budget).await?;
        rounds += 1;
        runs += report.published_runs;
        while report.remaining && rounds < 128 {
            report = compact(&fixture, &claim, &budget).await?;
            rounds += 1;
            runs += report.published_runs;
        }
        assert!(!report.remaining, "fixture must terminate: {report:?}");
        let after = fixture.exact_view().await?;
        eprintln!(
            "watermark A/B: policy={policy:?} before_segments={} after_segments={} rounds={rounds} runs={runs}",
            before.segments.len(),
            after.segments.len(),
        );
        fixture.cleanup().await?;
        Ok((rounds, runs, after.segments.len()))
    }

    let legacy = drive(12, None).await?;
    let watermark = drive(
        12,
        Some(vector_consolidation::ConsolidationWatermark {
            target_segments: 2,
            target_bytes: 8 * 1024 * 1024,
            target_mutation_records: 16,
        }),
    )
    .await?;
    assert_eq!(
        legacy.2, watermark.2,
        "both policies must reach the same segment floor: {legacy:?} vs {watermark:?}"
    );
    assert!(
        watermark.0 * 10 <= legacy.0 * 7,
        "watermark policy must cut rounds by at least 30%: legacy={legacy:?} watermark={watermark:?}"
    );
    Ok(())
}

/// The automatic mode needs no manual consolidation calls: a single worker
/// configuration converges a debt backlog to the layout floor by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watermark_worker_converges_without_manual_passes() -> Result<()> {
    use lakesoul_datafusion::vector_worker::{
        VectorWorkerConfig, run_vector_maintenance_once,
    };
    use lakesoul_metadata::maintenance::MaintenanceState;

    let fixture = Fixture::with_layout(1, NLIST).await?;
    // The automatic policy admits work only above its occupancy target
    // (default 8 segments per cluster), so 7 rewrites (base + 7 deltas) would
    // sit exactly at the target. One more rewrite creates real debt.
    fixture.add_verified_rewrites(9).await?;
    let before = fixture.exact_view().await?;
    assert!(before.segments.len() > 8, "fixture must start with debt");
    let snapshot = fixture
        .client
        .vector_batch_metadata(&fixture.info.table_id)
        .await?
        .unwrap();
    let partition = &snapshot.partitions[0];
    fixture
        .client
        .enqueue_maintenance(&MaintenanceRequest::new(
            &fixture.info.table_id,
            &partition.partition_desc,
            partition.version,
            0,
            MaintenanceActions::CONSOLIDATE,
            i32::MAX,
        )?)
        .await?;
    let config = VectorWorkerConfig {
        table_id: Some(fixture.info.table_id.clone()),
        bounded_consolidation: true,
        watermark_consolidation: true,
        max_segments_per_cluster: 2,
        consolidation_runs_per_publication: 2,
        poll_interval_millis: Some(100),
        ..Default::default()
    };
    let mut idle = false;
    let mut passes = 0usize;
    for pass in 0..64 {
        let report = run_vector_maintenance_once(
            fixture.client.clone(),
            &format!("watermark-worker-{pass}"),
            HashMap::new(),
            &config,
        )
        .await?;
        assert_eq!(report.failed, 0, "{report:?}");
        passes += 1;
        let status = fixture
            .client
            .maintenance_status(&fixture.info.table_id, &partition.partition_desc)
            .await?
            .unwrap();
        if status.state == MaintenanceState::Idle {
            idle = true;
            break;
        }
    }
    assert!(idle, "worker must converge without manual consolidation");
    let after = fixture.exact_view().await?;
    assert!(
        after.segments.len() < before.segments.len(),
        "worker must reduce the segment count: before={} after={}",
        before.segments.len(),
        after.segments.len()
    );
    eprintln!(
        "watermark worker: before_segments={} after_segments={} passes={passes}",
        before.segments.len(),
        after.segments.len(),
    );
    fixture.cleanup().await?;
    Ok(())
}

/// The read-only statistics view reports both queue watermarks and the real
/// per-shard segment/byte occupancy without mutating anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_only_shard_watermarks_summarize_current_views() -> Result<()> {
    use lakesoul_datafusion::vector_maintenance::vector_maintenance_stats;

    let fixture = Fixture::with_layout(2, NLIST).await?;
    fixture.add_verified_rewrites(3).await?;
    let table_id = fixture.info.table_id.clone();
    let stats = vector_maintenance_stats(&fixture.client, Some(&table_id), 64).await?;
    assert_eq!(stats["table_id"].as_str(), Some(table_id.as_str()));
    let shards = &stats["shards"];
    assert_eq!(shards["shards"].as_u64(), Some(2), "{shards}");
    assert_eq!(shards["truncated"], false, "{shards}");
    assert!(
        shards["totals"]["segments"].as_u64().unwrap_or(0) > 0,
        "{shards}"
    );
    assert!(
        shards["totals"]["encoded_bytes"].as_u64().unwrap_or(0) > 0,
        "{shards}"
    );
    let entries = shards["entries"].as_array().expect("entries array");
    assert_eq!(entries.len(), 2);
    for entry in entries {
        assert!(entry["segments"].as_u64().unwrap_or(0) >= 1, "{entry}");
        assert!(
            entry["max_cluster_segments"].as_u64().unwrap_or(0) >= 1,
            "{entry}"
        );
    }

    // The queue view is still available in the same call.
    assert!(stats["entries"].is_array(), "queue entries included");

    // A smaller limit pages the shard list deterministically.
    let page = vector_maintenance_stats(&fixture.client, Some(&table_id), 1).await?;
    assert_eq!(page["shards"]["shards"].as_u64(), Some(1));
    assert_eq!(page["shards"]["truncated"], true);

    // Repeated reads are stable: the view must not mutate the catalog.
    let again = vector_maintenance_stats(&fixture.client, Some(&table_id), 64).await?;
    assert_eq!(again["shards"], stats["shards"]);

    // Shard statistics need a concrete table.
    assert!(
        vector_maintenance_stats(&fixture.client, None, 8)
            .await
            .is_err()
    );
    fixture.cleanup().await?;
    Ok(())
}
