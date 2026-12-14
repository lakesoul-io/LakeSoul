// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Same-cut vector consolidation batches publish disjoint runs atomically.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Float32Builder, Int64Array, ListBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use lakesoul_common::IndexKind;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config, vector_consolidation, vector_maintenance,
};
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::index::prefix::canonical_index_prefix;
use lakesoul_metadata::QueryType;
use lakesoul_metadata::index_catalog::{
    CommitMode, IndexCommitView, VectorRunReplacement, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    IndexSourceCapture, IndexSourceSnapshot, canonical_source_path,
};
use lakesoul_metadata::maintenance::{MaintenanceActions, MaintenanceRequest};
use lakesoul_vector::rabitq::ivf::IdAndVecBatch;
use lakesoul_vector::rabitq::ivf::builder::IvfRabitqBuilder;
use lakesoul_vector::rabitq::mutation::load_state;
use lakesoul_vector::rabitq::segment::{IndexStore, read_segment_full};
use lakesoul_vector::vector_commit::commit_vector_build_with_source;
use lakesoul_vector::{
    IndexHeader, IndexKey, IvfRabitqIndex, SearchParams, SegmentEntry,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use rootcause::Report;

const DIM: usize = 8;
const CLUSTERS: usize = 4;
const ROWS_PER_CLUSTER: i64 = 128;
type Result<T> = std::result::Result<T, Report>;
type ScoreMap = BTreeMap<IndexKey, u32>;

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

fn vector(id: i64, value: Option<f32>) -> Vec<f32> {
    if let Some(value) = value {
        return vec![value; DIM];
    }
    let cluster = id / ROWS_PER_CLUSTER;
    let center = [-150.0, -50.0, 50.0, 150.0][cluster as usize];
    (0..DIM)
        .map(|dimension| {
            center + ((id as usize * 13 + dimension * 7) % 101) as f32 * 0.0002
        })
        .collect()
}

fn vector_batch(ids: &[i64]) -> arrow::record_batch::RecordBatch {
    vector_batch_values(&ids.iter().map(|id| (*id, None)).collect::<Vec<_>>())
}

fn vector_batch_values(rows: &[(i64, Option<f32>)]) -> arrow::record_batch::RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    for (id, value) in rows {
        for component in vector(*id, *value) {
            vectors.values().append_value(component);
        }
        vectors.append(true);
    }
    arrow::record_batch::RecordBatch::try_new(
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

struct Fixture {
    _root: tempfile::TempDir,
    client: Arc<MetaDataClient>,
    table: LakeSoulTable,
    table_id: String,
    table_path: String,
    prefix: String,
    store: Arc<dyn ObjectStore>,
}

impl Fixture {
    async fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let client = Arc::new(MetaDataClient::from_env().await?);
        let ctx = create_lakesoul_session_ctx_with_config(
            Arc::clone(&client),
            &CoreArgs::default(),
            create_lakesoul_session_config()?.with_batch_size(512),
        )?;
        let name = format!(
            "vector_consolidation_batch_{}",
            uuid::Uuid::new_v4().simple()
        );
        let config = serde_json::json!([{
            "column": "vec",
            "dim": DIM,
            "nlist": CLUSTERS,
            "total_bits": 7,
            "metric": "L2",
            "rebuild_mode": "none",
            "gc_enabled": false,
        }]);
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE \"lakesoul\".default.{name} \
             (id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[]) STORED AS LAKESOUL \
             LOCATION '{}' OPTIONS ('vector_index_columns' '{config}', \
             'hashBucketNum' '1', 'file_format' 'vortex', 'vector_index_maintenance' 'deferred', \
             'vector_maintenance' '{{\"mode\":\"balanced\"}}')",
            root.path().join(&name).display(),
        ))
        .await?
        .collect()
        .await?;
        let mut info = client
            .get_table_info_by_table_name(&name, "default")
            .await?
            .expect("created table info");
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
            Arc::clone(&client),
            info.clone(),
        )
        .await?;
        let ids = (0..ROWS_PER_CLUSTER * CLUSTERS as i64).collect::<Vec<_>>();
        table.execute_upsert(vector_batch(&ids)).await?;
        let built = vector_maintenance::maintain_verified_vector_indexes(
            client.as_ref(),
            &info.table_id,
            &["id".to_owned()],
            &HashMap::new(),
        )
        .await?;
        assert_eq!((built.rebuilt, built.published), (1, 1));
        let prefix =
            canonical_index_prefix(&info.table_path, "-5", 0, IndexKind::Vector, "vec")?;
        let store = lakesoul_datafusion::index::store_for_files(
            &info.table_path,
            &HashMap::new(),
        )?;
        Ok(Self {
            _root: root,
            client,
            table,
            table_id: info.table_id,
            table_path: info.table_path,
            prefix,
            store,
        })
    }

    async fn add_rewrites(&self, count: usize) -> Result<()> {
        let ids = (0..ROWS_PER_CLUSTER * CLUSTERS as i64).collect::<Vec<_>>();
        for _ in 0..count {
            self.table.execute_upsert(vector_batch(&ids)).await?;
            let report = vector_maintenance::maintain_verified_vector_indexes(
                self.client.as_ref(),
                &self.table_id,
                &["id".to_owned()],
                &HashMap::new(),
            )
            .await?;
            assert_eq!((report.published, report.delta), (1, 1));
        }
        Ok(())
    }

    async fn cut(&self) -> Result<IndexCommitView<VectorSegmentEntry>> {
        Ok(self
            .client
            .vector_index_catalog()
            .resolve_vector_primary(&self.prefix)
            .await?
            .unwrap())
    }

    // Commit IDs come from a database-wide sequence. Count the actual
    // publications for this shard so unrelated tests can run concurrently.
    async fn assert_one_publication(
        &self,
        previous: &IndexCommitView<VectorSegmentEntry>,
        current: &IndexCommitView<VectorSegmentEntry>,
    ) -> Result<()> {
        let pool = self.client.pooled_client().lock().await.clone();
        let conn = pool.get(QueryType::RW).await?;
        let row = conn
            .query_one(
                "select count(*) from index_commit c
                 join index_shard s on s.shard_id = c.shard_id
                 where s.kind = 'vector' and s.index_prefix = $1
                   and c.commit_id > $2 and c.commit_id <= $3",
                &[&self.prefix, &previous.commit_id, &current.commit_id],
            )
            .await?;
        assert_eq!(row.get::<_, i64>(0), 1, "one CID per same-cut run batch");
        Ok(())
    }

    async fn proof(&self, commit_id: i64) -> Result<IndexSourceSnapshot> {
        Ok(self
            .client
            .vector_index_catalog()
            .source_store()
            .await
            .lookup(commit_id)
            .await?
            .unwrap())
    }

    async fn mutation(
        &self,
        view: &IndexCommitView<VectorSegmentEntry>,
    ) -> Result<lakesoul_vector::rabitq::mutation::MutationState> {
        Ok(load_state(
            &IndexStore::new(Arc::clone(&self.store), self.prefix.clone()),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        )
        .await?)
    }

    async fn index(
        &self,
        view: &IndexCommitView<VectorSegmentEntry>,
    ) -> Result<IvfRabitqIndex> {
        let mutation = self.mutation(view).await?;
        Ok(IvfRabitqIndex::load_from_segments_with_mutations(
            &IndexStore::new(Arc::clone(&self.store), self.prefix.clone()),
            &IndexHeader::deserialize(&view.header)?,
            &segment_entries(view),
            Some(&mutation),
        )
        .await?)
    }

    async fn claim(&self) -> Result<lakesoul_metadata::maintenance::MaintenanceClaim> {
        let metadata = self
            .client
            .vector_batch_metadata(&self.table_id)
            .await?
            .unwrap();
        let partition = metadata
            .partitions
            .iter()
            .find(|part| part.partition_desc == "-5")
            .unwrap();
        self.client
            .enqueue_maintenance(&MaintenanceRequest::new(
                &self.table_id,
                "-5",
                partition.version,
                0,
                MaintenanceActions::CONSOLIDATE,
                i32::MAX,
            )?)
            .await?;
        Ok(self
            .client
            .claim_maintenance_actions_for_partition(
                "vector-consolidation-batch-test",
                &self.table_id,
                "-5",
                Duration::from_secs(120),
                MaintenanceActions::CONSOLIDATE,
            )
            .await?
            .unwrap())
    }

    async fn cleanup(&self) -> Result<()> {
        self.client
            .delete_table_by_table_id_cascade(&self.table_id, &self.table_path)
            .await?;
        Ok(())
    }
}

fn segment_entries(view: &IndexCommitView<VectorSegmentEntry>) -> Vec<SegmentEntry> {
    view.segments
        .iter()
        .map(|entry| SegmentEntry {
            cluster_id: entry.cluster_id,
            segment_version: entry.segment_version,
            segment_filename: entry.filename.clone(),
            num_vectors: entry.num_vectors,
            file_size: entry.file_size,
            data_files: entry.data_files.clone(),
            birth_version: entry.birth_version,
        })
        .collect()
}

fn scores(index: &IvfRabitqIndex, query: &[f32]) -> ScoreMap {
    let mut result = BTreeMap::new();
    for hit in index
        .search(
            query,
            SearchParams::new(index.len() + 1, index.cluster_count()),
        )
        .unwrap()
    {
        assert!(
            result.insert(hit.id, hit.score.to_bits()).is_none(),
            "duplicate PK score"
        );
    }
    assert_eq!(result.len(), index.live_len());
    result
}

fn vector_scores(index: &IvfRabitqIndex) -> Vec<ScoreMap> {
    [0, 1, 2, 3]
        .iter()
        .map(|cluster| scores(index, &vector(*cluster * ROWS_PER_CLUSTER, None)))
        .collect()
}

fn counts(view: &IndexCommitView<VectorSegmentEntry>) -> BTreeMap<u32, usize> {
    let mut counts = BTreeMap::new();
    for entry in &view.segments {
        *counts.entry(entry.cluster_id).or_default() += 1;
    }
    counts
}

fn first_two_delta_runs(
    view: &IndexCommitView<VectorSegmentEntry>,
    count: usize,
) -> Vec<Vec<VectorSegmentEntry>> {
    let mut by_cluster = BTreeMap::<u32, Vec<_>>::new();
    for entry in &view.segments {
        by_cluster
            .entry(entry.cluster_id)
            .or_default()
            .push(entry.clone());
    }
    by_cluster
        .into_values()
        .filter_map(|mut entries| {
            entries.sort_by_key(|entry| entry.segment_version);
            (entries.len() >= 3 && entries[0].segment_version == 0)
                .then(|| entries[1..3].to_vec())
        })
        .take(count)
        .collect()
}

fn catalog_outputs(
    staging: &str,
    segments: Vec<SegmentEntry>,
) -> Vec<VectorSegmentEntry> {
    segments
        .into_iter()
        .map(|entry| VectorSegmentEntry {
            cluster_id: entry.cluster_id,
            segment_version: entry.segment_version,
            filename: format!("{staging}/{}", entry.segment_filename),
            num_vectors: entry.num_vectors,
            file_size: entry.file_size,
            data_files: entry.data_files,
            birth_version: entry.birth_version,
        })
        .collect()
}

async fn cluster_for_key(
    view: &IndexCommitView<VectorSegmentEntry>,
    store: &IndexStore,
    key: &IndexKey,
) -> Result<u32> {
    for entry in view
        .segments
        .iter()
        .filter(|entry| entry.segment_version == 0)
    {
        let data = read_segment_full(store, &entry.filename)
            .await
            .map_err(|error| rootcause::report!("read test base segment: {error}"))?;
        if data.ids.contains(key) {
            return Ok(entry.cluster_id);
        }
    }
    Err(rootcause::report!("base vector key was not found"))
}

async fn append_index_tail(
    fixture: &Fixture,
    cut: &IndexCommitView<VectorSegmentEntry>,
    row: i64,
) -> Result<(IndexCommitView<VectorSegmentEntry>, VectorSegmentEntry, u32)> {
    let codec = KeyCodec::new(KeyLayout::from_schema(
        schema().as_ref(),
        &["id".to_owned()],
    )?)?;
    let key = codec.encode_batch(&vector_batch(&[row]))?.remove(0);
    let old_cluster = cluster_for_key(
        cut,
        &IndexStore::new(Arc::clone(&fixture.store), fixture.prefix.clone()),
        &key,
    )
    .await?;

    // Advance DATA using the existing writer, then let the existing verified
    // index builder publish the changed row and its exact current source proof.
    // The already staged replacements must preserve this later T publication.
    fixture
        .table
        .execute_upsert(vector_batch_values(&[(row, Some(10_000.0))]))
        .await?;
    let native = fixture
        .client
        .vector_batch_metadata(&fixture.table_id)
        .await?
        .expect("current native source after upsert");
    let previous_proof = fixture.proof(cut.commit_id).await?;
    let files = native
        .data_files
        .iter()
        .filter(|file| file.partition_desc == "-5")
        .map(|file| canonical_source_path(&file.path))
        .collect::<lakesoul_metadata::Result<Vec<_>>>()?;
    let proof = IndexSourceSnapshot::capture(
        &native,
        &files,
        IndexSourceCapture {
            partition_desc: "-5".into(),
            column: "vec".into(),
            bucket_id: 0,
            index_epoch: previous_proof.index_epoch,
            schema_identity: previous_proof.schema_identity.clone(),
            codebook_id: previous_proof.codebook_id.clone(),
            visibility_complete: true,
        },
    )?;
    let delta_files = proof
        .source_files
        .iter()
        .filter(|file| {
            !previous_proof
                .source_files
                .iter()
                .any(|old| old.path == file.path)
        })
        .map(|file| file.path.clone())
        .collect::<Vec<_>>();
    assert!(!delta_files.is_empty());
    let source = IndexStore::new(Arc::clone(&fixture.store), fixture.prefix.clone());
    let header = IndexHeader::deserialize(&cut.header)?;
    let mut builder =
        IvfRabitqBuilder::load(&source, &header, &segment_entries(cut)).await?;
    builder.insert_batch(IdAndVecBatch {
        ids: vec![key],
        vectors: vector(row, Some(10_000.0)),
    })?;
    let (mut output_header, mut deltas, keys) =
        builder.flush_with_mutations(&source).await?;
    // Delta builds keep the base selector reference; the reloaded index
    // carries no selector path, so restore it before comparing/publishing the
    // header exactly like the production incremental builder does.
    output_header.selector_path = header.selector_path.clone();
    assert_eq!(output_header.serialize(), cut.header);
    assert_eq!(deltas.len(), 1);
    deltas[0].data_files = delta_files;
    let additions = deltas
        .into_iter()
        .map(|entry| VectorSegmentEntry {
            cluster_id: entry.cluster_id,
            segment_version: entry.segment_version,
            filename: entry.segment_filename,
            num_vectors: entry.num_vectors,
            file_size: entry.file_size,
            data_files: entry.data_files,
            birth_version: 0,
        })
        .collect();
    let committed = commit_vector_build_with_source(
        &fixture.store,
        &fixture.client.vector_index_catalog(),
        &fixture.prefix,
        &output_header.serialize(),
        additions,
        keys,
        CommitMode::Delta,
        Some(cut),
        &proof,
    )
    .await?
    .expect("direct verified vector tail publication");
    let outcome = committed;
    let committed = fixture.cut().await?;
    assert_eq!(committed.commit_id, outcome.commit_id);
    assert_eq!(committed.header, cut.header);
    let mut added = committed
        .segments
        .iter()
        .filter(|entry| !cut.segments.contains(entry));
    let tail = added.next().expect("published concurrent tail").clone();
    assert!(added.next().is_none(), "one-row upsert adds one delta");
    Ok((committed, tail, old_cluster))
}

async fn stage_runs(
    fixture: &Fixture,
    claim: &lakesoul_metadata::maintenance::MaintenanceClaim,
    cut: &IndexCommitView<VectorSegmentEntry>,
    run_count: usize,
    staging: &str,
) -> Result<(Vec<VectorSegmentEntry>, Vec<VectorSegmentEntry>)> {
    let runs = first_two_delta_runs(cut, run_count);
    assert_eq!(runs.len(), run_count);
    let selected = runs.iter().flatten().cloned().collect::<Vec<_>>();
    assert!(
        fixture
            .client
            .register_index_staging(claim, &fixture.prefix, staging)
            .await?
    );
    let source = IndexStore::new(Arc::clone(&fixture.store), fixture.prefix.clone());
    let output = IndexStore::new(
        Arc::clone(&fixture.store),
        format!("{}/{staging}", fixture.prefix.trim_end_matches('/')),
    );
    let header = IndexHeader::deserialize(&cut.header)?;
    let mutation = fixture.mutation(cut).await?;
    let mut replacements = Vec::new();
    for run in runs {
        let input = run
            .iter()
            .map(|entry| SegmentEntry {
                cluster_id: entry.cluster_id,
                segment_version: entry.segment_version,
                segment_filename: entry.filename.clone(),
                num_vectors: entry.num_vectors,
                file_size: entry.file_size,
                data_files: entry.data_files.clone(),
                birth_version: entry.birth_version,
            })
            .collect::<Vec<_>>();
        let result = lakesoul_vector::compaction::compact_encoded_run(
            &source,
            &output,
            &header,
            &input,
            &mutation,
            cut.version,
            vector_consolidation::VectorConsolidationBudget::default().run,
        )
        .await?;
        replacements.extend(catalog_outputs(staging, result.segments));
    }
    Ok((selected, replacements))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn widths_one_two_four_publish_one_cid_and_preserve_scores() -> Result<()> {
    for width in [1usize, 2, 4] {
        let fixture = Fixture::new().await?;
        fixture.add_rewrites(3).await?;
        let initial = fixture.cut().await?;
        assert_eq!(counts(&initial).len(), CLUSTERS);
        assert!(counts(&initial).values().all(|count| *count == 4));
        let before_index = fixture.index(&initial).await?;
        let expected = vector_scores(&before_index);
        let claim = fixture.claim().await?;
        let mut budget = vector_consolidation::VectorConsolidationBudget::default();
        budget.max_runs = 4;
        budget.max_runs_per_publication = width;
        budget.max_duration = Duration::from_secs(60);
        let mut view = initial.clone();
        let mut publications = Vec::new();
        loop {
            let old = view.clone();
            let report = vector_consolidation::consolidate_claimed_vector_runs(
                fixture.client.as_ref(),
                &claim,
                &HashMap::new(),
                2,
                &budget,
            )
            .await?;
            if report.published_runs == 0 {
                assert!(report.remaining || publications.is_empty());
                break;
            }
            assert_eq!(report.published_shards, 1);
            assert_eq!(report.published_runs, width);
            let current = fixture.cut().await?;
            fixture.assert_one_publication(&old, &current).await?;
            let new_entries = current
                .segments
                .iter()
                .filter(|entry| !old.segments.contains(entry))
                .collect::<Vec<_>>();
            assert_eq!(new_entries.len(), width, "one replacement per cluster run");
            assert!(
                new_entries
                    .iter()
                    .all(|entry| entry.birth_version == old.version)
            );
            let after_index = fixture.index(&current).await?;
            assert_eq!(vector_scores(&after_index), expected, "width={width}");
            publications.push((report, current.clone()));
            view = current;
            if !publications.last().unwrap().0.remaining {
                break;
            }
            assert!(publications.len() <= 2 * CLUSTERS);
        }
        assert_eq!(publications.len(), CLUSTERS.div_ceil(width));
        assert_eq!(
            publications
                .iter()
                .map(|(report, _)| report.published_runs)
                .sum::<usize>(),
            CLUSTERS
        );
        let final_view = fixture.cut().await?;
        assert_eq!(
            final_view.version,
            initial.version + publications.len() as u64
        );
        assert_eq!(final_view.generation, initial.generation);
        assert_eq!(final_view.header, initial.header);
        assert_eq!(final_view.mutation_head, initial.mutation_head);
        assert_eq!(final_view.mutation_records, initial.mutation_records);
        assert!(
            fixture
                .client
                .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
                .await?
        );
        fixture.cleanup().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_multi_run_endpoints_preserve_latest_live_scores() -> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_rewrites(3).await?;
    let cut = fixture.cut().await?;
    let expected = vector_scores(&fixture.index(&cut).await?);
    let proof = fixture.proof(cut.commit_id).await?;
    let pin = fixture
        .client
        .vector_index_catalog()
        .acquire_pinned_read_views(
            &[(fixture.prefix.clone(), cut.commit_id)],
            "empty-batch-cut",
        )
        .await?;
    let claim = fixture.claim().await?;
    let staging = format!(
        "_builds/{}-{}",
        claim.lease_token,
        uuid::Uuid::new_v4().simple()
    );
    let (selected, replacements) =
        stage_runs(&fixture, &claim, &cut, 4, &staging).await?;
    assert_eq!(replacements.len(), 4);
    assert!(replacements.iter().all(|entry| entry.num_vectors == 0
        && entry.segment_version == 2
        && entry.birth_version == cut.version));
    let next = fixture
        .client
        .vector_index_catalog()
        .commit_vector_run_replacement(
            &fixture.prefix,
            VectorRunReplacement {
                cut: &cut,
                cut_lease_id: pin.lease_id,
                selected: &selected,
                replacements: &replacements,
                staging_prefix: &staging,
            },
            &claim,
        )
        .await?;
    assert_eq!(next.version, cut.version + 1);
    assert_eq!(next.mutation_head, cut.mutation_head);
    assert_eq!(next.mutation_records, cut.mutation_records);
    assert_eq!(fixture.proof(next.commit_id).await?, proof);
    assert_eq!(vector_scores(&fixture.index(&next).await?), expected);
    pin.release().await?;
    fixture
        .client
        .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
        .await?;
    fixture.cleanup().await
}

// Derive two distinct inputs per cluster with the fixture's trained codebook.
// The probe writes only temporary vector objects outside the catalog.
async fn cluster_probe_values(fixture: &Fixture) -> Result<Vec<(f32, f32)>> {
    let cut = fixture.cut().await?;
    let source = IndexStore::new(Arc::clone(&fixture.store), fixture.prefix.clone());
    let probe = IndexStore::new(
        Arc::clone(&fixture.store),
        format!("{}/_test_probe", fixture.prefix),
    );
    let header = IndexHeader::deserialize(&cut.header)?;
    let values = (0..ROWS_PER_CLUSTER * CLUSTERS as i64)
        .flat_map(|key| [vector(key, None)[0] + 0.02, vector(key, None)[0] + 0.04])
        .collect::<Vec<_>>();
    let mut builder =
        IvfRabitqBuilder::load(&source, &header, &segment_entries(&cut)).await?;
    builder.insert_batch(IdAndVecBatch {
        ids: (0..values.len())
            .map(|index| IndexKey::new((index as u64).to_le_bytes()))
            .collect(),
        vectors: values.iter().flat_map(|&value| [value; DIM]).collect(),
    })?;
    let (_, segments) = builder.flush(&probe).await?;
    let mut samples = BTreeMap::new();
    for entry in segments {
        let segment = read_segment_full(&probe, &entry.segment_filename).await?;
        let mut values_in_cluster = segment.ids.into_iter().map(|key| {
            let index =
                u64::from_le_bytes(key.as_bytes().try_into().expect("probe key width"));
            values[index as usize]
        });
        let first = values_in_cluster
            .next()
            .expect("probe reaches each cluster");
        let second = values_in_cluster
            .find(|value| value.to_bits() != first.to_bits())
            .expect("probe has distinct values for each cluster");
        samples.insert(entry.cluster_id, (first, second));
    }
    assert_eq!(samples.len(), CLUSTERS);
    Ok(samples.into_values().collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_budget_packs_skewed_runs_without_increasing_work() -> Result<()> {
    let mut results = Vec::new();
    for enabled in [false, true] {
        let fixture = Fixture::new().await?;
        let samples = cluster_probe_values(&fixture).await?;
        for (first_cluster, end_cluster, rows) in [
            (0, 1, ROWS_PER_CLUSTER),
            (1, CLUSTERS, ROWS_PER_CLUSTER / 8),
        ] {
            for update in 0..2 {
                let mut changed = Vec::new();
                for (offset, &(first, second)) in
                    samples[first_cluster..end_cluster].iter().enumerate()
                {
                    let start = (first_cluster + offset) as i64 * ROWS_PER_CLUSTER;
                    let value = if update == 0 { first } else { second };
                    changed.extend((start..start + rows).map(|id| (id, Some(value))));
                }
                fixture
                    .table
                    .execute_upsert(vector_batch_values(&changed))
                    .await?;
                let maintained = vector_maintenance::maintain_verified_vector_indexes(
                    fixture.client.as_ref(),
                    &fixture.table_id,
                    &["id".to_owned()],
                    &HashMap::new(),
                )
                .await?;
                assert_eq!(maintained.delta, 1, "{maintained:?}");
            }
        }

        let cut = fixture.cut().await?;
        let expected = vector_scores(&fixture.index(&cut).await?);
        let proof = fixture.proof(cut.commit_id).await?;
        let before = fixture
            .client
            .vector_batch_metadata(&fixture.table_id)
            .await?
            .unwrap();
        let runs = first_two_delta_runs(&cut, CLUSTERS);
        assert_eq!(runs.len(), CLUSTERS);
        assert!(counts(&cut).values().all(|count| *count == 3));
        let rows = runs
            .iter()
            .flatten()
            .map(|entry| entry.num_vectors as usize)
            .sum::<usize>();
        let oldest = runs.iter().min_by_key(|run| run[0].birth_version).unwrap();
        let oldest_rows = oldest
            .iter()
            .map(|entry| entry.num_vectors as usize)
            .sum::<usize>();
        assert_eq!((oldest_rows, rows), (256, 352));
        let mut budget = vector_consolidation::VectorConsolidationBudget::default();
        budget.max_runs_per_publication = CLUSTERS;
        budget.aggregate_run_budget = enabled;
        budget.run.max_rows = rows;
        let claim = fixture.claim().await?;
        let mut publications = 0;
        let mut work = (0u64, 0u64, 0, 0);
        for _ in 0..CLUSTERS {
            let report = vector_consolidation::consolidate_claimed_vector_runs(
                fixture.client.as_ref(),
                &claim,
                &HashMap::new(),
                2,
                &budget,
            )
            .await?;
            if publications == 0 {
                assert_eq!(
                    report.published_runs,
                    if enabled { 4 } else { 1 },
                    "{report:?}"
                );
                let first = fixture.cut().await?;
                assert_eq!(counts(&first)[&oldest[0].cluster_id], 2);
            }
            publications += report.published_shards;
            work.0 += report.published_work.bytes_before;
            work.1 += report.published_work.bytes_after;
            work.2 += report.published_work.segments_before;
            work.3 += report.published_work.segments_after;
            if !report.remaining {
                break;
            }
        }
        assert_eq!(publications, if enabled { 1 } else { 2 });
        assert_eq!((work.2, work.3), (8, 4));
        let after = fixture.cut().await?;
        assert!(counts(&after).values().all(|count| *count == 2));
        assert_eq!(
            (after.generation, &after.header),
            (cut.generation, &cut.header)
        );
        assert_eq!(fixture.proof(after.commit_id).await?, proof);
        assert_eq!(vector_scores(&fixture.index(&after).await?), expected);
        let native = fixture
            .client
            .vector_batch_metadata(&fixture.table_id)
            .await?
            .unwrap();
        assert_eq!(native.partitions, before.partitions);
        assert_eq!(native.data_files, before.data_files);
        results.push(work);
        fixture.cleanup().await?;
    }
    assert_eq!(
        results[0], results[1],
        "packing uses the same encoded input and output work"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_budget_is_aggregate_not_multiplied_by_publication_width() -> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_rewrites(3).await?;
    let before = fixture.cut().await?;
    let claim = fixture.claim().await?;
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_runs_per_publication = 4;
    budget.max_runs = 4;
    budget.max_duration = Duration::from_secs(60);
    // A single run fits exactly; four independent runs cannot each reuse this cap.
    budget.run.max_rows = 256;
    let report = vector_consolidation::consolidate_claimed_vector_runs(
        fixture.client.as_ref(),
        &claim,
        &HashMap::new(),
        2,
        &budget,
    )
    .await?;
    assert_eq!((report.published_shards, report.published_runs), (1, 1));
    assert!(report.remaining);
    fixture
        .assert_one_publication(&before, &fixture.cut().await?)
        .await?;
    assert!(
        fixture
            .client
            .fail_maintenance(&claim, "bounded aggregate run budget test")
            .await?
    );
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staged_multi_run_publication_preserves_a_newer_index_tail_and_mutation_chain()
-> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_rewrites(3).await?;
    let cut = fixture.cut().await?;
    let cut_proof = fixture.proof(cut.commit_id).await?;
    let cut_pin = fixture
        .client
        .vector_index_catalog()
        .acquire_pinned_read_views(
            &[(fixture.prefix.clone(), cut.commit_id)],
            "batch-cut",
        )
        .await?;
    let claim = fixture.claim().await?;
    let staging = format!(
        "_builds/{}-{}",
        claim.lease_token,
        uuid::Uuid::new_v4().simple()
    );
    let (selected, replacements) =
        stage_runs(&fixture, &claim, &cut, 2, &staging).await?;
    let moved_id = 0i64;
    let (tail_view, tail, old_cluster) =
        append_index_tail(&fixture, &cut, moved_id).await?;
    let latest = fixture.cut().await?;
    assert_eq!(latest.commit_id, tail_view.commit_id);
    assert!(latest.version > cut.version);
    assert!(
        tail.segment_version
            > cut
                .segments
                .iter()
                .filter(|entry| entry.cluster_id == tail.cluster_id)
                .map(|entry| entry.segment_version)
                .max()
                .unwrap()
    );
    assert_ne!(tail.cluster_id, old_cluster);
    let latest_proof = fixture.proof(latest.commit_id).await?;
    assert!(
        latest_proof.source_partition_version > cut_proof.source_partition_version,
        "the newer index tail must bind the actual newer DATA snapshot"
    );
    assert_eq!(latest.mutation_records, cut.mutation_records + 1);
    let before = fixture.index(&latest).await?;
    let expected = vector_scores(&before);
    let next = fixture
        .client
        .vector_index_catalog()
        .commit_vector_run_replacement(
            &fixture.prefix,
            VectorRunReplacement {
                cut: &cut,
                cut_lease_id: cut_pin.lease_id,
                selected: &selected,
                replacements: &replacements,
                staging_prefix: &staging,
            },
            &claim,
        )
        .await?;
    fixture.assert_one_publication(&latest, &next).await?;
    assert_eq!(next.version, latest.version + 1);
    assert_eq!(next.mutation_head, latest.mutation_head);
    assert_eq!(next.mutation_records, latest.mutation_records);
    assert!(next.segments.contains(&tail));
    assert!(selected.iter().all(|entry| !next.segments.contains(entry)));
    assert_eq!(fixture.proof(next.commit_id).await?, latest_proof);
    assert_eq!(vector_scores(&fixture.index(&next).await?), expected);
    cut_pin.release().await?;
    assert!(
        fixture
            .client
            .complete_vector_actions(&claim, MaintenanceActions::CONSOLIDATE, false)
            .await?
    );
    fixture.cleanup().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_corrupt_run_prevents_publishing_other_successful_runs() -> Result<()> {
    let fixture = Fixture::new().await?;
    fixture.add_rewrites(3).await?;
    let cut = fixture.cut().await?;
    let runs = first_two_delta_runs(&cut, 2);
    assert_eq!(runs.len(), 2);
    let victim = &runs[1][0];
    // Packed publications store several cluster segments in one immutable
    // object and reference each as `<pack>#<offset>:<len>`; corrupt the core
    // of this segment's own range so only its published CRC breaks.
    let (object, offset, length) =
        match lakesoul_vector::rabitq::segment::parse_pack_segment_ref(&victim.filename) {
            Some((pack, offset, length)) => {
                (pack.to_owned(), offset as usize, length as usize)
            }
            None => (
                victim.filename.clone(),
                0,
                usize::try_from(victim.file_size)?,
            ),
        };
    let path = Path::from(format!(
        "{}/{}",
        fixture.prefix.trim_end_matches('/'),
        object
    ));
    let mut body = fixture.store.get(&path).await?.bytes().await?.to_vec();
    let segment = body
        .get(offset..offset + length)
        .ok_or_else(|| rootcause::report!("pack range outside the object"))?
        .to_vec();
    // The persisted v2 layout ends with a trailer whose magic is followed by
    // the core section length; flip the last core byte so the published core
    // CRC no longer matches. The trailer itself (and its own fields) stay
    // readable, so the failure is exactly a checksum mismatch.
    let trailer = segment
        .windows(8)
        .rposition(|window| window == b"LSV2TRLR")
        .ok_or_else(|| rootcause::report!("corrupt target has no v2 trailer"))?;
    let core_len = u64::from_le_bytes(
        segment
            .get(trailer + 8..trailer + 16)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| rootcause::report!("corrupt target has no core length"))?,
    );
    let core_len = usize::try_from(core_len)?;
    *body
        .get_mut(offset + core_len - 1)
        .ok_or_else(|| rootcause::report!("corrupt byte outside the pack object"))? ^= 1;
    fixture.store.put(&path, body.into()).await?;
    let claim = fixture.claim().await?;
    let mut budget = vector_consolidation::VectorConsolidationBudget::default();
    budget.max_runs = 4;
    budget.max_runs_per_publication = 2;
    budget.max_duration = Duration::from_secs(60);
    let error = vector_consolidation::consolidate_claimed_vector_runs(
        fixture.client.as_ref(),
        &claim,
        &HashMap::new(),
        2,
        &budget,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("checksum"), "{error}");
    assert_eq!(
        fixture.cut().await?.commit_id,
        cut.commit_id,
        "no partial batch CID"
    );
    assert!(
        fixture
            .client
            .fail_maintenance(&claim, &error.to_string())
            .await?
    );
    fixture.cleanup().await
}
