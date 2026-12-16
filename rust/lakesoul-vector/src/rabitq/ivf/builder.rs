//! IvfRabitqBuilder — unified builder for fresh builds and incremental inserts.

use super::IdAndVecBatch;
use super::IvfRabitqIndex;
use super::assign_batch_to_centroids_into;
use super::cluster::{BuildPending, ClusterData, ExCodeStore};
use crate::rabitq::key::IndexKey;
use crate::rabitq::kmeans::KMeansResult;
use crate::rabitq::quantizer::{
    QuantizeScratch, RabitqConfig, quantize_with_centroid_parts_into,
};
use crate::rabitq::rotation::{DynamicRotator, RotatorType};
use crate::rabitq::segment::{
    IndexHeader, IndexStore, SegmentEntry, read_selector_for_header,
};
use crate::rabitq::{Metric, RabitqError};
use object_store::ObjectStoreExt;
use rand::prelude::*;
use rand::rngs::StdRng;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;
enum BuilderState {
    Fresh {
        dim: usize,
        nlist: usize,
        total_bits: usize,
        metric: Metric,
        rotator_type: RotatorType,
        seed: u64,
        use_faster_config: bool,
        padded_dim: usize,
        ex_bits: usize,
        /// Fingerprint of the external key layout (see [`IndexHeader::key_kind`]).
        key_kind: u64,
        reservoir: Vec<f32>,
        reservoir_capacity: usize,
        reservoir_count: usize,
        reservoir_seen: usize,
    },
    Loaded {
        index: IvfRabitqIndex,
        prepared: Box<super::PreparedInsert>,
        /// Segment files of the resolved view, grouped by cluster; used
        /// to pick the next delta version for each dirty cluster.
        cluster_map: crate::rabitq::segment::SegmentMap,
        /// Keys with unflushed pending vectors, for cross-batch upserts.
        pending_keys: HashSet<IndexKey>,
        /// Every key accepted by this builder, written into the mutation
        /// delta at flush time.
        inserted_keys: BTreeSet<IndexKey>,
    },
}

pub struct IvfRabitqBuilder {
    state: BuilderState,
    chunk_flush: Option<ChunkFlush>,
}

/// Optional segment sink for fresh builds: full clusters are written and
/// cleared while the quantisation stream is still running.
struct ChunkFlush {
    store: IndexStore,
    max_bytes: usize,
    /// Next segment version for each cluster.
    versions: Vec<u32>,
    entries: Arc<Mutex<Vec<SegmentEntry>>>,
    /// When set, fresh-build cluster segments are concatenated into one pack
    /// object instead of being uploaded as individual objects.
    pack: Option<PackSink>,
}

/// Buffers one fresh build's cluster segments for a single pack object.
struct PackSink {
    name: String,
    bytes: Arc<Mutex<Vec<u8>>>,
}

/// Keep the last occurrence of every key inside one input batch.
fn dedup_batch_last_wins(batch: IdAndVecBatch, dim: usize) -> IdAndVecBatch {
    let mut last = HashMap::with_capacity(batch.ids.len());
    for (index, id) in batch.ids.iter().enumerate() {
        last.insert(id, index);
    }
    if last.len() == batch.ids.len() {
        return batch;
    }
    let keep: Vec<bool> = batch
        .ids
        .iter()
        .enumerate()
        .map(|(index, id)| last.get(id) == Some(&index))
        .collect();
    let mut ids = Vec::with_capacity(last.len());
    let mut vectors = Vec::with_capacity(last.len() * dim);
    drop(last);
    for (index, id) in batch.ids.into_iter().enumerate() {
        if keep[index] {
            ids.push(id);
            vectors.extend_from_slice(&batch.vectors[index * dim..(index + 1) * dim]);
        }
    }
    IdAndVecBatch { ids, vectors }
}

/// Finish each admitted batch before inspecting errors. Upload writers do not
/// abort on drop, so a failing sibling must never cancel in-flight writes.
async fn collect_segment_writes<I, F, T>(mut writes: I) -> Result<Vec<T>, RabitqError>
where
    I: Iterator<Item = F>,
    F: std::future::Future<Output = Result<T, RabitqError>>,
{
    let mut completed = Vec::new();
    loop {
        let batch: Vec<_> = writes.by_ref().take(8).collect();
        if batch.is_empty() {
            return Ok(completed);
        }
        // join_all drains admitted siblings even when one returns an error,
        // and retains cluster order for both entries and the first error.
        for result in futures::future::join_all(batch).await {
            completed.push(result?);
        }
    }
}

async fn flush_ready_clusters(
    clusters: &mut [ClusterData],
    flush: &mut ChunkFlush,
) -> Result<(), RabitqError> {
    for (cid, cluster) in clusters.iter_mut().enumerate() {
        if cluster.memory_bytes() >= flush.max_bytes {
            flush_cluster(cid, cluster, flush).await?;
        }
    }
    Ok(())
}

async fn flush_cluster(
    cid: usize,
    cluster: &mut ClusterData,
    flush: &mut ChunkFlush,
) -> Result<(), RabitqError> {
    cluster.flush_pending();
    if cluster.num_vectors == 0 && cluster.ids.is_empty() {
        return Ok(());
    }
    write_cluster_chunk(cid, cluster, flush).await
}

/// Write an admitted fresh-build cluster chunk, including a centroid-only v0
/// when finalizing a cluster which never received any vectors. Normal chunk
/// flushing keeps skipping empty buffers; only fresh-generation finalization
/// calls this helper for empty anchors.
async fn write_cluster_chunk(
    cid: usize,
    cluster: &mut ClusterData,
    flush: &mut ChunkFlush,
) -> Result<(), RabitqError> {
    use crate::rabitq::segment::{
        ClusterSegmentData, pack_segment_ref, segment_filename, write_segment,
    };

    let version = flush.versions[cid];
    flush.versions[cid] = version.saturating_add(1);
    let num_vectors = cluster.num_vectors as u32;
    let ids = std::mem::take(cluster.ids.ensure_owned());
    let data = ClusterSegmentData::from_cluster_data(
        cid as u32,
        version,
        cluster.centroid.clone(),
        cluster.padded_dim,
        cluster.ex_bits,
        ids,
        std::mem::take(&mut cluster.batch_data),
        std::mem::take(&mut cluster.ex_codes_packed),
        std::mem::take(&mut cluster.f_add_ex).into_owned(),
        std::mem::take(&mut cluster.f_rescale_ex).into_owned(),
        std::mem::take(&mut cluster.delta).into_owned(),
        std::mem::take(&mut cluster.vl).into_owned(),
    );
    let (filename, file_size) = if let Some(pack) = &flush.pack {
        // Concatenate the serialized segment into the shard pack and record
        // its byte range in the filename so readers can ranged-GET exactly
        // this cluster.
        let segment_bytes =
            crate::rabitq::segment::serialize_segment_auto(&data, version);
        let mut buffer = pack.bytes.lock().expect("pack buffer lock");
        let offset = buffer.len() as u64;
        let len = segment_bytes.len() as u64;
        buffer.extend_from_slice(&segment_bytes);
        drop(buffer);
        if crate::cache_config::config().index_ssd_bytes() > 0 {
            let key = format!("{}#{}:{}", flush.store.full_path(&pack.name), offset, len);
            crate::rabitq::segment::warm_segment_bytes(&key, &segment_bytes);
        }
        (pack_segment_ref(&pack.name, offset, len), len)
    } else {
        let filename = segment_filename(cid as u32, version);
        let size = write_segment(&flush.store, &filename, &data, version).await?;
        (filename, size)
    };
    cluster.ids_version.clear();
    cluster.ids_birth.clear();
    cluster.num_vectors = 0;
    cluster.pending_ids.clear();
    cluster.pending_ids_version.clear();
    cluster.pending_vectors.clear();
    cluster.build_pending = BuildPending::default();
    flush
        .entries
        .lock()
        .expect("chunk entries lock")
        .push(SegmentEntry {
            data_files: Vec::new(),
            cluster_id: cid as u32,
            segment_version: version,
            segment_filename: filename,
            num_vectors,
            file_size,
            birth_version: 0,
        });
    Ok(())
}

impl IvfRabitqBuilder {
    /// Number of clusters (for metrics / display).
    pub fn cluster_count(&self) -> usize {
        match &self.state {
            BuilderState::Fresh { nlist, .. } => *nlist,
            BuilderState::Loaded { index, .. } => index.clusters.len(),
        }
    }

    /// Padded dimension (for metrics).
    pub fn padded_dim(&self) -> usize {
        match &self.state {
            BuilderState::Fresh { padded_dim, .. } => *padded_dim,
            BuilderState::Loaded { index, .. } => index.padded_dim,
        }
    }

    /// Create a fresh builder that will run full K-Means training.
    ///
    /// `insert_batch` reservoir-samples; `build` runs k-means + streaming
    /// quantisation.  This constructor does **not** interact with any object
    /// store — use [`load`] if you need to resume an existing index.
    pub fn new(
        dim: usize,
        nlist: usize,
        total_bits: usize,
        metric: Metric,
        rotator_type: RotatorType,
        seed: u64,
        use_faster_config: bool,
        key_kind: u64,
    ) -> Self {
        let rotator = DynamicRotator::new(dim, rotator_type, seed);
        let reservoir_capacity =
            nlist.saturating_mul(crate::config::DEFAULT_SAMPLE_PER_CENTROID);
        Self {
            chunk_flush: None,
            state: BuilderState::Fresh {
                dim,
                nlist,
                total_bits,
                metric,
                rotator_type,
                seed,
                use_faster_config,
                padded_dim: rotator.padded_dim(),
                ex_bits: total_bits.saturating_sub(1),
                key_kind,
                reservoir: Vec::with_capacity(reservoir_capacity * dim),
                reservoir_capacity,
                reservoir_count: 0,
                reservoir_seen: 0,
            },
        }
    }

    /// Override how many training vectors each centroid receives.
    ///
    /// In fresh mode the reservoir keeps at most
    /// `nlist * sample_per_centroid` vectors for k-means; every source vector
    /// is still streamed and quantised in pass 2. Call this before inserting
    /// any vectors (the configured value is already validated by
    /// `VectorIndexConfig`).
    pub fn with_sample_per_centroid(mut self, sample_per_centroid: usize) -> Self {
        let sample = sample_per_centroid.max(1);
        if let BuilderState::Fresh {
            dim,
            nlist,
            reservoir,
            reservoir_capacity,
            reservoir_count,
            ..
        } = &mut self.state
        {
            let capacity = nlist.saturating_mul(sample);
            if *reservoir_count == 0 {
                *reservoir = Vec::with_capacity(capacity.saturating_mul(*dim));
            }
            *reservoir_capacity = capacity;
        }
        self
    }

    /// Load an existing index from its resolved header and segment list.
    ///
    /// Only the base segment (version 0) of every cluster is read, and only
    /// its centroid; data segments are merged by the search path.  In this
    /// mode `insert_batch` appends vectors directly and `flush` writes delta
    /// segments for the dirty clusters.
    pub async fn load(
        istore: &IndexStore,
        header: &IndexHeader,
        segments: &[SegmentEntry],
    ) -> Result<Self, RabitqError> {
        use futures::{StreamExt, TryStreamExt};

        let cluster_map = crate::rabitq::segment::group_by_cluster(segments);
        // Insert/flush uses the cluster Vec position as its persistent cid.
        // Compacting a sparse cid map into that Vec would silently relabel
        // centroids and write updates into the wrong cluster. Refuse the old
        // incomplete artifact; callers can rebuild from their full MOR source.
        if cluster_map
            .keys()
            .copied()
            .enumerate()
            .any(|(position, cid)| usize::try_from(cid).ok() != Some(position))
        {
            return Err(RabitqError::InvalidPersistence(
                "cluster ids are not contiguous from zero",
            ));
        }
        // One selector GET replaces one centroid range GET per cluster for
        // indexes built with the optional selector artifact. Old indexes fall
        // back to the per-cluster reads.
        let selector = match read_selector_for_header(istore, header).await {
            Ok(Some(entries))
                if entries.len() == cluster_map.len()
                    && entries.iter().enumerate().all(|(position, (cid, _))| {
                        usize::try_from(*cid).ok() == Some(position)
                    }) =>
            {
                Some(entries)
            }
            _ => None,
        };
        let clusters: Vec<ClusterData> = if let Some(entries) = selector {
            entries
                .into_iter()
                .map(|(_, centroid)| {
                    ClusterData::new(centroid, header.padded_dim, header.ex_bits)
                })
                .collect()
        } else {
            // buffered preserves the map's sorted cluster order while bounding IO.
            futures::stream::iter(cluster_map.values())
                .map(|entries| async move {
                    let base = entries
                        .iter()
                        .find(|segment| segment.segment_version == 0)
                        .ok_or(RabitqError::InvalidPersistence(
                            "cluster has no base segment",
                        ))?;
                    let (_, centroid) = crate::rabitq::segment::read_segment_centroid(
                        istore,
                        &base.segment_filename,
                        header.padded_dim,
                    )
                    .await?;
                    Ok::<_, RabitqError>(ClusterData::new(
                        centroid,
                        header.padded_dim,
                        header.ex_bits,
                    ))
                })
                .buffered(32)
                .try_collect()
                .await?
        };
        let rotator = DynamicRotator::deserialize(
            header.dim,
            header.padded_dim,
            header.rotator_type,
            &header.rotator_data,
        )?;
        let ip_func = crate::rabitq::simd::select_excode_ipfunc(header.ex_bits);
        let index = IvfRabitqIndex {
            dim: header.dim,
            padded_dim: header.padded_dim,
            metric: header.metric,
            rotator,
            invalid_masks: vec![super::InvalidMask::None; clusters.len()],
            clusters,
            ex_bits: header.ex_bits,
            ip_func,
            key_kind: header.key_kind,
            live_vectors: 0,
        };
        let prepared = Box::new(super::PreparedInsert::new(&index));
        Ok(Self {
            chunk_flush: None,
            state: BuilderState::Loaded {
                index,
                prepared,
                cluster_map,
                pending_keys: HashSet::new(),
                inserted_keys: BTreeSet::new(),
            },
        })
    }

    /// Push one batch of ID'd vectors into the builder.
    ///
    /// - **Fresh mode**: reservoir-samples vectors for k-means (IDs ignored).
    /// - **Loaded mode**: rotates, finds centroids, quantises, appends to
    ///   cluster pending buffers with the provided external IDs.
    pub fn insert_batch(&mut self, batch: IdAndVecBatch) -> Result<(), RabitqError> {
        match &mut self.state {
            BuilderState::Fresh {
                dim,
                reservoir,
                reservoir_capacity,
                reservoir_count,
                reservoir_seen,
                seed,
                ..
            } => {
                let d = *dim;
                let n = batch.vectors.len() / d;
                let cap = *reservoir_capacity;
                let mut rng =
                    StdRng::seed_from_u64(seed.wrapping_add(*reservoir_seen as u64));
                for i in 0..n {
                    let v = &batch.vectors[i * d..(i + 1) * d];
                    if *reservoir_count < cap {
                        reservoir.extend_from_slice(v);
                        *reservoir_count += 1;
                    } else {
                        let j = rng.gen_range(0..*reservoir_seen + i + 1);
                        if j < cap {
                            let dst = j * d;
                            reservoir[dst..dst + d].copy_from_slice(v);
                        }
                    }
                }
                *reservoir_seen += n;
                Ok(())
            }
            BuilderState::Loaded {
                index,
                prepared,
                pending_keys,
                inserted_keys,
                ..
            } => {
                let dim = index.dim();
                let batch = dedup_batch_last_wins(batch, dim);
                // Scan old buffers only when this batch overlaps a pending key.
                // Filtering before append makes last-wins independent of cluster.
                if batch.ids.iter().any(|id| pending_keys.contains(id)) {
                    let duplicates: HashSet<&IndexKey> = batch
                        .ids
                        .iter()
                        .filter(|id| pending_keys.contains(*id))
                        .collect();
                    index.remove_pending_keys(&duplicates);
                }
                for id in &batch.ids {
                    pending_keys.insert(id.clone());
                    inserted_keys.insert(id.clone());
                }
                prepared.insert(index, batch);
                Ok(())
            }
        }
    }

    /// Finalise the builder.
    ///
    /// - **Fresh mode**: runs k-means on reservoir samples, then streams
    ///   `make_stream` to rotate + quantise all vectors.  Returns the built
    ///   index with the external IDs from the stream.
    /// - **Loaded mode**: flushes pending vectors into batch_data, returns
    ///   the index for persistence.
    /// Build a fresh index while flushing full clusters to `istore`.
    ///
    /// This is the bounded-output variant of [`build`]: after every input
    /// batch, clusters whose resident buffers exceed `max_chunk_bytes` are
    /// written as a segment (versions 0, 1, ...) and their buffers cleared.
    /// The returned index has empty cluster buffers; its header is still the
    /// canonical header for the generation.
    pub async fn build_with_chunk_flush<F, S>(
        mut self,
        make_stream: F,
        istore: IndexStore,
        max_chunk_bytes: usize,
    ) -> Result<(IvfRabitqIndex, Vec<SegmentEntry>), RabitqError>
    where
        F: FnMut() -> S,
        S: futures::Stream<Item = IdAndVecBatch> + Unpin,
    {
        let entries = Arc::new(Mutex::new(Vec::new()));
        let nlist = self.cluster_count();
        // Fresh builds default to one pack object per shard (catalog keeps one
        // SegmentEntry per cluster whose filename embeds the byte range), which
        // cuts object count ~32x without changing metadata or query results.
        // `LAKESOUL_VECTOR_INDEX_FORMAT=segments` is the rollback switch; a
        // delta build keeps writing individual segment objects and readers
        // handle both forms.
        let pack = (!matches!(
            std::env::var("LAKESOUL_VECTOR_INDEX_FORMAT")
                .ok()
                .as_deref(),
            Some("segments")
        ))
        .then(|| {
            use crate::rabitq::segment::pack_filename;
            PackSink {
                name: pack_filename(),
                bytes: Arc::new(Mutex::new(Vec::new())),
            }
        });
        let pack_upload = pack.as_ref().map(|sink| {
            (
                sink.name.clone(),
                Arc::clone(&sink.bytes),
                Arc::clone(&istore.store),
                istore.full_path(&sink.name),
            )
        });
        self.chunk_flush = Some(ChunkFlush {
            store: istore,
            max_bytes: max_chunk_bytes,
            versions: vec![0; nlist],
            entries: Arc::clone(&entries),
            pack,
        });
        let index = self.build(make_stream).await?;
        if let Some((_name, bytes, store, path)) = pack_upload {
            let data = std::mem::take(&mut *bytes.lock().expect("pack buffer lock"));
            if !data.is_empty() {
                store
                    .put(&path, data.into())
                    .await
                    .map_err(|error| RabitqError::Io(error.to_string()))?;
            }
        }
        let entries = entries.lock().expect("chunk entries lock").clone();
        Ok((index, entries))
    }

    pub async fn build<F, S>(
        self,
        mut make_stream: F,
    ) -> Result<IvfRabitqIndex, RabitqError>
    where
        F: FnMut() -> S,
        S: futures::Stream<Item = IdAndVecBatch> + Unpin,
    {
        use futures::StreamExt;

        let IvfRabitqBuilder { state, chunk_flush } = self;
        let mut chunk_flush = chunk_flush;
        match state {
            BuilderState::Fresh {
                dim,
                nlist,
                total_bits,
                metric,
                rotator_type,
                seed,
                use_faster_config,
                padded_dim,
                ex_bits,
                key_kind,
                reservoir,
                reservoir_count,
                reservoir_seen,
                ..
            } => {
                if !crate::rabitq::is_supported_total_bits(total_bits) {
                    return Err(RabitqError::InvalidConfig(
                        "total_bits must be in 1..=9: the estimator kernel \
                         supports ex-code widths 0..=8",
                    ));
                }
                use crate::rabitq::kmeans::{KMeansConfig, run_kmeans_on_flat};
                use rayon::prelude::*;

                println!(
                    "  Reservoir: {} / {} vectors ({:.1} MB)",
                    reservoir_count,
                    reservoir_seen,
                    reservoir_count * dim * 4 / (1024 * 1024)
                );
                if reservoir_count == 0 {
                    return Err(RabitqError::InvalidConfig("no vectors added"));
                }

                let rotator = DynamicRotator::new(dim, rotator_type, seed);

                let t_rot = Instant::now();
                let mut rotated_sample = vec![0.0f32; reservoir_count * padded_dim];
                rotated_sample
                    .par_chunks_mut(padded_dim)
                    .enumerate()
                    .for_each(|(i, chunk)| {
                        let v = &reservoir[i * dim..(i + 1) * dim];
                        chunk.copy_from_slice(&rotator.rotate(v));
                    });
                drop(reservoir);
                let t_rot = t_rot.elapsed();

                let t_km = Instant::now();
                println!("  Training k-means ({} clusters, 15 iterations)...", nlist);
                let kmeans_config = KMeansConfig {
                    niter: 15,
                    nredo: 1,
                    seed: StdRng::seed_from_u64(seed).next_u64(),
                    spherical: false,
                    max_points_per_centroid: 64,
                    decode_block_size: 32768,
                };
                let KMeansResult {
                    centroids: rotated_centroids,
                    ..
                } = run_kmeans_on_flat(
                    &rotated_sample,
                    reservoir_count,
                    padded_dim,
                    nlist,
                    kmeans_config,
                );
                drop(rotated_sample);
                let t_km = t_km.elapsed();

                let config = if use_faster_config {
                    RabitqConfig::faster(padded_dim, total_bits, seed)
                } else {
                    RabitqConfig::new(total_bits)
                };
                let mut clusters: Vec<ClusterData> = rotated_centroids
                    .iter()
                    .map(|c| ClusterData {
                        centroid: c.clone(),
                        ids: crate::rabitq::ivf::cluster::ClusterKeys::default(),
                        ids_version: Default::default(),
                        ids_birth: Default::default(),
                        batch_data: Vec::new(),
                        mapped_batch: None,
                        ex_codes_packed: ExCodeStore::default(),
                        ex_spans: Vec::new(),
                        f_add_ex: Default::default(),
                        f_rescale_ex: Default::default(),
                        delta: Default::default(),
                        vl: Default::default(),
                        num_vectors: 0,
                        padded_dim,
                        ex_bits,
                        pending_ids: Vec::new(),
                        pending_ids_version: Vec::new(),
                        pending_vectors: Vec::new(),
                        build_pending: BuildPending::default(),
                    })
                    .collect();

                let centroid_col: Vec<f32> = {
                    let mut col = vec![0.0f32; padded_dim * nlist];
                    for (cid, c) in rotated_centroids.iter().enumerate() {
                        for d in 0..padded_dim {
                            col[d * nlist + cid] = c[d];
                        }
                    }
                    col
                };
                let centroid_norms: Vec<f32> = rotated_centroids
                    .iter()
                    .map(|c| c.iter().map(|x| x * x).sum())
                    .collect();

                println!("  Streaming rotation + quantisation...");
                let mut total_vectors: usize = 0;
                let mut bc: usize = 0;
                let mut t_stream_rot = 0.0f64;
                let mut t_stream_gemm = 0.0f64;
                let mut t_stream_quant = 0.0f64;
                let mut t_stream_append = 0.0f64;
                const SUB_CHUNK: usize = 32_000;
                // Reused across every sub-chunk: keeps streaming peak memory
                // bounded and avoids allocator churn for the whole scan.
                let mut rb = Vec::with_capacity(SUB_CHUNK * padded_dim);
                let mut bids = Vec::with_capacity(SUB_CHUNK);
                let mut dot_products = Vec::with_capacity(SUB_CHUNK * nlist);
                let mut norms = Vec::with_capacity(SUB_CHUNK);
                let mut cluster_offsets = vec![0usize; nlist + 1];
                let mut cluster_order = Vec::with_capacity(SUB_CHUNK);
                let mut cluster_cursors = vec![0usize; nlist];

                let mut stream = make_stream();
                while let Some(batch) = stream.next().await {
                    let bn = batch.vectors.len() / dim;
                    bc += 1;
                    assert_eq!(batch.ids.len() * dim, batch.vectors.len());
                    for sub_start in (0..bn).step_by(SUB_CHUNK) {
                        let sub_end = (sub_start + SUB_CHUNK).min(bn);
                        let sub_n = sub_end - sub_start;

                        let t0 = Instant::now();
                        rb.clear();
                        rb.resize(sub_n * padded_dim, 0.0);
                        rb.par_chunks_mut(padded_dim).enumerate().for_each(
                            |(k, chunk)| {
                                let i = sub_start + k;
                                let v = &batch.vectors[i * dim..(i + 1) * dim];
                                rotator.rotate_into(v, chunk);
                            },
                        );
                        t_stream_rot += t0.elapsed().as_secs_f64();

                        let t0 = Instant::now();
                        bids.clear();
                        assign_batch_to_centroids_into(
                            &rb,
                            sub_n,
                            nlist,
                            padded_dim,
                            &centroid_col,
                            &centroid_norms,
                            Metric::L2,
                            &mut bids,
                            &mut dot_products,
                            &mut norms,
                        );
                        t_stream_gemm += t0.elapsed().as_secs_f64();

                        // Group the sub-chunk by cluster so each cluster can
                        // quantise and append its rows without cross-thread
                        // synchronisation.
                        let t0 = Instant::now();
                        cluster_offsets.fill(0);
                        for &cid in &bids {
                            cluster_offsets[cid + 1] += 1;
                        }
                        for cid in 1..=nlist {
                            cluster_offsets[cid] += cluster_offsets[cid - 1];
                        }
                        cluster_order.clear();
                        cluster_order.resize(sub_n, 0);
                        cluster_cursors.copy_from_slice(&cluster_offsets[..nlist]);
                        for (i, &cid) in bids.iter().enumerate() {
                            let pos = cluster_cursors[cid];
                            cluster_order[pos] = i;
                            cluster_cursors[cid] += 1;
                        }
                        t_stream_append += t0.elapsed().as_secs_f64();

                        let t0 = Instant::now();
                        let offsets = &cluster_offsets;
                        let order = &cluster_order;
                        clusters
                            .par_iter_mut()
                            .enumerate()
                            .map_init(
                                || QuantizeScratch::new(padded_dim),
                                |scratch, (cid, cluster)| {
                                    for &i in &order[offsets[cid]..offsets[cid + 1]] {
                                        let rv =
                                            &rb[i * padded_dim..(i + 1) * padded_dim];
                                        let params = quantize_with_centroid_parts_into(
                                            rv,
                                            &cluster.centroid,
                                            &config,
                                            metric,
                                            scratch,
                                        );
                                        cluster.append_packed_for_build(
                                            batch.ids[sub_start + i].clone(),
                                            &scratch.packed_binary,
                                            &scratch.packed_ex,
                                            params,
                                        );
                                    }
                                },
                            )
                            .for_each(drop);
                        t_stream_quant += t0.elapsed().as_secs_f64();
                    }
                    total_vectors += bn;
                    if let Some(flush) = chunk_flush.as_mut() {
                        flush_ready_clusters(&mut clusters, flush).await?;
                    }
                    if bc.is_multiple_of(10) {
                        println!("    {} vectors...", total_vectors);
                    }
                }
                if let Some(flush) = chunk_flush.as_mut() {
                    for (cid, cluster) in clusters.iter_mut().enumerate() {
                        flush_cluster(cid, cluster, flush).await?;
                        // An empty cluster still owns a centroid and a stable
                        // cid. Emit its first base anchor exactly once, matching
                        // write_base_segments without materializing all rows.
                        if flush.versions[cid] == 0 {
                            write_cluster_chunk(cid, cluster, flush).await?;
                        }
                    }
                }
                let t_flush = Instant::now();
                for c in &mut clusters {
                    c.flush_pending();
                    c.release_build_buffers();
                }
                let t_flush = t_flush.elapsed();
                println!(
                    "  Build complete: {} vectors, {} clusters",
                    total_vectors,
                    clusters.len()
                );
                println!("  ── Phase timing ──");
                println!("    rotate reservoir:  {:5.1}s", t_rot.as_secs_f64());
                println!("    k-means (15 iter): {:5.1}s", t_km.as_secs_f64());
                println!("    stream rotate:     {:5.1}s", t_stream_rot);
                println!("    stream GEMM:       {:5.1}s", t_stream_gemm);
                println!("    stream quantise:   {:5.1}s", t_stream_quant);
                println!("    stream append:     {:5.1}s", t_stream_append);
                println!("    flush_pending:     {:5.1}s", t_flush.as_secs_f64());
                let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
                let live_vectors = clusters
                    .iter()
                    .map(|cluster| cluster.num_vectors + cluster.pending_ids.len())
                    .sum();
                let invalid_masks =
                    vec![crate::rabitq::ivf::InvalidMask::None; clusters.len()];
                Ok(IvfRabitqIndex {
                    dim,
                    padded_dim,
                    metric,
                    rotator,
                    invalid_masks,
                    clusters,
                    ex_bits,
                    ip_func,
                    key_kind,
                    live_vectors,
                })
            }

            BuilderState::Loaded { mut index, .. } => {
                index.flush_all_pending();
                Ok(index)
            }
        }
    }

    /// Write delta segments for the dirty clusters.
    ///
    /// Returns the index header and the newly written segments; the caller
    /// publishes them through the metadata catalog.  No existing segment
    /// file is read, modified or deleted. Clusters with no new vectors are
    /// left untouched; this consumes the builder and its new cluster payloads.
    pub async fn flush(
        self,
        istore: &IndexStore,
    ) -> Result<(IndexHeader, Vec<SegmentEntry>), RabitqError> {
        let (header, segments, _) = self.flush_with_mutations(istore).await?;
        Ok((header, segments))
    }

    /// Flush delta segments and return the keys that must be recorded in the
    /// mutation delta so older copies are masked on the next load.
    pub async fn flush_with_mutations(
        self,
        istore: &IndexStore,
    ) -> Result<(IndexHeader, Vec<SegmentEntry>, Vec<IndexKey>), RabitqError> {
        match self.state {
            BuilderState::Loaded {
                mut index,
                cluster_map,
                inserted_keys,
                ..
            } => {
                use crate::rabitq::segment::{
                    ClusterSegmentData, pack_filename, pack_segment_ref,
                    segment_filename, write_segment,
                };

                index.flush_all_pending();
                let header = index.index_header();
                let inserted_keys: Vec<IndexKey> = inserted_keys.into_iter().collect();
                let total_new: usize = index.clusters.iter().map(|c| c.num_vectors).sum();
                let dirty_count =
                    index.clusters.iter().filter(|c| c.num_vectors > 0).count();
                if dirty_count == 0 {
                    println!("Flush: no dirty clusters, nothing to commit.");
                    return Ok((header, Vec::new(), inserted_keys));
                }
                println!(
                    "Flush: {} dirty / {} total clusters (delta segments)",
                    dirty_count,
                    index.clusters.len()
                );
                // Build delta segments. Default: concatenate every dirty
                // cluster's segment into one pack object per shard (catalog
                // keeps one SegmentEntry per cluster with an embedded byte
                // range). `LAKESOUL_VECTOR_INDEX_FORMAT=segments` keeps the
                // historical one-object-per-cluster layout for rollback.
                // Packing removes the per-delta object fan-out that dominated
                // write amplification (measured ~32x object growth for one
                // small append) while the bytes written stay the same.
                let pack_mode = !matches!(
                    std::env::var("LAKESOUL_VECTOR_INDEX_FORMAT")
                        .ok()
                        .as_deref(),
                    Some("segments")
                );
                let mut new_segments: Vec<SegmentEntry> = Vec::with_capacity(dirty_count);
                if pack_mode {
                    let pack_name = pack_filename();
                    let mut pack_bytes: Vec<u8> = Vec::new();
                    for (cid, cluster) in index.clusters.into_iter().enumerate() {
                        if cluster.num_vectors == 0 {
                            continue;
                        }
                        let cid = cid as u32;
                        let new_version = cluster_map
                            .get(&cid)
                            .and_then(|segments| {
                                segments.iter().map(|s| s.segment_version).max()
                            })
                            .unwrap_or(0)
                            + 1;
                        let n_new = cluster.num_vectors;
                        let seg_data = ClusterSegmentData::from_cluster_data(
                            cid,
                            new_version,
                            cluster.centroid,
                            cluster.padded_dim,
                            cluster.ex_bits,
                            cluster.ids.into_owned(),
                            cluster.batch_data,
                            cluster.ex_codes_packed,
                            cluster.f_add_ex.into_owned(),
                            cluster.f_rescale_ex.into_owned(),
                            cluster.delta.into_owned(),
                            cluster.vl.into_owned(),
                        );
                        let bytes = crate::rabitq::segment::serialize_segment_auto(
                            &seg_data,
                            new_version,
                        );
                        let offset = pack_bytes.len() as u64;
                        let len = bytes.len() as u64;
                        if crate::cache_config::config().index_ssd_bytes() > 0 {
                            let key = format!(
                                "{}#{}:{}",
                                istore.full_path(&pack_name),
                                offset,
                                len
                            );
                            crate::rabitq::segment::warm_segment_bytes(&key, &bytes);
                        }
                        pack_bytes.extend_from_slice(&bytes);
                        new_segments.push(SegmentEntry {
                            cluster_id: cid,
                            segment_version: new_version,
                            segment_filename: pack_segment_ref(&pack_name, offset, len),
                            num_vectors: n_new as u32,
                            file_size: len,
                            data_files: Vec::new(),
                            // Stamped by the catalog committer.
                            birth_version: 0,
                        });
                    }
                    if !pack_bytes.is_empty() {
                        istore
                            .store
                            .put(&istore.full_path(&pack_name), pack_bytes.into())
                            .await
                            .map_err(|error| RabitqError::Io(error.to_string()))?;
                    }
                } else {
                    let writes = index
                        .clusters
                        .into_iter()
                        .enumerate()
                        .filter(|(_, c)| c.num_vectors > 0)
                        .map(|(cid, cluster)| {
                            let cid = cid as u32;
                            let new_version = cluster_map
                                .get(&cid)
                                .and_then(|segments| {
                                    segments.iter().map(|s| s.segment_version).max()
                                })
                                .unwrap_or(0)
                                + 1;
                            async move {
                                let n_new = cluster.num_vectors;
                                let fname = segment_filename(cid, new_version);
                                let seg_data = ClusterSegmentData::from_cluster_data(
                                    cid,
                                    new_version,
                                    cluster.centroid,
                                    cluster.padded_dim,
                                    cluster.ex_bits,
                                    cluster.ids.into_owned(),
                                    cluster.batch_data,
                                    cluster.ex_codes_packed,
                                    cluster.f_add_ex.into_owned(),
                                    cluster.f_rescale_ex.into_owned(),
                                    cluster.delta.into_owned(),
                                    cluster.vl.into_owned(),
                                );
                                let file_size =
                                    write_segment(istore, &fname, &seg_data, new_version)
                                        .await?;
                                Ok::<_, RabitqError>(SegmentEntry {
                                    cluster_id: cid,
                                    segment_version: new_version,
                                    segment_filename: fname,
                                    num_vectors: n_new as u32,
                                    file_size,
                                    data_files: Vec::new(),
                                    // Stamped by the catalog committer.
                                    birth_version: 0,
                                })
                            }
                        });
                    new_segments = collect_segment_writes(writes).await?;
                }
                println!(
                    "Flush complete: {} delta segments ({} new vectors)",
                    new_segments.len(),
                    total_new
                );
                Ok((header, new_segments, inserted_keys))
            }
            BuilderState::Fresh { .. } => Err(RabitqError::InvalidConfig(
                "call build() before flush() for fresh builder",
            )),
        }
    }
}

#[cfg(test)]
mod upload_scheduler_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Barrier, Notify, Semaphore};
    use tokio::time::{Duration, timeout};

    #[derive(Default)]
    struct WriteCounts {
        admitted: AtomicUsize,
        started: AtomicUsize,
        active: AtomicUsize,
        peak: AtomicUsize,
        settled: AtomicUsize,
        cancelled: AtomicUsize,
    }

    struct WriteGuard {
        counts: Arc<WriteCounts>,
        settled: bool,
    }

    impl WriteGuard {
        fn start(counts: Arc<WriteCounts>) -> Self {
            counts.started.fetch_add(1, Ordering::SeqCst);
            let active = counts.active.fetch_add(1, Ordering::SeqCst) + 1;
            counts.peak.fetch_max(active, Ordering::SeqCst);
            Self {
                counts,
                settled: false,
            }
        }
    }

    impl Drop for WriteGuard {
        fn drop(&mut self) {
            self.counts.active.fetch_sub(1, Ordering::SeqCst);
            let counter = if self.settled {
                &self.counts.settled
            } else {
                &self.counts.cancelled
            };
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn upload_error_drains_admitted_siblings_without_starting_more() {
        let counts = Arc::new(WriteCounts::default());
        let barrier = Arc::new(Barrier::new(8));
        let release = Arc::new(Semaphore::new(0));
        let failure = Arc::new(Notify::new());
        let writes = (0..24).map({
            let counts = Arc::clone(&counts);
            let barrier = Arc::clone(&barrier);
            let release = Arc::clone(&release);
            let failure = Arc::clone(&failure);
            move |cid| {
                counts.admitted.fetch_add(1, Ordering::SeqCst);
                let counts = Arc::clone(&counts);
                let barrier = Arc::clone(&barrier);
                let release = Arc::clone(&release);
                let failure = Arc::clone(&failure);
                async move {
                    let mut guard = WriteGuard::start(counts);
                    barrier.wait().await;
                    if cid == 0 {
                        guard.settled = true;
                        drop(guard);
                        failure.notify_one();
                        return Err(RabitqError::Io("first cluster failed".into()));
                    }
                    release.acquire().await.expect("release siblings").forget();
                    guard.settled = true;
                    Ok(cid)
                }
            }
        });
        let task = tokio::spawn(collect_segment_writes(writes));
        timeout(Duration::from_secs(5), failure.notified())
            .await
            .expect("all eight writes must start and the first must fail");
        assert_eq!(counts.admitted.load(Ordering::SeqCst), 8);
        assert_eq!(counts.started.load(Ordering::SeqCst), 8);
        assert_eq!(counts.settled.load(Ordering::SeqCst), 1);
        assert_eq!(counts.active.load(Ordering::SeqCst), 7);
        assert_eq!(counts.cancelled.load(Ordering::SeqCst), 0);
        assert!(
            !task.is_finished(),
            "failure must wait for admitted siblings"
        );

        release.add_permits(7);
        let error = timeout(Duration::from_secs(5), task)
            .await
            .expect("drain admitted writes")
            .expect("scheduler task")
            .unwrap_err();
        assert_eq!(error.to_string(), "I/O error: first cluster failed");
        assert_eq!(counts.admitted.load(Ordering::SeqCst), 8);
        assert_eq!(counts.started.load(Ordering::SeqCst), 8);
        assert_eq!(counts.settled.load(Ordering::SeqCst), 8);
        assert_eq!(counts.active.load(Ordering::SeqCst), 0);
        assert_eq!(counts.cancelled.load(Ordering::SeqCst), 0);
        assert_eq!(counts.peak.load(Ordering::SeqCst), 8);
    }

    #[tokio::test]
    async fn upload_batches_preserve_order_and_first_cluster_error() {
        let completion_order = Arc::new(Mutex::new(Vec::new()));
        let writes = (0..19).map(|cid| {
            let completion_order = Arc::clone(&completion_order);
            async move {
                for _ in 0..7 - cid % 8 {
                    tokio::task::yield_now().await;
                }
                completion_order.lock().unwrap().push(cid);
                Ok(cid)
            }
        });
        let output = collect_segment_writes(writes).await.unwrap();
        assert_eq!(output, (0..19).collect::<Vec<_>>());
        assert_ne!(*completion_order.lock().unwrap(), output);

        let writes = (0..19).map(|cid| async move {
            if cid == 0 {
                tokio::task::yield_now().await;
            }
            if cid == 0 || cid == 3 {
                Err(RabitqError::Io(format!("cluster {cid} failed")))
            } else {
                Ok(cid)
            }
        });
        let error = collect_segment_writes(writes).await.unwrap_err();
        assert_eq!(error.to_string(), "I/O error: cluster 0 failed");
    }
}

#[cfg(test)]
mod sample_per_centroid_tests {
    use super::*;
    use crate::rabitq::key::IndexKey;

    fn builder(nlist: usize, sample_per_centroid: usize) -> IvfRabitqBuilder {
        IvfRabitqBuilder::new(
            4,
            nlist,
            7,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            true,
            0,
        )
        .with_sample_per_centroid(sample_per_centroid)
    }

    fn reservoir_stats(builder: &IvfRabitqBuilder) -> (usize, usize, usize) {
        match &builder.state {
            BuilderState::Fresh {
                reservoir_capacity,
                reservoir_count,
                reservoir_seen,
                ..
            } => (*reservoir_capacity, *reservoir_count, *reservoir_seen),
            _ => panic!("expected a fresh builder"),
        }
    }

    #[test]
    fn default_capacity_is_nlist_times_64() {
        let builder = IvfRabitqBuilder::new(
            4,
            8,
            7,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            true,
            0,
        );
        assert_eq!(reservoir_stats(&builder).0, 8 * 64);
    }

    #[test]
    fn configured_sample_per_centroid_scales_reservoir() {
        let mut builder = builder(8, 128);
        assert_eq!(reservoir_stats(&builder).0, 1024);
        let vectors = vec![0.0f32; 2000 * 4];
        let batch = IdAndVecBatch {
            ids: (0..2000i32)
                .map(|i| IndexKey::new(i.to_le_bytes()))
                .collect(),
            vectors,
        };
        builder.insert_batch(batch).unwrap();
        let (capacity, count, seen) = reservoir_stats(&builder);
        assert_eq!(capacity, 1024);
        assert_eq!(count, 1024);
        assert_eq!(seen, 2000);
    }

    #[test]
    fn small_shard_keeps_every_row() {
        let mut builder = builder(8, 128);
        let batch = IdAndVecBatch {
            ids: (0..100i32)
                .map(|i| IndexKey::new(i.to_le_bytes()))
                .collect(),
            vectors: vec![0.0f32; 100 * 4],
        };
        builder.insert_batch(batch).unwrap();
        let (_, count, seen) = reservoir_stats(&builder);
        assert_eq!(count, 100);
        assert_eq!(seen, 100);
    }
}

#[cfg(test)]
#[path = "incremental_metric_tests.rs"]
mod incremental_metric_tests;
