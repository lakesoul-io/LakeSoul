// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Encoded compaction for immutable IVF+RaBitQ segment snapshots.
//!
//! This module rewrites packed codes and their stored factors without decoding
//! approximate vectors or invoking a quantizer. Catalog snapshot pinning,
//! publication, mutation-chain management, and garbage collection belong to
//! the caller.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::mem::size_of;

use object_store::ObjectStoreExt;
use object_store::path::Path;
use thiserror::Error;

use crate::rabitq::ivf::cluster::ClusterData;
use crate::rabitq::key::IndexKey;
use crate::rabitq::mutation::MutationState;
use crate::rabitq::quantizer::QuantizedParams;
use crate::rabitq::rotation::DynamicRotator;
use crate::rabitq::segment::{
    ClusterSegmentData, IndexHeader, IndexStore, SegmentEntry, read_segments_bulk,
    segment_filename, write_segment,
};
use crate::rabitq::simd;
use crate::rabitq::{RabitqError, is_supported_total_bits};

/// Errors from fixed-codebook compaction.
#[derive(Debug, Error)]
pub enum EncodedCompactionError {
    #[error(transparent)]
    Index(#[from] RabitqError),
    #[error(
        "source snapshot has duplicate live primary keys; compaction requires a proven winner or a full rebuild"
    )]
    AmbiguousLiveKey,
    #[error("encoded run exceeds {resource} budget: needs {required}, limit {limit}")]
    BudgetExceeded {
        resource: &'static str,
        required: u64,
        limit: u64,
    },
}

/// Work limits for one encoded delta run. Limits are inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodedRunBudget {
    /// Sum of the selected entries' serialized segment sizes.
    pub max_input_bytes: u64,
    /// Exact serialized size of the replacement, including an empty endpoint.
    pub max_output_bytes: u64,
    /// Physical rows in the selected entries, including masked rows.
    pub max_rows: usize,
    /// Sum of selected input key lengths, including masked rows.
    pub max_key_bytes: usize,
    /// Loaded mutation entries' inline storage and spilled key buffers.
    pub max_mutation_bytes: usize,
}

/// Physical and logical sizes observed during one compaction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EncodedCompactionStats {
    pub physical_before: usize,
    pub live_after: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub segments_before: usize,
    pub segments_after: usize,
}

/// Newly written segments and statistics for a compacted snapshot or run.
#[derive(Debug, Clone, PartialEq)]
pub struct EncodedCompactionResult {
    pub header: IndexHeader,
    pub segments: Vec<SegmentEntry>,
    pub stats: EncodedCompactionStats,
}

/// Consolidate an explicit full-shard segment snapshot without changing its
/// IVF codebook or quantized row representation.
///
/// `source` and `output` may have different prefixes so the caller can stage
/// immutable output files before catalog publication. The source list must be
/// the exact pinned snapshot chosen by the caller and must contain one v0
/// centroid anchor for every contiguous cluster id. No catalog, manifest,
/// `LATEST`, or source-frontier operation is performed here.
///
/// A row is retained iff it is valid under `mutation`. Multiple rows with the
/// same live key fail closed because this API has no caller-origin proof for
/// choosing a winner. Every retained row is copied by unpacking and repacking
/// only the FastScan binary layout; the binary code, extended code, and all
/// scalar factors remain unchanged. No original vector is decoded and no
/// KMeans or quantizer path is called.
///
/// Output entries are version-0 base segments with `birth_version == 0` as a
/// publication placeholder. After an anchored rebuild commit succeeds, the
/// caller must assign the new generation's birth revision (normally 1) and
/// clear the old mutation chain. `data_files` is the sorted union of the exact
/// source coverage strings only when every source segment has known coverage;
/// if any source entry is unknown (empty), output coverage remains unknown.
/// This helper never synthesizes data-file names or deletes source files.
pub async fn compact_encoded_snapshot(
    source: &IndexStore,
    output: &IndexStore,
    header: &IndexHeader,
    source_segments: &[SegmentEntry],
    mutation: Option<&MutationState>,
) -> Result<EncodedCompactionResult, EncodedCompactionError> {
    validate_header(header)?;
    let groups = validate_source_entries(source_segments)?;

    let bytes_before = source_segments.iter().try_fold(0u64, |total, entry| {
        total
            .checked_add(entry.file_size)
            .ok_or(RabitqError::InvalidPersistence(
                "source segment byte total overflows",
            ))
    })?;
    let mut physical_before = 0usize;
    let mut live_keys = HashSet::<IndexKey>::new();
    let mut compacted_clusters = Vec::with_capacity(groups.len());
    // Pack layouts: one object read per pack, local slices for every cluster.
    let filenames: Vec<String> = source_segments
        .iter()
        .map(|entry| entry.segment_filename.clone())
        .collect();
    let mut bulk: std::collections::HashMap<String, ClusterSegmentData> =
        read_segments_bulk(source, &filenames)
            .await?
            .into_iter()
            .zip(filenames.iter().cloned())
            .map(|(data, filename)| (filename, data))
            .collect();

    for (cluster_id, entries) in groups {
        let mut segment_data = Vec::with_capacity(entries.len());
        let mut reference_centroid: Option<Vec<f32>> = None;
        for entry in entries {
            let mut data = bulk.remove(&entry.segment_filename).ok_or(
                RabitqError::InvalidPersistence("compaction source segment missing"),
            )?;
            validate_segment_data(&data, entry, header, reference_centroid.as_deref())?;
            if reference_centroid.is_none() {
                reference_centroid = Some(data.centroid.clone());
            }
            physical_before = physical_before.checked_add(data.ids.len()).ok_or(
                RabitqError::InvalidPersistence("source physical row total overflows"),
            )?;
            data.birth_version = entry.birth_version;
            segment_data.push(data);
        }

        let source_cluster = ClusterData::merge_segments_sequential(segment_data)?;
        let mut compacted = ClusterData::new(
            source_cluster.centroid.clone(),
            header.padded_dim,
            header.ex_bits,
        );
        for row in 0..source_cluster.num_vectors {
            let key = source_cluster.ids.key(row);
            let birth = source_cluster.ids_birth[row];
            if !mutation.is_none_or(|state| state.is_valid(&key, birth)) {
                continue;
            }
            if !live_keys.insert(key.clone()) {
                return Err(EncodedCompactionError::AmbiguousLiveKey);
            }

            let quantized = source_cluster.reconstruct_packed_vector(row);
            compacted.append_packed_for_build(
                key,
                &quantized.binary_code_packed,
                &quantized.ex_code_packed,
                QuantizedParams {
                    f_add: quantized.f_add,
                    f_rescale: quantized.f_rescale,
                    f_error: quantized.f_error,
                    delta: quantized.delta,
                    vl: quantized.vl,
                    f_add_ex: quantized.f_add_ex,
                    f_rescale_ex: quantized.f_rescale_ex,
                },
            );
        }
        compacted.flush_build_pending();
        compacted_clusters.push((cluster_id, compacted));
    }

    let coverage = known_coverage_union(source_segments);
    let mut output_segments = Vec::with_capacity(compacted_clusters.len());
    let mut bytes_after = 0u64;
    for (cluster_id, cluster) in compacted_clusters {
        let segment_version = 0;
        let filename = segment_filename(cluster_id, segment_version);
        let num_vectors = u32::try_from(cluster.num_vectors).map_err(|_| {
            RabitqError::InvalidPersistence("compacted cluster row count exceeds u32")
        })?;
        let data = ClusterSegmentData::from_cluster_data(
            cluster_id,
            segment_version,
            cluster.centroid,
            header.padded_dim,
            header.ex_bits,
            cluster.ids.into_owned(),
            cluster.batch_data,
            cluster.ex_codes_packed,
            cluster.f_add_ex.into_owned(),
            cluster.f_rescale_ex.into_owned(),
            cluster.delta.into_owned(),
            cluster.vl.into_owned(),
        );
        let file_size = write_segment(output, &filename, &data, segment_version).await?;
        bytes_after =
            bytes_after
                .checked_add(file_size)
                .ok_or(RabitqError::InvalidPersistence(
                    "compacted segment byte total overflows",
                ))?;
        output_segments.push(SegmentEntry {
            cluster_id,
            segment_version,
            segment_filename: filename,
            num_vectors,
            file_size,
            data_files: coverage.clone(),
            // The catalog sets the generation birth revision after publication.
            birth_version: 0,
        });
    }

    Ok(EncodedCompactionResult {
        header: header.clone(),
        stats: EncodedCompactionStats {
            physical_before,
            live_after: live_keys.len(),
            bytes_before,
            bytes_after,
            segments_before: source_segments.len(),
            segments_after: output_segments.len(),
        },
        segments: output_segments,
    })
}

/// Rewrite one whole cluster (its v0 anchor plus every delta) into a single new
/// v0 base segment without changing its centroid or the shard codebook.
///
/// This is the local-rewrite primitive a cluster-maintenance worker needs when
/// a hot cluster has accumulated too many runs / masked rows: unlike
/// [`compact_encoded_run`], the input includes the v0 anchor and the output is a
/// new v0 segment whose rows are stamped with `cut_revision`. The caller pins
/// the exact cut, supplies the complete mutation state as of `cut_revision`,
/// stages immutable output objects and publishes them atomically; this helper
/// touches no catalog or source object.
pub async fn compact_encoded_cluster(
    source: &IndexStore,
    output: &IndexStore,
    header: &IndexHeader,
    cluster_id: u32,
    selected: &[SegmentEntry],
    mutation: &MutationState,
    cut_revision: u64,
) -> Result<EncodedCompactionResult, EncodedCompactionError> {
    if selected.is_empty() || cut_revision == 0 {
        return Err(RabitqError::InvalidPersistence(
            "encoded cluster rewrite requires a nonempty cluster and a nonzero cut revision",
        )
        .into());
    }
    validate_run_header(header)?;
    let mut anchors = 0usize;
    let mut bytes_before = 0u64;
    let mut physical_before = 0usize;
    for entry in selected {
        if entry.cluster_id != cluster_id {
            return Err(RabitqError::InvalidPersistence(
                "encoded cluster rewrite selection spans multiple clusters",
            )
            .into());
        }
        if entry.segment_version == 0 {
            anchors += 1;
        }
        if entry.birth_version == 0 || entry.birth_version > cut_revision {
            return Err(RabitqError::InvalidPersistence(
                "encoded cluster segment birth is unknown or newer than the cut",
            )
            .into());
        }
        bytes_before = bytes_before.checked_add(entry.file_size).ok_or(
            RabitqError::InvalidPersistence("encoded cluster byte total overflows"),
        )?;
        physical_before = physical_before
            .checked_add(entry.num_vectors as usize)
            .ok_or(RabitqError::InvalidPersistence(
                "encoded cluster row total overflows",
            ))?;
    }
    if anchors != 1 {
        return Err(RabitqError::InvalidPersistence(
            "encoded cluster rewrite requires exactly one v0 anchor",
        )
        .into());
    }
    let mut ordered: Vec<_> = selected.iter().collect();
    ordered.sort_unstable_by_key(|entry| entry.segment_version);
    if ordered[0].segment_version != 0
        || ordered
            .windows(2)
            .any(|pair| pair[0].segment_version == pair[1].segment_version)
    {
        return Err(RabitqError::InvalidPersistence(
            "encoded cluster rewrite requires unique ordered segment versions",
        )
        .into());
    }
    let filenames: Vec<String> = ordered
        .iter()
        .map(|entry| entry.segment_filename.clone())
        .collect();
    let mut bulk: std::collections::HashMap<String, ClusterSegmentData> =
        read_segments_bulk(source, &filenames)
            .await?
            .into_iter()
            .zip(filenames.iter().cloned())
            .map(|(data, filename)| (filename, data))
            .collect();
    let mut segment_data = Vec::with_capacity(ordered.len());
    let mut reference_centroid: Option<Vec<f32>> = None;
    for entry in ordered {
        let mut data = bulk.remove(&entry.segment_filename).ok_or(
            RabitqError::InvalidPersistence("encoded cluster source segment missing"),
        )?;
        validate_segment_data(&data, entry, header, reference_centroid.as_deref())?;
        if reference_centroid.is_none() {
            reference_centroid = Some(data.centroid.clone());
        }
        data.birth_version = entry.birth_version;
        segment_data.push(data);
    }
    let source_cluster = ClusterData::merge_segments_sequential(segment_data)?;
    let mut compacted = ClusterData::new(
        source_cluster.centroid.clone(),
        header.padded_dim,
        header.ex_bits,
    );
    let mut live_keys = HashSet::<IndexKey>::new();
    for row in 0..source_cluster.num_vectors {
        let key = source_cluster.ids.key(row);
        let birth = source_cluster.ids_birth[row];
        if !mutation.is_valid(&key, birth) {
            continue;
        }
        if !live_keys.insert(key.clone()) {
            return Err(EncodedCompactionError::AmbiguousLiveKey);
        }
        let quantized = source_cluster.reconstruct_packed_vector(row);
        compacted.append_packed_for_build(
            key,
            &quantized.binary_code_packed,
            &quantized.ex_code_packed,
            QuantizedParams {
                f_add: quantized.f_add,
                f_rescale: quantized.f_rescale,
                f_error: quantized.f_error,
                delta: quantized.delta,
                vl: quantized.vl,
                f_add_ex: quantized.f_add_ex,
                f_rescale_ex: quantized.f_rescale_ex,
            },
        );
    }
    compacted.flush_build_pending();
    let live_after = compacted.num_vectors;
    let segment_version = 0;
    let filename = segment_filename(cluster_id, segment_version);
    let num_vectors = u32::try_from(live_after).map_err(|_| {
        RabitqError::InvalidPersistence("rewritten cluster row count exceeds u32")
    })?;
    let coverage = known_coverage_union(selected);
    let data = ClusterSegmentData::from_cluster_data(
        cluster_id,
        segment_version,
        compacted.centroid,
        header.padded_dim,
        header.ex_bits,
        compacted.ids.into_owned(),
        compacted.batch_data,
        compacted.ex_codes_packed,
        compacted.f_add_ex.into_owned(),
        compacted.f_rescale_ex.into_owned(),
        compacted.delta.into_owned(),
        compacted.vl.into_owned(),
    );
    let file_size = write_segment(output, &filename, &data, segment_version).await?;
    Ok(EncodedCompactionResult {
        header: header.clone(),
        segments: vec![SegmentEntry {
            cluster_id,
            segment_version,
            segment_filename: filename,
            num_vectors,
            file_size,
            data_files: coverage,
            birth_version: cut_revision,
        }],
        stats: EncodedCompactionStats {
            physical_before,
            live_after,
            bytes_before,
            bytes_after: file_size,
            segments_before: selected.len(),
            segments_after: 1,
        },
    })
}

/// Compact one selected run of at least two immutable delta segments in a
/// single cluster. The caller pins the exact cut, proves compatible codebook
/// lineage and supplies the complete shard mutation state as of `cut_revision`,
/// not a state reconstructed from just the selected segments. Version gaps
/// are allowed; selecting a consecutive run in the actual snapshot and
/// retaining the unchanged v0 anchor and other segments are caller duties.
///
/// Rows masked at their original birth are removed before the remaining rows
/// are promoted to birth `cut_revision`. By retaining the current mutation
/// chain at publication, a later mutation (> cut) still masks those rows. The
/// replacement uses the greatest selected segment version, even when empty,
/// so the caller can retain that endpoint for subsequent delta allocation.
/// Two live copies of a key in the selected run are an error; uniqueness
/// against unselected rows is part of the caller's source proof.
///
/// Budgets are checked over declared input sizes/rows/key bytes, the supplied
/// loaded mutation state, and exact output serialization. Decoded payloads
/// must match the input declarations. These are work limits, not an RSS
/// reservation or a replacement for trusted immutable inputs. `data_files`
/// retains the selected known coverage union (unknown stays unknown). No
/// catalog, mutation or source object is changed.
pub async fn compact_encoded_run(
    source: &IndexStore,
    output: &IndexStore,
    header: &IndexHeader,
    selected: &[SegmentEntry],
    mutation: &MutationState,
    cut_revision: u64,
    budget: EncodedRunBudget,
) -> Result<EncodedCompactionResult, EncodedCompactionError> {
    if selected.len() < 2 || cut_revision == 0 {
        return Err(RabitqError::InvalidPersistence(
            "encoded run requires at least two deltas and a nonzero cut revision",
        )
        .into());
    }
    validate_run_header(header)?;
    validate_run_mutations(mutation, cut_revision, budget.max_mutation_bytes)?;

    let cluster_id = selected[0].cluster_id;
    let mut bytes_before = 0;
    let mut physical_before = 0usize;
    let mut input_key_bytes = 0;
    let mut filenames = HashSet::new();
    let mut versions = HashSet::new();
    for entry in selected {
        let filename = entry.segment_filename.as_str();
        if entry.cluster_id != cluster_id || entry.segment_version == 0 {
            return Err(RabitqError::InvalidPersistence(
                "encoded run must contain only deltas of one cluster",
            )
            .into());
        }
        if entry.birth_version == 0 || entry.birth_version > cut_revision {
            return Err(RabitqError::InvalidPersistence(
                "encoded run segment birth is unknown or newer than the cut",
            )
            .into());
        }
        let rows = entry.num_vectors as usize;
        bytes_before = add_run_bytes(bytes_before, entry.file_size)?;
        physical_before =
            physical_before
                .checked_add(rows)
                .ok_or(RabitqError::InvalidPersistence(
                    "encoded run row count overflows",
                ))?;
        check_run_budget("input bytes", bytes_before, budget.max_input_bytes)?;
        check_run_budget("input rows", physical_before as u64, budget.max_rows as u64)?;
        if filename.is_empty()
            || !Path::parse(filename).is_ok_and(|path| path.as_ref() == filename)
            || !filenames.insert(filename)
            || !versions.insert(entry.segment_version)
        {
            return Err(RabitqError::InvalidPersistence(
                "encoded run has an invalid or duplicate segment entry",
            )
            .into());
        }
        // Once the header and row count are known, only the key lengths
        // contribute variable bytes to a SEG2 payload.
        let segment_key_bytes = entry
            .file_size
            .checked_sub(encoded_run_segment_bytes(header, rows, 0)?)
            .ok_or(RabitqError::InvalidPersistence(
                "encoded run segment size is below its layout minimum",
            ))?;
        input_key_bytes = add_run_bytes(input_key_bytes, segment_key_bytes)?;
        check_run_budget(
            "input key bytes",
            input_key_bytes,
            budget.max_key_bytes as u64,
        )?;
    }
    let mut ordered: Vec<_> = selected.iter().collect();
    ordered.sort_unstable_by_key(|entry| entry.segment_version);
    let segment_version = ordered.last().expect("validated run").segment_version;
    let ordered_filenames: Vec<String> = ordered
        .iter()
        .map(|entry| entry.segment_filename.clone())
        .collect();
    let mut run_bulk: std::collections::HashMap<String, ClusterSegmentData> =
        read_segments_bulk(source, &ordered_filenames)
            .await?
            .into_iter()
            .zip(ordered_filenames.iter().cloned())
            .map(|(data, filename)| (filename, data))
            .collect();

    let mut compacted: Option<ClusterData> = None;
    let mut output_key_bytes = 0;
    let mut output_bytes = encoded_run_segment_bytes(header, 0, 0)?;
    check_run_budget("output bytes", output_bytes, budget.max_output_bytes)?;
    let mut live_keys = HashSet::<IndexKey>::new();
    // Allocate the scratch on the first surviving row and reuse it across
    // this run's input segments.
    let mut reconstruction = None;
    for entry in ordered {
        let mut data = run_bulk.remove(&entry.segment_filename).ok_or(
            RabitqError::InvalidPersistence("compaction run segment missing"),
        )?;
        validate_segment_data(
            &data,
            entry,
            header,
            compacted
                .as_ref()
                .map(|cluster| cluster.centroid.as_slice()),
        )?;
        let segment_key_bytes = data
            .ids
            .iter()
            .try_fold(0, |bytes, key| add_run_bytes(bytes, key.len() as u64))?;
        if encoded_run_segment_bytes(header, data.ids.len(), segment_key_bytes)?
            != entry.file_size
        {
            return Err(RabitqError::InvalidPersistence(
                "encoded run segment size does not match its entry",
            )
            .into());
        }

        // Keep only one decoded input segment alongside the compacted result.
        // Copy survivors directly, avoiding a separate physical merge/repack.
        let destination = compacted.get_or_insert_with(|| {
            ClusterData::new(data.centroid.clone(), header.padded_dim, header.ex_bits)
        });
        data.birth_version = entry.birth_version;
        let cluster = ClusterData::from_segment(data);
        for row in 0..cluster.num_vectors {
            let key = cluster.ids.key(row);
            if !mutation.is_valid(&key, cluster.ids_birth[row]) {
                continue;
            }
            if !live_keys.insert(key.clone()) {
                return Err(EncodedCompactionError::AmbiguousLiveKey);
            }
            if u32::try_from(live_keys.len()).is_err() {
                return Err(RabitqError::InvalidPersistence(
                    "encoded run output row count exceeds u32",
                )
                .into());
            }
            output_key_bytes = add_run_bytes(output_key_bytes, key.len() as u64)?;
            output_bytes =
                encoded_run_segment_bytes(header, live_keys.len(), output_key_bytes)?;
            check_run_budget("output bytes", output_bytes, budget.max_output_bytes)?;
            reconstruction
                .get_or_insert_with(|| RunReconstruction::new(header.padded_dim))
                .append(destination, &cluster, row, &key);
        }
    }

    let mut cluster = compacted.expect("validated run");
    cluster.flush_build_pending();
    let live_after = cluster.num_vectors;
    drop(live_keys);
    let data = ClusterSegmentData::from_cluster_data(
        cluster_id,
        segment_version,
        cluster.centroid,
        header.padded_dim,
        header.ex_bits,
        cluster.ids.into_owned(),
        cluster.batch_data,
        cluster.ex_codes_packed,
        cluster.f_add_ex.into_owned(),
        cluster.f_rescale_ex.into_owned(),
        cluster.delta.into_owned(),
        cluster.vl.into_owned(),
    );
    let filename = segment_filename(cluster_id, segment_version);
    let file_size = write_segment(output, &filename, &data, segment_version).await?;
    if file_size != output_bytes {
        return Err(RabitqError::InvalidPersistence(
            "encoded run output differs from its predicted serialized size",
        )
        .into());
    }
    Ok(EncodedCompactionResult {
        header: header.clone(),
        segments: vec![SegmentEntry {
            cluster_id,
            segment_version,
            segment_filename: filename,
            num_vectors: live_after as u32,
            file_size,
            data_files: known_coverage_union(selected),
            birth_version: cut_revision,
        }],
        stats: EncodedCompactionStats {
            physical_before,
            live_after,
            bytes_before,
            bytes_after: file_size,
            segments_before: selected.len(),
            segments_after: 1,
        },
    })
}

struct RunReconstruction {
    unpacked: Vec<u8>,
    packed: Vec<u8>,
}

impl RunReconstruction {
    fn new(padded_dim: usize) -> Self {
        Self {
            unpacked: vec![0; padded_dim],
            packed: vec![0; padded_dim / 8],
        }
    }

    fn append(
        &mut self,
        destination: &mut ClusterData,
        source: &ClusterData,
        row: usize,
        key: &IndexKey,
    ) {
        let batch = row / simd::FASTSCAN_BATCH_SIZE;
        let lane = row % simd::FASTSCAN_BATCH_SIZE;
        simd::unpack_fastscan_lane(
            source.batch_bin_codes(batch),
            lane,
            self.packed.len(),
            &mut self.unpacked,
        );
        simd::pack_binary_code(&self.unpacked, &mut self.packed, source.padded_dim);
        let extended = if source.ex_bits == 0 {
            &[][..]
        } else {
            source.ex_codes_packed.get(row)
        };
        destination.append_packed_for_build(
            key.clone(),
            &self.packed,
            extended,
            QuantizedParams {
                f_add: source.batch_f_add(batch)[lane],
                f_rescale: source.batch_f_rescale(batch)[lane],
                f_error: source.batch_f_error(batch)[lane],
                delta: source.delta.at(row),
                vl: source.vl.at(row),
                f_add_ex: source.f_add_ex.at(row),
                f_rescale_ex: source.f_rescale_ex.at(row),
            },
        );
    }
}

fn validate_run_header(header: &IndexHeader) -> Result<(), RabitqError> {
    use crate::rabitq::rotation::RotatorType;

    let padded_dim = header.padded_dim;
    let expected_rotation_bytes = match header.rotator_type {
        RotatorType::MatrixRotator if padded_dim == header.dim => padded_dim
            .checked_mul(padded_dim)
            .and_then(|cells| cells.checked_mul(size_of::<f32>())),
        RotatorType::FhtKacRotator
            if header.dim.div_ceil(64).checked_mul(64) == Some(padded_dim) =>
        {
            Some(padded_dim / 2)
        }
        _ => None,
    };
    if header.dim == 0
        || u32::try_from(padded_dim).is_err()
        || !padded_dim.is_multiple_of(16)
        || padded_dim
            .checked_mul(crate::rabitq::simd::FASTSCAN_BATCH_SIZE)
            .is_none()
        || header.ex_bits.checked_add(1) != Some(header.total_bits)
        || !is_supported_total_bits(header.total_bits)
        || expected_rotation_bytes != Some(header.rotator_data.len())
    {
        return Err(RabitqError::InvalidPersistence(
            "invalid encoded run header",
        ));
    }
    Ok(())
}

fn validate_run_mutations(
    mutation: &MutationState,
    cut_revision: u64,
    max_bytes: usize,
) -> Result<(), EncodedCompactionError> {
    if mutation.revision() > cut_revision {
        return Err(RabitqError::InvalidPersistence(
            "encoded run mutation state is newer than its cut",
        )
        .into());
    }
    let mut bytes = mutation
        .entry_count()
        .checked_mul(size_of::<(IndexKey, u64)>())
        .ok_or(RabitqError::InvalidPersistence(
            "encoded run mutation size overflows",
        ))? as u64;
    check_run_budget("mutation bytes", bytes, max_bytes as u64)?;
    for (key, revision) in mutation.entries() {
        if *revision > cut_revision {
            return Err(RabitqError::InvalidPersistence(
                "encoded run mutation entry is newer than its cut",
            )
            .into());
        }
        bytes = add_run_bytes(bytes, key.heap_bytes() as u64)?;
        check_run_budget("mutation bytes", bytes, max_bytes as u64)?;
    }
    Ok(())
}

fn check_run_budget(
    resource: &'static str,
    required: u64,
    limit: u64,
) -> Result<(), EncodedCompactionError> {
    if required > limit {
        return Err(EncodedCompactionError::BudgetExceeded {
            resource,
            required,
            limit,
        });
    }
    Ok(())
}

fn add_run_bytes(total: u64, bytes: u64) -> Result<u64, RabitqError> {
    total
        .checked_add(bytes)
        .ok_or(RabitqError::InvalidPersistence(
            "encoded run byte count overflows",
        ))
}

/// Exact SEG2 size as emitted by `write_segment`: fixed prefix/lengths/CRC,
/// centroid floats, padded FastScan batches, and framed keys/codes/factors.
/// Call only with a validated header and layout.
fn encoded_run_segment_bytes(
    header: &IndexHeader,
    rows: usize,
    key_bytes: u64,
) -> Result<u64, RabitqError> {
    // v2 segment layout: 21-byte header + centroid + per-row (key length, key,
    // four f32 factor arrays, per-vector CRC) + batch block + 48-byte trailer.
    const FIXED_BYTES: u64 = 21 + 8 + 48;
    const ROW_FIELDS: u64 = 4 + 4 * size_of::<f32>() as u64 + 4;
    let padded_dim = header.padded_dim as u64;
    let ex_bytes = padded_dim * header.ex_bits as u64 / 8;
    let per_row = ROW_FIELDS + ex_bytes;
    let row_bytes = (rows as u64).checked_mul(per_row);
    let batch_bytes = (ClusterData::batch_stride(header.padded_dim) as u64)
        .checked_mul(rows.div_ceil(crate::rabitq::simd::FASTSCAN_BATCH_SIZE) as u64);
    let (Some(row_bytes), Some(batch_bytes)) = (row_bytes, batch_bytes) else {
        return Err(RabitqError::InvalidPersistence(
            "encoded run size overflows",
        ));
    };
    [row_bytes, batch_bytes, key_bytes].into_iter().try_fold(
        FIXED_BYTES + padded_dim * size_of::<f32>() as u64,
        add_run_bytes,
    )
}

fn validate_header(header: &IndexHeader) -> Result<(), RabitqError> {
    if header.dim == 0
        || header.padded_dim < header.dim
        || !header.padded_dim.is_multiple_of(8)
        || header.ex_bits.checked_add(1) != Some(header.total_bits)
        || !is_supported_total_bits(header.total_bits)
    {
        return Err(RabitqError::InvalidPersistence(
            "invalid compaction index header",
        ));
    }
    let rotator = DynamicRotator::deserialize(
        header.dim,
        header.padded_dim,
        header.rotator_type,
        &header.rotator_data,
    )?;
    if rotator.dim() != header.dim || rotator.padded_dim() != header.padded_dim {
        return Err(RabitqError::InvalidPersistence(
            "rotator dimensions do not match compaction header",
        ));
    }
    Ok(())
}

fn validate_source_entries<'a>(
    source_segments: &'a [SegmentEntry],
) -> Result<Vec<(u32, Vec<&'a SegmentEntry>)>, RabitqError> {
    if source_segments.is_empty() {
        return Err(RabitqError::InvalidPersistence(
            "compaction requires a non-empty anchored shard",
        ));
    }

    let mut groups = BTreeMap::<u32, Vec<&SegmentEntry>>::new();
    let mut filenames = HashSet::with_capacity(source_segments.len());
    for entry in source_segments {
        if entry.segment_filename.is_empty() || !filenames.insert(&entry.segment_filename)
        {
            return Err(RabitqError::InvalidPersistence(
                "empty or duplicate source segment filename",
            ));
        }
        groups.entry(entry.cluster_id).or_default().push(entry);
    }

    for (expected, (cluster_id, entries)) in groups.iter_mut().enumerate() {
        if usize::try_from(*cluster_id).ok() != Some(expected) {
            return Err(RabitqError::InvalidPersistence(
                "source cluster ids are not contiguous from zero",
            ));
        }
        let mut versions = HashSet::with_capacity(entries.len());
        let mut anchors = 0;
        for entry in entries.iter() {
            if !versions.insert(entry.segment_version) {
                return Err(RabitqError::InvalidPersistence(
                    "duplicate source segment version within cluster",
                ));
            }
            anchors += usize::from(entry.segment_version == 0);
        }
        if anchors != 1 {
            return Err(RabitqError::InvalidPersistence(
                "every source cluster must have exactly one v0 centroid anchor",
            ));
        }
        entries.sort_unstable_by_key(|entry| entry.segment_version);
    }
    Ok(groups.into_iter().collect())
}

fn validate_segment_data(
    data: &ClusterSegmentData,
    entry: &SegmentEntry,
    header: &IndexHeader,
    reference_centroid: Option<&[f32]>,
) -> Result<(), RabitqError> {
    if data.cluster_id != entry.cluster_id || data.version != entry.segment_version {
        return Err(RabitqError::InvalidPersistence(
            "source segment payload does not match its entry",
        ));
    }
    if data.padded_dim != header.padded_dim || data.ex_bits != header.ex_bits {
        return Err(RabitqError::InvalidPersistence(
            "source segment dimensions do not match index header",
        ));
    }
    if data.ids.len() != entry.num_vectors as usize
        || data.centroid.len() != header.padded_dim
        || data.centroid.iter().any(|value| !value.is_finite())
    {
        return Err(RabitqError::InvalidPersistence(
            "source segment metadata or centroid is inconsistent",
        ));
    }
    if reference_centroid.is_some_and(|centroid| {
        centroid.len() != data.centroid.len()
            || centroid
                .iter()
                .zip(&data.centroid)
                .any(|(left, right)| left.to_bits() != right.to_bits())
    }) {
        return Err(RabitqError::InvalidPersistence(
            "source cluster segments have inconsistent centroids",
        ));
    }

    let batches = data.ids.len().div_ceil(32);
    let expected_batch_bytes = ClusterData::batch_stride(header.padded_dim)
        .checked_mul(batches)
        .ok_or(RabitqError::InvalidPersistence(
            "source segment layout size overflows",
        ))?;
    let expected_ex_bytes = header
        .padded_dim
        .checked_mul(header.ex_bits)
        .ok_or(RabitqError::InvalidPersistence(
            "source extended-code size overflows",
        ))?
        .div_ceil(8);
    if data.batch_data.len() != expected_batch_bytes
        || data.ex_codes_packed.len() != data.ids.len()
        || data
            .ex_codes_packed
            .iter()
            .any(|code| code.len() != expected_ex_bytes)
        || data.f_add_ex.len() != data.ids.len()
        || data.f_rescale_ex.len() != data.ids.len()
        || data.delta.len() != data.ids.len()
        || data.vl.len() != data.ids.len()
    {
        return Err(RabitqError::InvalidPersistence(
            "source segment encoded arrays are inconsistent",
        ));
    }
    Ok(())
}

fn known_coverage_union(source_segments: &[SegmentEntry]) -> Vec<String> {
    if source_segments
        .iter()
        .any(|segment| segment.data_files.is_empty())
    {
        return Vec::new();
    }
    source_segments
        .iter()
        .flat_map(|segment| segment.data_files.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Repack every encoded segment of one shard into a single pack object.
///
/// The centroid/codebook layout is unchanged: segments are read (individual
/// objects or existing pack refs), re-serialized and concatenated into one new
/// pack. Catalog entries point at `<pack>#<offset>:<len>` ranges, so a shard
/// with many split-created segments collapses back to one data object without
/// retraining. The caller publishes the returned entries through the repack
/// layout mode; old objects become garbage only after that commit.
pub async fn repack_encoded_shard(
    source: &IndexStore,
    output: &IndexStore,
    header: &IndexHeader,
    segments: &[SegmentEntry],
) -> Result<(Vec<SegmentEntry>, u64), String> {
    use crate::rabitq::segment::{
        pack_filename, pack_segment_ref, read_segment_full, serialize_segment_auto,
    };
    const CONTEXT: &str = "repack_encoded_shard";
    if segments.is_empty() {
        return Err(format!("{CONTEXT}: no segments to repack"));
    }
    let pack_name = pack_filename();
    let mut bytes = Vec::new();
    let mut out = Vec::with_capacity(segments.len());
    for segment in segments {
        let data = read_segment_full(source, &segment.segment_filename)
            .await
            .map_err(|error| {
                format!("{CONTEXT}: read {}: {error}", segment.segment_filename)
            })?;
        if data.cluster_id != segment.cluster_id
            || data.ids.len() != segment.num_vectors as usize
        {
            return Err(format!(
                "{CONTEXT}: segment {} does not match its catalog entry",
                segment.segment_filename
            ));
        }
        let serialized = serialize_segment_auto(&data, 0);
        let offset = bytes.len() as u64;
        let len = serialized.len() as u64;
        bytes.extend_from_slice(&serialized);
        out.push(SegmentEntry {
            cluster_id: segment.cluster_id,
            segment_version: 0,
            segment_filename: pack_segment_ref(&pack_name, offset, len),
            num_vectors: data.ids.len() as u32,
            file_size: len,
            data_files: segment.data_files.clone(),
            birth_version: segment.birth_version,
        });
    }
    let total = bytes.len() as u64;
    output
        .store
        .put(&output.full_path(&pack_name), bytes.into())
        .await
        .map_err(|error| format!("{CONTEXT}: write pack: {error}"))?;
    if crate::cache_config::config().index_ssd_bytes() > 0 {
        // The pack is large; warm it lazily on the first query instead of
        // copying every byte into the SSD cache now.
        let _ = header;
    }
    Ok((out, total))
}

/// Compact one cluster's segments into an in-memory `ClusterSegmentData`
/// (mutation applied) without writing an object. Used by the generation-bump
/// repack path, which concatenates all cluster payloads into one pack.
pub async fn compact_cluster_data(
    source: &IndexStore,
    header: &IndexHeader,
    cluster_id: u32,
    selected: &[SegmentEntry],
    mutation: &MutationState,
    cut_revision: u64,
) -> Result<(ClusterSegmentData, Vec<String>, u64, usize, usize), EncodedCompactionError>
{
    if selected.is_empty() || cut_revision == 0 {
        return Err(RabitqError::InvalidPersistence(
            "encoded cluster rewrite requires a nonempty cluster and a nonzero cut revision",
        )
        .into());
    }
    validate_run_header(header)?;
    let mut anchors = 0usize;
    let mut bytes_before = 0u64;
    let mut physical_before = 0usize;
    for entry in selected {
        if entry.cluster_id != cluster_id {
            return Err(RabitqError::InvalidPersistence(
                "encoded cluster rewrite selection spans multiple clusters",
            )
            .into());
        }
        if entry.segment_version == 0 {
            anchors += 1;
        }
        if entry.birth_version == 0 || entry.birth_version > cut_revision {
            return Err(RabitqError::InvalidPersistence(
                "encoded cluster segment birth is unknown or newer than the cut",
            )
            .into());
        }
        bytes_before = bytes_before.checked_add(entry.file_size).ok_or(
            RabitqError::InvalidPersistence("encoded cluster byte total overflows"),
        )?;
        physical_before = physical_before
            .checked_add(entry.num_vectors as usize)
            .ok_or(RabitqError::InvalidPersistence(
                "encoded cluster row total overflows",
            ))?;
    }
    if anchors != 1 {
        return Err(RabitqError::InvalidPersistence(
            "encoded cluster rewrite requires exactly one v0 anchor",
        )
        .into());
    }
    let mut ordered: Vec<_> = selected.iter().collect();
    ordered.sort_unstable_by_key(|entry| entry.segment_version);
    let filenames: Vec<String> = ordered
        .iter()
        .map(|entry| entry.segment_filename.clone())
        .collect();
    let mut bulk = read_segments_bulk(source, &filenames)
        .await?
        .into_iter()
        .zip(filenames.iter().cloned())
        .map(|(data, filename)| (filename, data))
        .collect::<std::collections::HashMap<_, _>>();
    let mut segment_data = Vec::with_capacity(ordered.len());
    let mut reference_centroid: Option<Vec<f32>> = None;
    for entry in ordered {
        let mut data = bulk.remove(&entry.segment_filename).ok_or(
            RabitqError::InvalidPersistence("encoded cluster source segment missing"),
        )?;
        validate_segment_data(&data, entry, header, reference_centroid.as_deref())?;
        if reference_centroid.is_none() {
            reference_centroid = Some(data.centroid.clone());
        }
        data.birth_version = entry.birth_version;
        segment_data.push(data);
    }
    let source_cluster = ClusterData::merge_segments_sequential(segment_data)?;
    let coverage = known_coverage_union(selected);
    let mut compacted = ClusterData::new(
        source_cluster.centroid.clone(),
        header.padded_dim,
        header.ex_bits,
    );
    let mut live_keys = HashSet::<IndexKey>::new();
    for row in 0..source_cluster.num_vectors {
        let key = source_cluster.ids.key(row);
        let birth = source_cluster.ids_birth[row];
        if !mutation.is_valid(&key, birth) {
            continue;
        }
        if !live_keys.insert(key.clone()) {
            return Err(EncodedCompactionError::AmbiguousLiveKey);
        }
        let quantized = source_cluster.reconstruct_packed_vector(row);
        compacted.append_packed_for_build(
            key,
            &quantized.binary_code_packed,
            &quantized.ex_code_packed,
            QuantizedParams {
                f_add: quantized.f_add,
                f_rescale: quantized.f_rescale,
                f_error: quantized.f_error,
                delta: quantized.delta,
                vl: quantized.vl,
                f_add_ex: quantized.f_add_ex,
                f_rescale_ex: quantized.f_rescale_ex,
            },
        );
    }
    compacted.flush_build_pending();
    let live_after = compacted.num_vectors;
    let data = ClusterSegmentData::from_cluster_data(
        cluster_id,
        0,
        compacted.centroid,
        header.padded_dim,
        header.ex_bits,
        compacted.ids.into_owned(),
        compacted.batch_data,
        compacted.ex_codes_packed,
        compacted.f_add_ex.into_owned(),
        compacted.f_rescale_ex.into_owned(),
        compacted.delta.into_owned(),
        compacted.vl.into_owned(),
    );
    Ok((data, coverage, bytes_before, physical_before, live_after))
}

/// Generation-bump repack: compact every cluster (apply mutation) and
/// concatenate the resulting v0 payloads into one pack object. The caller
/// publishes the entries through the rebuild commit path, which starts a new
/// generation so vector GC can reclaim the old generation.
pub async fn repack_compacted_shard(
    source: &IndexStore,
    output: &IndexStore,
    header: &IndexHeader,
    segments: &[SegmentEntry],
    mutation: &MutationState,
    cut_revision: u64,
) -> Result<(Vec<SegmentEntry>, u64), EncodedCompactionError> {
    use crate::rabitq::segment::{
        pack_filename, pack_segment_ref, serialize_segment_auto,
    };
    if segments.is_empty() {
        return Err(RabitqError::InvalidPersistence("no segments to repack").into());
    }
    let mut by_cluster: std::collections::BTreeMap<u32, Vec<SegmentEntry>> =
        std::collections::BTreeMap::new();
    for segment in segments {
        by_cluster
            .entry(segment.cluster_id)
            .or_default()
            .push(segment.clone());
    }
    let pack_name = pack_filename();
    let mut bytes = Vec::new();
    let mut entries = Vec::with_capacity(by_cluster.len());
    for (cluster_id, cluster_segments) in by_cluster {
        let (data, coverage, _bytes_before, _physical_before, live_after) =
            compact_cluster_data(
                source,
                header,
                cluster_id,
                &cluster_segments,
                mutation,
                cut_revision,
            )
            .await?;
        let serialized = serialize_segment_auto(&data, 0);
        let offset = bytes.len() as u64;
        let len = serialized.len() as u64;
        bytes.extend_from_slice(&serialized);
        entries.push(SegmentEntry {
            cluster_id,
            segment_version: 0,
            segment_filename: pack_segment_ref(&pack_name, offset, len),
            num_vectors: live_after as u32,
            file_size: len,
            data_files: coverage,
            birth_version: 0,
        });
    }
    let total = bytes.len() as u64;
    if crate::cache_config::config().index_ssd_bytes() > 0 {
        crate::rabitq::segment::warm_segment_bytes(
            &output.full_path(&pack_name).to_string(),
            &bytes,
        );
    }
    output
        .store
        .put(&output.full_path(&pack_name), bytes.into())
        .await
        .map_err(|error| RabitqError::Io(error.to_string()))?;
    Ok((entries, total))
}

#[cfg(test)]
mod encoded_size_tests {
    use super::encoded_run_segment_bytes;
    use crate::rabitq::fastscan::BatchData;
    use crate::rabitq::ivf::cluster::ExCodeStore;
    use crate::rabitq::key::IndexKey;
    use crate::rabitq::segment::{
        ClusterSegmentData, IndexHeader, serialize_segment_auto,
    };
    use crate::{Metric, RotatorType};

    fn header(padded_dim: usize, ex_bits: usize) -> IndexHeader {
        IndexHeader {
            dim: padded_dim,
            padded_dim,
            metric: Metric::L2,
            rotator_type: RotatorType::FhtKacRotator,
            rotator_data: vec![0u8; 32],
            ex_bits,
            total_bits: ex_bits + 1,
            key_kind: 1,
            selector_path: None,
        }
    }

    fn segment(
        padded_dim: usize,
        ex_bits: usize,
        key_lens: &[usize],
    ) -> ClusterSegmentData {
        let ids: Vec<IndexKey> = key_lens
            .iter()
            .map(|len| IndexKey::from(vec![b'k'; *len]))
            .collect();
        let batch_bytes =
            BatchData::batch_stride(padded_dim) * key_lens.len().div_ceil(32);
        let stride = crate::rabitq::segment::ex_payload_len(padded_dim, ex_bits);
        let mut ex_codes_packed = ExCodeStore::default();
        for _ in key_lens {
            ex_codes_packed.push(&vec![0u8; stride]);
        }
        ClusterSegmentData {
            cluster_id: 3,
            version: 0,
            birth_version: 1,
            centroid: vec![0.0; padded_dim],
            padded_dim,
            ex_bits,
            ids,
            mapped_ids: None,
            mapped_scalars: None,
            batch_data: vec![0u8; batch_bytes],
            mapped_batch: None,
            ex_codes_packed,
            ex_base: 0,
            ex_stride: 0,
            ex_payload: 0,
            ex_split_key: None,
            ex_len_prefix: false,
            f_add_ex: vec![0.0; key_lens.len()],
            f_rescale_ex: vec![0.0; key_lens.len()],
            delta: vec![0.0; key_lens.len()],
            vl: vec![0.0; key_lens.len()],
        }
    }

    #[test]
    fn predicted_encoded_run_size_matches_the_serializer() {
        for (padded_dim, ex_bits) in [(64usize, 0usize), (128, 0), (128, 6)] {
            for key_lens in [vec![4usize], vec![4, 8, 8, 16], vec![4; 33]] {
                let data = segment(padded_dim, ex_bits, &key_lens);
                let serialized = serialize_segment_auto(&data, 0);
                let key_bytes: u64 = key_lens.iter().map(|len| *len as u64).sum();
                let predicted = encoded_run_segment_bytes(
                    &header(padded_dim, ex_bits),
                    key_lens.len(),
                    key_bytes,
                )
                .unwrap();
                assert_eq!(
                    predicted,
                    serialized.len() as u64,
                    "padded_dim={padded_dim} ex_bits={ex_bits} rows={}",
                    key_lens.len()
                );
            }
        }
    }
}
