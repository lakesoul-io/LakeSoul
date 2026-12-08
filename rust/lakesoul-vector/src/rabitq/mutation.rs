//! Compact delete/upsert mutation records keyed by the opaque [`IndexKey`].
//!
//! A delta stores a sorted set of keys plus one global revision; a checkpoint
//! stores the merged `(key, revision)` table and bounds the parent chain
//! length.  Mutation objects contain no cluster/lane information, so a
//! durable delete never has to read or rewrite index segments.

use std::collections::{BTreeMap, HashSet};
use std::io::{Cursor, Read, Write};

use crc32fast::Hasher;
use object_store::ObjectStoreExt;

use crate::rabitq::RabitqError;
use crate::rabitq::key::IndexKey;
use crate::rabitq::segment::IndexStore;

/// Directory under the index prefix that holds mutation sidecars.
pub const MUTATIONS_PREFIX: &str = "_mutations";

const DELTA_MAGIC: [u8; 4] = *b"LSMD";
const CHECKPOINT_MAGIC: [u8; 4] = *b"LSMC";
const MUTATION_VERSION: u32 = 1;

/// One batch of deleted/upserted keys. `parent` links to an older mutable
/// record, forming an immutable chain.
#[derive(Debug, Clone)]
pub struct MutationBatch {
    pub revision: u64,
    pub parent: Option<String>,
    pub keys: Vec<IndexKey>,
}

impl MutationBatch {
    pub fn new(revision: u64, parent: Option<String>, mut keys: Vec<IndexKey>) -> Self {
        keys.sort_unstable();
        keys.dedup();
        Self {
            revision,
            parent,
            keys,
        }
    }
}

/// Merged mutation checkpoint: the newest revision of every mutated key.
#[derive(Debug, Clone)]
pub struct MutationCheckpoint {
    pub revision: u64,
    pub entries: Vec<(IndexKey, u64)>,
}

impl MutationCheckpoint {
    pub fn new(revision: u64, mut entries: Vec<(IndexKey, u64)>) -> Self {
        // Highest revision first within each key, then keep the first entry.
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
        entries.dedup_by(|a, b| a.0 == b.0);
        Self { revision, entries }
    }
}

/// Loaded mutation state: sorted `(key, latest revision)` entries.
#[derive(Debug, Clone, Default)]
pub struct MutationState {
    entries: Vec<(IndexKey, u64)>,
    revision: u64,
    records: u32,
}

impl MutationState {
    /// Create a state from possibly unsorted entries; duplicate keys keep the
    /// maximum revision.
    pub fn new(revision: u64, records: u32, mut entries: Vec<(IndexKey, u64)>) -> Self {
        // Highest revision first within each key, then keep the first entry.
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
        entries.dedup_by(|a, b| a.0 == b.0);
        Self {
            entries,
            revision,
            records,
        }
    }

    /// Revision the state was published at.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Number of mutation objects in the loaded chain.
    pub fn records(&self) -> u32 {
        self.records
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of distinct mutated keys.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Latest delete/upsert revision of `key`, if any.
    pub fn latest_revision(&self, key: &IndexKey) -> Option<u64> {
        self.entries
            .binary_search_by(|(entry_key, _)| entry_key.cmp(key))
            .ok()
            .map(|index| self.entries[index].1)
    }

    /// A physical record is live when it was born at or after the key's most
    /// recent mutation revision.
    pub fn is_valid(&self, key: &IndexKey, birth_revision: u64) -> bool {
        self.latest_revision(key)
            .is_none_or(|revision| birth_revision >= revision)
    }

    pub fn entries(&self) -> &[(IndexKey, u64)] {
        &self.entries
    }

    /// Merge a delta into this state, replacing older revisions per key.
    pub fn apply_delta(&mut self, revision: u64, keys: &[IndexKey]) {
        self.revision = self.revision.max(revision);
        if keys.is_empty() {
            return;
        }
        // Published deltas are sorted and distinct, but callers of this public
        // method may supply arbitrary keys. Normalize only that fallback.
        let mut normalized;
        let keys = if keys.windows(2).all(|pair| pair[0] < pair[1]) {
            keys
        } else {
            normalized = keys.to_vec();
            normalized.sort_unstable();
            normalized.dedup();
            &normalized
        };
        let mut merged = Vec::with_capacity(self.entries.len() + keys.len());
        let mut existing = std::mem::take(&mut self.entries).into_iter().peekable();
        for key in keys {
            while existing.peek().is_some_and(|(old, _)| old < key) {
                merged.push(existing.next().expect("peeked entry"));
            }
            if existing.peek().is_some_and(|(old, _)| old == key) {
                // Match the original update semantics, even if the supplied
                // revision is older than this key's previous revision.
                let (old, _) = existing.next().expect("peeked entry");
                merged.push((old, revision));
            } else {
                merged.push((key.clone(), revision));
            }
        }
        merged.extend(existing);
        self.entries = merged;
    }
}

/// Relative object key for one mutation delta.
pub fn delta_filename(generation: u64, txid: &str) -> String {
    format!("{MUTATIONS_PREFIX}/g{generation:08}/{txid}.delta")
}

/// Relative object key for one mutation checkpoint.
pub fn checkpoint_filename(generation: u64, txid: &str) -> String {
    format!("{MUTATIONS_PREFIX}/g{generation:08}/{txid}.checkpoint")
}

/// Serialize and write an immutable delta.
pub async fn write_delta(
    istore: &IndexStore,
    key: &str,
    batch: &MutationBatch,
) -> Result<(), RabitqError> {
    let mut body = Vec::new();
    body.write_all(&DELTA_MAGIC)?;
    body.write_all(&MUTATION_VERSION.to_le_bytes())?;
    body.write_all(&batch.revision.to_le_bytes())?;
    let parent = batch.parent.as_deref().unwrap_or("");
    body.write_all(&(parent.len() as u32).to_le_bytes())?;
    body.write_all(parent.as_bytes())?;
    body.write_all(&(batch.keys.len() as u64).to_le_bytes())?;
    for key in &batch.keys {
        write_key(&mut body, key)?;
    }
    let crc = checksum(&body);
    body.write_all(&crc.to_le_bytes())?;
    istore
        .store
        .put(&istore.full_path(key), body.into())
        .await
        .map_err(RabitqError::from)?;
    Ok(())
}

/// Serialize and write a merged mutation checkpoint.
pub async fn write_checkpoint(
    istore: &IndexStore,
    key: &str,
    checkpoint: &MutationCheckpoint,
) -> Result<(), RabitqError> {
    let mut body = Vec::new();
    body.write_all(&CHECKPOINT_MAGIC)?;
    body.write_all(&MUTATION_VERSION.to_le_bytes())?;
    body.write_all(&checkpoint.revision.to_le_bytes())?;
    body.write_all(&(checkpoint.entries.len() as u64).to_le_bytes())?;
    for (key, revision) in &checkpoint.entries {
        write_key(&mut body, key)?;
        write_varint(&mut body, *revision);
    }
    let crc = checksum(&body);
    body.write_all(&crc.to_le_bytes())?;
    istore
        .store
        .put(&istore.full_path(key), body.into())
        .await
        .map_err(RabitqError::from)?;
    Ok(())
}

/// Read and verify one mutation record.
async fn read_record<const EAGER_QUERY: bool>(
    istore: &IndexStore,
    key: &str,
) -> Result<MutationRecord, RabitqError> {
    let bytes = istore
        .store
        .get(&istore.full_path(key))
        .await
        .map_err(RabitqError::from)?
        .bytes()
        .await
        .map_err(|error| RabitqError::Io(error.to_string()))?;
    if bytes.len() < 8 {
        return Err(RabitqError::InvalidPersistence("mutation record too short"));
    }
    let payload = &bytes[..bytes.len() - 4];
    let stored = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
    if checksum(payload) != stored {
        return Err(RabitqError::InvalidPersistence(
            "mutation checksum mismatch",
        ));
    }
    let mut reader = Cursor::new(payload);
    let mut magic = [0u8; 4];
    reader.read_exact(&mut magic)?;
    let version = read_u32(&mut reader)?;
    if version != MUTATION_VERSION {
        return Err(RabitqError::InvalidPersistence(
            "unsupported mutation version",
        ));
    }
    match magic {
        DELTA_MAGIC => decode_delta::<EAGER_QUERY>(&mut reader),
        CHECKPOINT_MAGIC => decode_checkpoint::<EAGER_QUERY>(&mut reader),
        _ => Err(RabitqError::InvalidPersistence(
            "unknown mutation record magic",
        )),
    }
}

#[derive(Debug, Clone)]
enum MutationRecord {
    Delta(MutationBatch),
    Checkpoint(MutationCheckpoint),
}

fn decode_delta<const EAGER_QUERY: bool>(
    reader: &mut Cursor<&[u8]>,
) -> Result<MutationRecord, RabitqError> {
    let revision = read_u64(reader)?;
    let parent_len = read_u32(reader)? as usize;
    let mut parent = vec![0u8; parent_len];
    reader.read_exact(&mut parent)?;
    let parent =
        if parent.is_empty() {
            None
        } else {
            Some(String::from_utf8(parent).map_err(|_| {
                RabitqError::InvalidPersistence("invalid mutation parent")
            })?)
        };
    let count = usize::try_from(read_u64(reader)?)
        .map_err(|_| RabitqError::InvalidPersistence("mutation key count too large"))?;
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        keys.push(read_key::<EAGER_QUERY>(reader)?);
    }
    Ok(MutationRecord::Delta(MutationBatch {
        revision,
        parent,
        keys,
    }))
}

fn decode_checkpoint<const EAGER_QUERY: bool>(
    reader: &mut Cursor<&[u8]>,
) -> Result<MutationRecord, RabitqError> {
    let revision = read_u64(reader)?;
    let count = usize::try_from(read_u64(reader)?).map_err(|_| {
        RabitqError::InvalidPersistence("checkpoint entry count too large")
    })?;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let key = read_key::<EAGER_QUERY>(reader)?;
        let revision = read_varint(reader)?;
        entries.push((key, revision));
    }
    Ok(MutationRecord::Checkpoint(MutationCheckpoint {
        revision,
        entries,
    }))
}

/// Load and merge a mutation chain. `records` bounds the chain length, and
/// `revision` is the catalog revision of the resolved view.
pub async fn load_state(
    istore: &IndexStore,
    head: Option<&str>,
    records: u32,
    revision: u64,
) -> Result<MutationState, RabitqError> {
    load_state_impl::<false>(istore, head, records, revision).await
}

/// Load mutation state for an eager vector query. Sorted records merge by
/// key, with equal keys resolved by position in the published chain.
/// Legacy records with unsorted or repeated keys use the reference merge.
pub async fn load_state_for_eager_search(
    istore: &IndexStore,
    head: &str,
    records: u32,
    revision: u64,
) -> Result<MutationState, RabitqError> {
    load_state_impl::<true>(istore, Some(head), records, revision).await
}

async fn load_state_impl<const EAGER_QUERY: bool>(
    istore: &IndexStore,
    head: Option<&str>,
    records: u32,
    revision: u64,
) -> Result<MutationState, RabitqError> {
    let Some(head) = head else {
        return Ok(MutationState {
            entries: Vec::new(),
            revision,
            records: 0,
        });
    };
    let mut chain = Vec::new();
    let mut cursor = Some(head.to_string());
    let mut seen = HashSet::new();
    while let Some(key) = cursor {
        if !seen.insert(key.clone()) {
            return Err(RabitqError::InvalidPersistence("mutation chain cycle"));
        }
        let record = read_record::<EAGER_QUERY>(istore, &key).await?;
        cursor = match &record {
            MutationRecord::Delta(batch) => batch.parent.clone(),
            MutationRecord::Checkpoint(_) => None,
        };
        chain.push(record);
        if chain.len() > records as usize + 1 || chain.len() > 4096 {
            return Err(RabitqError::InvalidPersistence(
                "mutation chain is too long",
            ));
        }
    }
    let entries = if EAGER_QUERY {
        merge_ordered_records(chain)
    } else {
        merge_tree(chain)
    };
    Ok(MutationState {
        entries,
        revision,
        records,
    })
}

/// Object keys referenced by the current mutation chain, for GC retention.
pub async fn chain_keys(
    istore: &IndexStore,
    head: Option<&str>,
) -> Result<Vec<String>, RabitqError> {
    let mut keys = Vec::new();
    let mut cursor = head.map(str::to_string);
    let mut seen = HashSet::new();
    while let Some(key) = cursor {
        if !seen.insert(key.clone()) {
            return Err(RabitqError::InvalidPersistence("mutation chain cycle"));
        }
        let record = read_record::<false>(istore, &key).await?;
        cursor = match &record {
            MutationRecord::Delta(batch) => batch.parent.clone(),
            MutationRecord::Checkpoint(_) => None,
        };
        keys.push(key);
        if keys.len() > 4096 {
            return Err(RabitqError::InvalidPersistence(
                "mutation chain is too long",
            ));
        }
    }
    Ok(keys)
}

fn checksum(body: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(body);
    hasher.finalize()
}

fn write_key(out: &mut Vec<u8>, key: &IndexKey) -> Result<(), RabitqError> {
    let bytes = key.as_bytes();
    let len = u32::try_from(bytes.len())
        .map_err(|_| RabitqError::InvalidPersistence("mutation key too large"))?;
    out.write_all(&len.to_le_bytes())?;
    out.write_all(bytes)?;
    Ok(())
}

fn read_key<const EAGER_QUERY: bool>(
    reader: &mut Cursor<&[u8]>,
) -> Result<IndexKey, RabitqError> {
    let len = read_u32(reader)? as usize;
    if EAGER_QUERY {
        Ok(take_index_key(reader, len)?)
    } else {
        let mut bytes = vec![0u8; len];
        reader.read_exact(&mut bytes)?;
        Ok(IndexKey::new(bytes))
    }
}

fn read_u32(reader: &mut Cursor<&[u8]>) -> Result<u32, RabitqError> {
    let mut bytes = [0u8; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn read_u64(reader: &mut Cursor<&[u8]>) -> Result<u64, RabitqError> {
    let mut bytes = [0u8; 8];
    reader.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(reader: &mut Cursor<&[u8]>) -> Result<u64, RabitqError> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let mut byte = [0u8; 1];
        reader.read_exact(&mut byte)?;
        value |= ((byte[0] & 0x7f) as u64) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(RabitqError::InvalidPersistence("varint overflow"))
}

fn take_index_key(reader: &mut Cursor<&[u8]>, len: usize) -> std::io::Result<IndexKey> {
    let underflow = || {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "failed to fill whole buffer",
        )
    };
    let start = usize::try_from(reader.position()).map_err(|_| underflow())?;
    let end = start.checked_add(len).ok_or_else(underflow)?;
    let bytes = reader.get_ref().get(start..end).ok_or_else(underflow)?;
    let key = IndexKey::new(bytes);
    reader.set_position(end as u64);
    Ok(key)
}

fn merge_tree(chain: Vec<MutationRecord>) -> Vec<(IndexKey, u64)> {
    let mut merged: BTreeMap<IndexKey, u64> = BTreeMap::new();
    for record in chain.into_iter().rev() {
        match record {
            MutationRecord::Delta(batch) => {
                for key in batch.keys {
                    merged.insert(key, batch.revision);
                }
            }
            MutationRecord::Checkpoint(checkpoint) => {
                for (key, revision) in checkpoint.entries {
                    merged.insert(key, revision);
                }
            }
        }
    }
    merged.into_iter().collect()
}

// Merge the sorted keys in each record. The chain runs from newest to oldest,
// so the first occurrence of a key owns its revision.
fn merge_ordered_records(chain: Vec<MutationRecord>) -> Vec<(IndexKey, u64)> {
    if !chain.iter().all(MutationRecord::has_ordered_keys) {
        return merge_tree(chain);
    }
    let mut iterators = chain
        .into_iter()
        .map(MutationIterator::from)
        .collect::<Vec<_>>();
    if iterators.len() == 1 {
        return match iterators.pop().unwrap() {
            MutationIterator::Delta { keys, revision } => {
                keys.map(|key| (key, revision)).collect()
            }
            MutationIterator::Checkpoint(entries) => entries.collect(),
        };
    }
    let mut heads = std::collections::BinaryHeap::with_capacity(iterators.len());
    for (rank, entries) in iterators.iter_mut().enumerate() {
        if let Some(entry) = entries.next() {
            heads.push(OrderedEntry { entry, rank });
        }
    }
    let mut merged: Vec<(IndexKey, u64)> = Vec::new();
    while let Some(mut head) = heads.peek_mut() {
        let rank = head.rank;
        let selected = match iterators[rank].next() {
            Some(entry) => std::mem::replace(&mut *head, OrderedEntry { entry, rank }),
            None => std::collections::binary_heap::PeekMut::pop(head),
        };
        if merged
            .last()
            .is_none_or(|entry| entry.0 != selected.entry.0)
        {
            merged.push(selected.entry);
        }
    }
    merged
}

impl MutationRecord {
    fn has_ordered_keys(&self) -> bool {
        match self {
            Self::Delta(delta) => delta.keys.windows(2).all(|items| items[0] < items[1]),
            Self::Checkpoint(checkpoint) => checkpoint
                .entries
                .windows(2)
                .all(|items| items[0].0 < items[1].0),
        }
    }
}

struct OrderedEntry {
    entry: (IndexKey, u64),
    // Smaller rank denotes a record closer to the published head.
    rank: usize,
}

impl Ord for OrderedEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .entry
            .0
            .cmp(&self.entry.0)
            .then_with(|| other.rank.cmp(&self.rank))
    }
}

impl PartialOrd for OrderedEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for OrderedEntry {
    fn eq(&self, other: &Self) -> bool {
        self.rank == other.rank && self.entry.0 == other.entry.0
    }
}

impl Eq for OrderedEntry {}

enum MutationIterator {
    Delta {
        keys: std::vec::IntoIter<IndexKey>,
        revision: u64,
    },
    Checkpoint(std::vec::IntoIter<(IndexKey, u64)>),
}

impl From<MutationRecord> for MutationIterator {
    fn from(record: MutationRecord) -> Self {
        match record {
            MutationRecord::Delta(delta) => Self::Delta {
                keys: delta.keys.into_iter(),
                revision: delta.revision,
            },
            MutationRecord::Checkpoint(checkpoint) => {
                Self::Checkpoint(checkpoint.entries.into_iter())
            }
        }
    }
}

impl Iterator for MutationIterator {
    type Item = (IndexKey, u64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Delta { keys, revision } => keys.next().map(|key| (key, *revision)),
            Self::Checkpoint(entries) => entries.next(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    fn key(value: u64) -> IndexKey {
        IndexKey::new(value.to_le_bytes())
    }

    #[tokio::test]
    async fn delta_and_checkpoint_roundtrip() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(store, "idx".to_string());
        let batch = MutationBatch::new(7, None, vec![key(42), key(0), key(42)]);
        let delta_key = delta_filename(1, "delta");
        write_delta(&istore, &delta_key, &batch).await.unwrap();
        let state = load_state(&istore, Some(&delta_key), 1, 7).await.unwrap();
        assert_eq!(state.latest_revision(&key(42)), Some(7));
        assert_eq!(state.entries().len(), 2);

        let checkpoint = MutationCheckpoint::new(9, vec![(key(0), 3), (key(42), 9)]);
        let checkpoint_key = checkpoint_filename(1, "checkpoint");
        write_checkpoint(&istore, &checkpoint_key, &checkpoint)
            .await
            .unwrap();
        let state = load_state(&istore, Some(&checkpoint_key), 1, 9)
            .await
            .unwrap();
        assert_eq!(state.entries(), checkpoint.entries.as_slice());
    }

    #[tokio::test]
    async fn mutation_chain_keeps_latest_revision() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(store, "idx".to_string());
        let first_key = delta_filename(1, "first");
        write_delta(
            &istore,
            &first_key,
            &MutationBatch::new(1, None, vec![key(7)]),
        )
        .await
        .unwrap();
        let second_key = delta_filename(1, "second");
        write_delta(
            &istore,
            &second_key,
            &MutationBatch::new(2, Some(first_key), vec![key(7), key(8)]),
        )
        .await
        .unwrap();
        let state = load_state(&istore, Some(&second_key), 2, 2).await.unwrap();
        assert_eq!(state.latest_revision(&key(7)), Some(2));
        assert_eq!(state.latest_revision(&key(8)), Some(2));
        assert!(!state.is_valid(&key(7), 1));
        assert!(state.is_valid(&key(7), 2));
    }

    #[tokio::test]
    async fn eager_merge_preserves_chain_precedence_and_legacy_order() {
        let store = Arc::new(InMemory::new());
        let istore = IndexStore::new(store, "eager".into());
        let shared = key(2);
        let long = IndexKey::new([4; 40]);
        let empty = IndexKey::new([]);
        for legacy in [false, true] {
            let mut entries =
                vec![(empty.clone(), 9), (shared.clone(), 12), (long.clone(), 10)];
            if legacy {
                entries.reverse();
                entries.push((long.clone(), 6));
            }
            write_checkpoint(
                &istore,
                "checkpoint",
                &MutationCheckpoint {
                    revision: 12,
                    entries,
                },
            )
            .await
            .unwrap();
            let parent = Some("checkpoint".into());
            let delta = if legacy {
                MutationBatch {
                    revision: 5,
                    parent,
                    keys: vec![shared.clone(), empty.clone(), shared.clone()],
                }
            } else {
                MutationBatch::new(5, parent, vec![shared.clone(), empty.clone()])
            };
            write_delta(&istore, "delta", &delta).await.unwrap();
            write_delta(
                &istore,
                "head",
                &MutationBatch::new(14, Some("delta".into()), Vec::new()),
            )
            .await
            .unwrap();
            for (head, records) in [("checkpoint", 1), ("delta", 2), ("head", 3)] {
                let reference =
                    load_state(&istore, Some(head), records, 14).await.unwrap();
                let state = load_state_for_eager_search(&istore, head, records, 14)
                    .await
                    .unwrap();
                assert_eq!(state.entries(), reference.entries());
                assert_eq!(state.revision(), reference.revision());
                assert_eq!(state.records(), reference.records());
                assert_eq!(
                    state.latest_revision(&long),
                    Some(if legacy { 6 } else { 10 })
                );
                if records > 1 {
                    assert_eq!(state.latest_revision(&shared), Some(5));
                    assert!(!state.is_valid(&shared, 4));
                    assert!(state.is_valid(&shared, 5));
                }
            }
        }
    }

    #[tokio::test]
    async fn eager_loader_preserves_mutation_chain_errors() {
        let store = Arc::new(InMemory::new());
        let istore = IndexStore::new(store, "eager-errors".into());
        write_delta(
            &istore,
            "cycle",
            &MutationBatch::new(3, Some("cycle".into()), Vec::new()),
        )
        .await
        .unwrap();
        write_delta(&istore, "base", &MutationBatch::new(1, None, Vec::new()))
            .await
            .unwrap();
        write_delta(
            &istore,
            "head",
            &MutationBatch::new(2, Some("base".into()), Vec::new()),
        )
        .await
        .unwrap();
        let mut payload = Vec::new();
        payload.extend_from_slice(&DELTA_MAGIC);
        payload.extend_from_slice(&MUTATION_VERSION.to_le_bytes());
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&0u32.to_le_bytes());
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&40u32.to_le_bytes());
        payload.push(0x42);
        let crc = checksum(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        istore
            .store
            .put(&istore.full_path("short-key"), payload.clone().into())
            .await
            .unwrap();
        payload[0] ^= 1;
        istore
            .store
            .put(&istore.full_path("bad-crc"), payload.into())
            .await
            .unwrap();
        for (head, records, message) in [
            ("cycle", 1, "mutation chain cycle"),
            ("head", 0, "mutation chain is too long"),
            ("short-key", 1, "failed to fill whole buffer"),
            ("bad-crc", 1, "mutation checksum mismatch"),
        ] {
            let reference = load_state(&istore, Some(head), records, 3)
                .await
                .unwrap_err();
            let result = load_state_for_eager_search(&istore, head, records, 3)
                .await
                .unwrap_err();
            assert_eq!(
                std::mem::discriminant(&reference),
                std::mem::discriminant(&result)
            );
            assert_eq!(reference.to_string(), result.to_string());
            assert!(result.to_string().contains(message));
        }
    }

    #[test]
    fn apply_delta_matches_per_key_updates_for_unsorted_duplicates_and_revisions() {
        let initial = vec![(key(2), 12), (key(6), 4), (key(9), 19)];
        let mut actual = MutationState::new(19, 7, initial.clone());
        let mut expected: BTreeMap<IndexKey, u64> = initial.into_iter().collect();
        let mut expected_revision = 19;
        for (revision, keys) in [
            (3, vec![key(9), key(1), key(9), key(6), key(3)]),
            (22, vec![key(0), key(2), key(8), key(10)]),
            (1, vec![key(3), key(3)]),
            (30, vec![]),
        ] {
            for key in &keys {
                expected.insert(key.clone(), revision);
            }
            expected_revision = expected_revision.max(revision);
            actual.apply_delta(revision, &keys);
            assert_eq!(
                actual.entries(),
                expected.clone().into_iter().collect::<Vec<_>>()
            );
            assert_eq!(actual.revision(), expected_revision);
            assert_eq!(actual.records(), 7);
        }
        assert_eq!(actual.latest_revision(&key(3)), Some(1));
    }

    #[test]
    fn newer_revision_wins_on_duplicate_keys() {
        let state = MutationState::new(5, 1, vec![(key(1), 2), (key(1), 5), (key(2), 3)]);
        assert_eq!(state.latest_revision(&key(1)), Some(5));
        assert!(state.is_valid(&key(1), 5));
        assert!(!state.is_valid(&key(1), 4));
        assert!(state.is_valid(&key(9), 0));
    }
}
