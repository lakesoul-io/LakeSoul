// SPDX-FileCopyrightText: Copyright 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Generic disk-backed cache for decoded columnar blocks.
//!
//! Callers decode a range of rows (a vector column, or any future columnar
//! layout) into immutable bytes and cache the result by `(namespace, key)`.
//! Files live under the configured root, are written via temporary file +
//! atomic rename, and are read back with a read-only mmap: the decoded bytes
//! stay in the kernel page cache instead of an anonymous heap cache, so memory
//! pressure reclaims them instead of causing OOM.  The mapping lives only for
//! the returned handle; there is no process-wide mapping-per-block table, so
//! the live mapping count is bounded by the query's working set rather than
//! the cache size.
//!
//! The byte budget is provided by the caller (the vector cache uses its block
//! share; other callers can create their own cache/root).  Disabled caches
//! (capacity 0) simply decode and return owned bytes without touching disk.

use std::ops::Deref;
use std::path::PathBuf;

use memmap2::Mmap;

use lakesoul_vector::index_disk::IndexDiskCache;

const BLOCK_MAGIC: &[u8; 8] = b"LSDBLK01";

/// Bytes of one decoded block.
pub struct DecodedBlock {
    bytes: BlockBytes,
}

enum BlockBytes {
    Owned(Box<[u8]>),
    Mapped {
        mapping: Mmap,
        offset: usize,
        len: usize,
    },
}

impl DecodedBlock {
    fn from_vec(bytes: Vec<u8>) -> Self {
        Self {
            bytes: BlockBytes::Owned(bytes.into_boxed_slice()),
        }
    }

    pub fn len(&self) -> usize {
        match &self.bytes {
            BlockBytes::Owned(bytes) => bytes.len(),
            BlockBytes::Mapped { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Deref for DecodedBlock {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        match &self.bytes {
            BlockBytes::Owned(bytes) => bytes,
            BlockBytes::Mapped {
                mapping,
                offset,
                len,
            } => &mapping[*offset..*offset + *len],
        }
    }
}

impl AsRef<[u8]> for DecodedBlock {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl std::fmt::Debug for DecodedBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedBlock")
            .field("len", &self.len())
            .finish()
    }
}

fn encode_block(key: &str, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 4 + key.len() + payload.len());
    out.extend_from_slice(BLOCK_MAGIC);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key.as_bytes());
    out.extend_from_slice(payload);
    out
}

/// Validate the file header and return `(payload_offset, payload_len)`.
fn parse_block_header(bytes: &[u8], key: &str) -> Option<(usize, usize)> {
    if bytes.len() < 12 || &bytes[..8] != BLOCK_MAGIC {
        return None;
    }
    let key_len = u32::from_le_bytes(bytes[8..12].try_into().ok()?) as usize;
    let payload_offset = 12usize.checked_add(key_len)?;
    if bytes.len() < payload_offset {
        return None;
    }
    if &bytes[12..payload_offset] != key.as_bytes() {
        return None;
    }
    Some((payload_offset, bytes.len() - payload_offset))
}

fn mapped_block(path: &std::path::Path, key: &str) -> Option<DecodedBlock> {
    let file = std::fs::File::open(path).ok()?;
    let mapping = unsafe { Mmap::map(&file).ok()? };
    let (offset, len) = parse_block_header(&mapping, key)?;
    Some(DecodedBlock {
        bytes: BlockBytes::Mapped {
            mapping,
            offset,
            len,
        },
    })
}

/// A disk-backed decoded-block cache with its own root and byte budget.
pub struct DecodedBlockCache {
    store: IndexDiskCache,
}

impl DecodedBlockCache {
    pub fn new(capacity: u64, root: PathBuf) -> Self {
        Self {
            store: IndexDiskCache::new(capacity, root),
        }
    }

    pub fn enabled(&self) -> bool {
        self.store.enabled()
    }

    /// Look up one decoded block.  Invalid or corrupt files are unlinked so
    /// the caller can decode and replace them.
    pub fn get(&self, namespace: &str, key: &str) -> Option<DecodedBlock> {
        if !self.enabled() {
            return None;
        }
        let path = self.store.path_for(namespace, key, "blk")?;
        let Some(block) = mapped_block(&path, key) else {
            self.store.invalidate(&path);
            return None;
        };
        if self.store.adopt(&path).is_none() {
            let _ = std::fs::remove_file(&path);
            return None;
        }
        Some(block)
    }

    /// Store an already decoded block.  Returns an owned handle for the
    /// current call; the next lookup mmaps the file through the page cache.
    pub fn put(&self, namespace: &str, key: &str, payload: Vec<u8>) -> DecodedBlock {
        if !self.enabled() || payload.is_empty() {
            return DecodedBlock::from_vec(payload);
        }
        let capacity = self.store.capacity();
        if payload.len() as u64 > capacity / 4 {
            return DecodedBlock::from_vec(payload);
        }
        let Some(path) = self.store.path_for(namespace, key, "blk") else {
            return DecodedBlock::from_vec(payload);
        };
        let Some(temp) = self.store.temporary_path(namespace) else {
            return DecodedBlock::from_vec(payload);
        };
        let encoded = encode_block(key, &payload);
        let written =
            std::fs::write(&temp, &encoded).and_then(|_| std::fs::rename(&temp, &path));
        if written.is_err() {
            let _ = std::fs::remove_file(&temp);
            return DecodedBlock::from_vec(payload);
        }
        if !self.store.insert(path, encoded.len() as u64) {
            return DecodedBlock::from_vec(payload);
        }
        DecodedBlock::from_vec(payload)
    }

    /// Return the cached block, or decode it once and cache it.
    pub fn get_or_insert_with<F>(
        &self,
        namespace: &str,
        key: &str,
        decode: F,
    ) -> Option<DecodedBlock>
    where
        F: FnOnce() -> Option<Vec<u8>>,
    {
        if let Some(block) = self.get(namespace, key) {
            return Some(block);
        }
        let payload = decode()?;
        Some(self.put(namespace, key, payload))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_and_mmaps_decoded_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DecodedBlockCache::new(1024 * 1024, dir.path().join("blocks"));
        let first = cache
            .get_or_insert_with("vector", "block-1", || Some(vec![1, 2, 3, 4]))
            .unwrap();
        assert_eq!(&*first, &[1, 2, 3, 4]);
        let second = cache.get("vector", "block-1").unwrap();
        assert!(matches!(second.bytes, BlockBytes::Mapped { .. }));
        assert_eq!(&*second, &[1, 2, 3, 4]);
    }

    #[test]
    fn corrupt_files_are_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DecodedBlockCache::new(1024 * 1024, dir.path().join("blocks"));
        cache.put("vector", "block-1", vec![7; 32]);
        let path = cache.store.path_for("vector", "block-1", "blk").unwrap();
        std::fs::write(&path, b"corrupt").unwrap();
        assert!(cache.get("vector", "block-1").is_none());
        assert!(!path.exists());
    }

    #[test]
    fn disabled_cache_decodes_without_disk() {
        let dir = tempfile::tempdir().unwrap();
        let cache = DecodedBlockCache::new(0, dir.path().join("blocks"));
        assert!(!cache.enabled());
        let block = cache
            .get_or_insert_with("vector", "block-1", || Some(vec![9; 8]))
            .unwrap();
        assert_eq!(&*block, &[9; 8]);
        assert!(cache.get("vector", "block-1").is_none());
        assert!(!dir.path().join("blocks").exists());
    }
}
