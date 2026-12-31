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

use std::io::Write;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;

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

fn encode_header(key: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 4 + key.len());
    out.extend_from_slice(BLOCK_MAGIC);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key.as_bytes());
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
    store: Arc<IndexDiskCache>,
}

impl DecodedBlockCache {
    pub fn new(capacity: u64, root: PathBuf) -> Self {
        let store = Arc::new(IndexDiskCache::new(capacity, root));
        // The block cache has its own root under `<cache>/blocks`, so the
        // global index-cache cleanup never scans it. Schedule the same
        // restart cleanup/adoption here so old blocks and stale temp files do
        // not accumulate across restarts.
        store.spawn_background_cleanup();
        Self { store }
    }

    pub fn enabled(&self) -> bool {
        self.store.enabled()
    }

    /// Whether an entry for this key exists on disk.
    ///
    /// The check is a cheap metadata lookup used to group cache misses before
    /// decoding; `get` still validates the header and adopts the entry.
    pub fn contains(&self, namespace: &str, key: &str) -> bool {
        if !self.enabled() {
            return false;
        }
        let Some(path) = self.store.path_for(namespace, key, "blk") else {
            return false;
        };
        std::fs::metadata(path).is_ok_and(|meta| meta.is_file() && meta.len() > 0)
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

    /// Store one already-decoded block from a borrowed slice.
    ///
    /// This avoids copying a whole `Vec` into an encoded staging buffer when
    /// a coalesced scan fills several blocks: the header and payload are
    /// written directly to the temporary file and renamed atomically.
    pub fn put_slice(&self, namespace: &str, key: &str, payload: &[u8]) -> bool {
        if !self.enabled() || payload.is_empty() {
            return false;
        }
        let capacity = self.store.capacity();
        if payload.len() as u64 > capacity / 4 {
            return false;
        }
        let Some(path) = self.store.path_for(namespace, key, "blk") else {
            return false;
        };
        let Some(temp) = self.store.temporary_path(namespace) else {
            return false;
        };
        let header = encode_header(key);
        let written = (|| -> std::io::Result<()> {
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(&header)?;
            file.write_all(payload)?;
            file.flush()?;
            drop(file);
            std::fs::rename(&temp, &path)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&temp);
            return false;
        }
        self.store
            .insert(path, (header.len() + payload.len()) as u64)
    }

    /// Store an already decoded block.  Returns an owned handle for the
    /// current call; the next lookup mmaps the file through the page cache.
    pub fn put(&self, namespace: &str, key: &str, payload: Vec<u8>) -> DecodedBlock {
        let _ = self.put_slice(namespace, key, &payload);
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

    fn set_old_mtime(path: &std::path::Path, age_seconds: u64) {
        let modified =
            std::time::SystemTime::now() - std::time::Duration::from_secs(age_seconds);
        std::fs::File::open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
    }

    #[test]
    fn restart_cleanup_prunes_old_blocks_and_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("blocks");
        let namespace_dir = root.join("vector");
        std::fs::create_dir_all(&namespace_dir).unwrap();

        let old_block = namespace_dir.join("old.blk");
        let kept_block = namespace_dir.join("kept.blk");
        let stale_tmp = namespace_dir.join("stale.tmp");
        let fresh_tmp = namespace_dir.join("fresh.tmp");
        std::fs::write(&old_block, [1u8; 15]).unwrap();
        std::fs::write(&kept_block, [2u8; 15]).unwrap();
        std::fs::write(&stale_tmp, [3u8; 5]).unwrap();
        std::fs::write(&fresh_tmp, [4u8; 5]).unwrap();
        set_old_mtime(&old_block, 3 * 3600);
        set_old_mtime(&kept_block, 2 * 3600);
        set_old_mtime(&stale_tmp, 2 * 3600);

        // Capacity 20 is below the 30 bytes of blocks: cleanup must remove the
        // oldest untracked block, adopt the remaining one, and leave fresh tmp
        // files that may be in-flight writes.
        let cache = DecodedBlockCache::new(20, root);
        for _ in 0..500 {
            if !old_block.exists()
                && !stale_tmp.exists()
                && cache.store.used_bytes() == 15
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            !old_block.exists(),
            "oldest untracked block must be pruned on restart"
        );
        assert!(
            kept_block.exists(),
            "newer untracked block must be adopted on restart"
        );
        assert!(
            !stale_tmp.exists(),
            "stale tmp file must be pruned on restart"
        );
        assert!(
            fresh_tmp.exists(),
            "fresh tmp file may be an in-flight write"
        );
        assert_eq!(
            cache.store.used_bytes(),
            15,
            "the adopted block must be charged to the block cache budget"
        );
    }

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
