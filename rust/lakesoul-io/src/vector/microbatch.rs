// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only input estimates for vector maintenance scheduling.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result as StoreResult,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::Alignment;
use vortex::error::VortexResult;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::VortexReadAt;
use vortex::io::object_store::ObjectStoreReadAt;
use vortex::io::session::RuntimeSessionExt;

const MAX_FILES: usize = 32;
const MAX_METADATA_BYTES: u64 = 4 * 1024 * 1024;

/// Sum physical rows from up to 32 Vortex footers. This is not a merged PK
/// count or a decoded memory estimate. The caller supplies store-relative
/// paths and sizes from its native snapshot and bounds the elapsed time.
/// `None` means scheduling cannot use this estimate; the actual catch-up must
/// still read its inputs and report any errors normally.
pub async fn read_vortex_input_rows(
    store: Arc<dyn ObjectStore>,
    files: &[(Path, u64)],
    max_metadata_bytes: u64,
) -> Option<u64> {
    if !(1..=MAX_METADATA_BYTES).contains(&max_metadata_bytes) || files.len() > MAX_FILES
    {
        return None;
    }
    if files.iter().any(|(path, size)| {
        *size == 0
            || !path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("vortex"))
    }) {
        return None;
    }
    if files.is_empty() {
        return Some(0);
    }

    let remaining = Arc::new(AtomicU64::new(max_metadata_bytes));
    let session = crate::file_format::vortex_scan_session();
    let mut rows = 0u64;
    for (path, size) in files {
        if remaining.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let bounded = Arc::new(FooterStore {
            inner: Arc::clone(&store),
            path: path.clone(),
            size: *size,
            remaining: Arc::clone(&remaining),
        });
        let reader = ObjectStoreReadAt::new_with_allocator(
            bounded.clone(),
            path.clone(),
            session.handle(),
            session.allocator(),
        )
        .with_concurrency(1);
        let file = session
            .open_options()
            .open_read(Arc::new(FooterReadAt { reader, bounded }))
            .await
            .ok()?;
        rows = rows.checked_add(file.row_count())?;
    }
    Some(rows)
}

struct FooterReadAt {
    reader: ObjectStoreReadAt,
    bounded: Arc<FooterStore>,
}

impl VortexReadAt for FooterReadAt {
    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        self.reader.size()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        // The reader allocates before calling get_opts. Cap ranges here as
        // well so a bad footer cannot cause a large speculative allocation.
        let length_u64 = length as u64;
        if length == 0
            || offset
                .checked_add(length_u64)
                .is_none_or(|end| end > self.bounded.size)
            || length_u64 > self.bounded.remaining.load(Ordering::Relaxed)
        {
            return futures::future::ready(Err(
                rejected("footer read exceeds bounds").into()
            ))
            .boxed();
        }
        self.reader.read_at(offset, length, alignment)
    }
}

/// The opener can access only one file, and never through an unbounded GET.
#[derive(Debug)]
struct FooterStore {
    inner: Arc<dyn ObjectStore>,
    path: Path,
    size: u64,
    remaining: Arc<AtomicU64>,
}

impl fmt::Display for FooterStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VectorFooterStore")
    }
}

fn rejected(message: &'static str) -> Error {
    Error::Generic {
        store: "VectorFooterStore",
        source: message.into(),
    }
}

fn unsupported() -> Error {
    rejected("only HEAD and bounded footer reads are supported")
}

async fn read_exact_payload(
    mut stream: BoxStream<'static, StoreResult<Bytes>>,
    len: usize,
) -> StoreResult<Bytes> {
    let mut bytes = BytesMut::with_capacity(len);
    while let Some(chunk) = stream.try_next().await? {
        if chunk.is_empty() || chunk.len() > len - bytes.len() {
            return Err(rejected("invalid footer response chunk length"));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != len {
        return Err(rejected("short footer response"));
    }
    Ok(bytes.freeze())
}

#[async_trait::async_trait]
impl ObjectStore for FooterStore {
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> StoreResult<GetResult> {
        if location != &self.path {
            return Err(unsupported());
        }
        let range = match (options.head, &options.range) {
            (true, None) => None,
            (false, Some(GetRange::Bounded(range)))
                if range.start < range.end && range.end <= self.size =>
            {
                self.remaining
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        left.checked_sub(range.end - range.start)
                    })
                    .map_err(|_| rejected("footer metadata byte budget exceeded"))?;
                Some(range.clone())
            }
            _ => return Err(unsupported()),
        };
        let result = self.inner.get_opts(location, options).await?;
        if result.meta.location != self.path || result.meta.size != self.size {
            return Err(rejected("footer object metadata differs from the snapshot"));
        }
        let Some(range) = range else {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                ..result
            });
        };
        if result.range != range {
            return Err(rejected("footer response range differs from request"));
        }
        let meta = result.meta.clone();
        let attributes = result.attributes.clone();
        let len = usize::try_from(range.end - range.start)
            .map_err(|_| rejected("footer request length overflow"))?;
        let bytes = read_exact_payload(result.into_stream(), len).await?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter([Ok(bytes)]).boxed()),
            meta,
            range,
            attributes,
            extensions: Default::default(),
        })
    }

    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> StoreResult<PutResult> {
        Err(unsupported())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        stream::iter([Err(unsupported())]).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        stream::iter([Err(unsupported())]).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> StoreResult<ListResult> {
        Err(unsupported())
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> StoreResult<()> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::limit::LimitStore;
    use object_store::memory::InMemory;
    use vortex::array::IntoArray;
    use vortex::buffer::{Buffer, ByteBufferMut};
    use vortex::file::WriteOptionsSessionExt;

    #[test]
    fn rejects_disabled_and_unbounded_footer_estimates() {
        // Any attempted object-store request would wait for a permit.
        let store: Arc<dyn ObjectStore> = Arc::new(LimitStore::new(InMemory::new(), 0));
        let file = (Path::from("never-opened.vortex"), 8);
        let estimate = |files: &[(Path, u64)], cap| {
            read_vortex_input_rows(store.clone(), files, cap)
                .now_or_never()
                .expect("input preflight must not perform I/O")
        };
        assert_eq!(estimate(&[], MAX_METADATA_BYTES), Some(0));
        assert_eq!(estimate(std::slice::from_ref(&file), 0), None);
        assert_eq!(
            estimate(std::slice::from_ref(&file), MAX_METADATA_BYTES + 1),
            None
        );
        assert_eq!(
            estimate(&vec![file; MAX_FILES + 1], MAX_METADATA_BYTES),
            None
        );
    }

    #[tokio::test]
    async fn cannot_estimate_missing_or_corrupt_vortex_inputs() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let location = Path::from("bad.vortex");
        let bytes = Bytes::from_static(b"This is not a Vortex file");
        let files = [(location.clone(), bytes.len() as u64)];
        assert_eq!(
            read_vortex_input_rows(store.clone(), &files, MAX_METADATA_BYTES).await,
            None
        );
        store.put(&location, bytes.into()).await.unwrap();
        assert_eq!(
            read_vortex_input_rows(store, &files, MAX_METADATA_BYTES).await,
            None
        );

        // A backend's overlong or short body is never collected as a footer.
        for len in [1, 3] {
            let stream = stream::iter([Ok(Bytes::from(vec![0; len]))]).boxed();
            assert!(read_exact_payload(stream, 2).await.is_err());
        }
    }

    #[tokio::test]
    async fn vortex_footer_reports_physical_rows_with_a_shared_budget() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path_a = Path::from("a.vortex");
        let path_b = Path::from("b.vortex");
        let session = crate::file_format::vortex_scan_session();
        let mut buffer = ByteBufferMut::empty();
        let array = Buffer::from((0i64..128).collect::<Vec<_>>()).into_array();
        session
            .write_options()
            .write(&mut buffer, array.to_array_stream())
            .await
            .unwrap();
        let bytes = Bytes::copy_from_slice(buffer.as_slice());
        let size = bytes.len() as u64;
        store.put(&path_a, bytes.clone().into()).await.unwrap();
        store.put(&path_b, bytes.into()).await.unwrap();
        let files = [(path_a.clone(), size), (path_b, size)];
        assert_eq!(
            read_vortex_input_rows(store.clone(), &files[..1], size).await,
            Some(128)
        );
        assert_eq!(
            read_vortex_input_rows(store.clone(), &files, size * 2).await,
            Some(256)
        );
        assert_eq!(
            read_vortex_input_rows(store.clone(), &files[..1], 1).await,
            None
        );
        assert_eq!(
            read_vortex_input_rows(store.clone(), &files, size).await,
            None
        );
        assert_eq!(
            read_vortex_input_rows(store, &[(path_a, size + 1)], MAX_METADATA_BYTES)
                .await,
            None
        );
    }
}
