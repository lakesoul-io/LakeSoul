// SPDX-License-Identifier: Apache-2.0

//! Delete a single page of expired source-PG discard records using the
//! coordinator's configured object stores.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{object_store::ObjectStoreUrl, runtime_env::RuntimeEnv};
use lakesoul_metadata::discard::{DiscardCursor, DiscardPageResult};
use lakesoul_metadata::{MetaDataClientRef, QueryType};
use object_store::{ObjectStoreExt, path::Path};
use url::Url;

pub struct DiscardCleaner {
    source: MetaDataClientRef,
    runtime: Arc<RuntimeEnv>,
}

impl DiscardCleaner {
    pub fn new(source: MetaDataClientRef, runtime: Arc<RuntimeEnv>) -> Self {
        Self { source, runtime }
    }

    pub async fn preview_discard_batch(
        &self,
        cutoff_ms: i64,
        after: Option<&DiscardCursor>,
        limit: usize,
    ) -> Result<DiscardPageResult> {
        let pool = self.source.pooled_client().lock().await.clone();
        let mut db = pool
            .get(QueryType::RW)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        lakesoul_metadata::discard::preview_discard_batch(
            &mut db, cutoff_ms, after, limit,
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    /// cutoff_ms is wall-clock now minus the retention interval. It applies
    /// to discard_compressed_file_info.timestamp and retained partition snapshots.
    /// A queued file can carry its original modification time. Polling this
    /// table cannot recover the CDC event time used by the Flink stream.
    pub async fn clean_discard_batch(
        &self,
        cutoff_ms: i64,
        after: Option<&DiscardCursor>,
        limit: usize,
    ) -> Result<DiscardPageResult> {
        let pool = self.source.pooled_client().lock().await.clone();
        let mut db = pool
            .get(QueryType::RW)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        lakesoul_metadata::discard::clean_discard_batch(
            &mut db,
            cutoff_ms,
            after,
            limit,
            |path| async move {
                delete_pair(&self.runtime, &path)
                    .await
                    .map_err(|e| e.to_string())
            },
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

async fn delete_pair(runtime: &RuntimeEnv, raw: &str) -> Result<()> {
    let invalid =
        || DataFusionError::Execution(format!("invalid discard object path {raw:?}"));
    if raw.is_empty()
        || raw.ends_with('/')
        || raw.split('/').any(|p| matches!(p, "." | ".."))
    {
        return Err(invalid());
    }
    let url = if raw.starts_with('/') {
        Url::from_file_path(raw).map_err(|_| invalid())?
    } else if let Some(key) = raw.strip_prefix("s3a://") {
        Url::parse(&format!("s3://{key}")).map_err(|_| invalid())?
    } else {
        Url::parse(raw).map_err(|_| invalid())?
    };
    if url.query().is_some()
        || url.fragment().is_some()
        || url.path().trim_matches('/').is_empty()
    {
        return Err(invalid());
    }
    let path = Path::from_url_path(url.path()).map_err(|_| invalid())?;
    let sidecar =
        Path::parse(format!("{}.blobref", path.as_ref())).map_err(|_| invalid())?;
    let authority = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
    let store = runtime.object_store(authority)?;
    for key in [path, sidecar] {
        match store.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(DataFusionError::External(Box::new(e))),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn retries_delete_the_sidecar_even_when_the_main_file_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("part with space.parquet");
        let sidecar = dir.path().join("part with space.parquet.blobref");
        std::fs::write(&file, b"data").unwrap();
        std::fs::write(&sidecar, b"refs").unwrap();
        let runtime = RuntimeEnv::default();
        let uri = Url::from_file_path(&file).unwrap();
        delete_pair(&runtime, uri.as_str()).await.unwrap();
        assert!(!file.exists() && !sidecar.exists());
        std::fs::write(&sidecar, b"refs").unwrap();
        delete_pair(&runtime, file.to_str().unwrap()).await.unwrap();
        assert!(!sidecar.exists());
        delete_pair(&runtime, uri.as_str()).await.unwrap();
    }
}
