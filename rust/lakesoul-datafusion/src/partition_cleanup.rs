// SPDX-License-Identifier: Apache-2.0

//! Historical-version and partition-TTL cleanup against the source PG database.

use std::time::Duration;

use datafusion::common::{DataFusionError, Result};
use lakesoul_metadata::MetaDataClientRef;
pub use lakesoul_metadata::partition_cleanup::{
    ApplyResult, CleanupCandidate, CleanupKind, PartitionCleanPlan, PlanResult,
};

pub struct PartitionCleaner {
    source: MetaDataClientRef,
    retention_ms: i64,
    ttl_enabled: bool,
    include_mirror_namespace: bool,
}

impl PartitionCleaner {
    pub fn new(source: MetaDataClientRef, history_retention: Duration) -> Result<Self> {
        let retention_ms =
            i64::try_from(history_retention.as_millis()).map_err(|_| {
                DataFusionError::Plan("cleanup retention exceeds i64 milliseconds".into())
            })?;
        Ok(Self {
            source,
            retention_ms,
            ttl_enabled: false,
            include_mirror_namespace: false,
        })
    }

    pub fn with_partition_ttl(mut self) -> Result<Self> {
        self.ttl_enabled = true;
        Ok(self)
    }

    /// Also clean the mirror tables themselves. Required when the mirror
    /// lives in the shared metadata database and its own metadata must be
    /// retired to keep discovery cheap.
    pub fn with_include_mirror_namespace(mut self) -> Self {
        self.include_mirror_namespace = true;
        self
    }

    pub fn retention_ms(&self) -> i64 {
        self.retention_ms
    }

    pub fn ttl_enabled(&self) -> bool {
        self.ttl_enabled
    }

    pub fn include_mirror_namespace(&self) -> bool {
        self.include_mirror_namespace
    }

    pub async fn scan_cleanup_candidates(
        &self,
        now_ms: i64,
    ) -> Result<Vec<CleanupCandidate>> {
        self.source
            .scan_partition_cleanup_candidates(
                now_ms,
                self.retention_ms,
                self.ttl_enabled,
                self.include_mirror_namespace,
            )
            .await
            .map_err(external)
    }

    pub async fn plan_history(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
    ) -> Result<PlanResult> {
        if candidate.kind != CleanupKind::History {
            return Err(DataFusionError::Plan("expected history candidate".into()));
        }
        self.source
            .plan_partition_cleanup(candidate, now_ms, self.retention_ms)
            .await
            .map_err(external)
    }

    pub async fn plan_partition_ttl(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
    ) -> Result<PlanResult> {
        if candidate.kind != CleanupKind::PartitionTtl {
            return Err(DataFusionError::Plan("expected TTL candidate".into()));
        }
        if !self.ttl_enabled {
            return Ok(PlanResult::Skip);
        }
        self.source
            .plan_partition_cleanup(candidate, now_ms, self.retention_ms)
            .await
            .map_err(external)
    }

    pub async fn apply_partition_plan(
        &self,
        plan: &PartitionCleanPlan,
    ) -> Result<ApplyResult> {
        if plan.candidate().kind == CleanupKind::PartitionTtl && !self.ttl_enabled {
            return Ok(ApplyResult::Deferred("partition TTL disabled"));
        }
        self.source
            .apply_partition_cleanup(plan)
            .await
            .map_err(external)
    }
}

fn external(err: lakesoul_metadata::LakeSoulMetaDataError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}
