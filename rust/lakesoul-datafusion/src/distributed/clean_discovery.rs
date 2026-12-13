// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Partition-cleanup discovery against the metadata mirror.
//!
//! The mirror carries the same three replicated tables as compaction
//! discovery (`partition_info`, `data_commit_info`, `table_info` in the
//! mirror namespace), so candidate selection and per-partition planning
//! run as SQL over the mirror instead of per-candidate source-PG log
//! replays. The plan computation itself is the shared
//! `build_partition_clean_plan` in lakesoul-metadata, and applying a
//! plan still revalidates against source PG inside the apply
//! transaction, so a stale mirror can only cause a replan, never a
//! wrong retirement.
//!
//! Mirror-generated errors propagate to the caller, whose fallback is
//! the existing source-PG scan/plan path.
//!
//! Time eligibility (retention cutoff, TTL age) is evaluated here with
//! the tick's `now_ms`, exactly as the PG planner does; only the
//! structural inputs come from the mirror.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::prelude::*;
use lakesoul_metadata::MetaDataClientRef;
use lakesoul_metadata::partition_cleanup::{
    CleanupCandidate, CleanupKind, CommitRow, PlanResult, VersionRow,
    build_partition_clean_plan,
};
use uuid::Uuid;

use super::compaction_discovery::{
    Row, register_mirror_functions, snapshot_ids, sql_string, valid_mirror_namespace,
};

fn invalid(msg: impl ToString) -> DataFusionError {
    DataFusionError::Execution(msg.to_string())
}

/// Mirror-based cleanup discovery. Holds the catalog session the mirror
/// tables are registered in (the factory's local session, same as
/// compaction's SQL scan) plus the source-PG client for the point
/// checks a mirror cannot answer (IVM cursor/pending protections and
/// the head-version freshness gate).
pub struct MirrorCleanDiscovery {
    session: Arc<SessionContext>,
    source: MetaDataClientRef,
    namespace: String,
    include_mirror_namespace: bool,
}

struct TableMeta {
    table_path: Option<String>,
    ttl_days: Option<i32>,
    vector: bool,
    table_namespace: String,
}

fn parse_table_meta(
    properties: &str,
    table_namespace: String,
    table_path: Option<String>,
) -> TableMeta {
    let parsed: Option<serde_json::Value> = serde_json::from_str(properties).ok();
    let ttl_days = parsed
        .as_ref()
        .and_then(|v| v.get("partition.ttl"))
        .and_then(|v| match v {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            _ => None,
        })
        .and_then(|s| s.parse::<i32>().ok())
        .filter(|n| *n >= 0);
    let vector = parsed
        .as_ref()
        .and_then(|v| v.get("vector_index_columns"))
        .is_some_and(|v| v.is_array());
    TableMeta {
        table_path,
        ttl_days,
        vector,
        table_namespace,
    }
}

impl MirrorCleanDiscovery {
    pub fn new(
        session: Arc<SessionContext>,
        source: MetaDataClientRef,
        namespace: String,
        include_mirror_namespace: bool,
    ) -> Self {
        register_mirror_functions(&session);
        Self {
            session,
            source,
            namespace,
            include_mirror_namespace,
        }
    }

    fn checked_namespace(&self) -> Result<String> {
        if !valid_mirror_namespace(&self.namespace) {
            return Err(invalid(format!(
                "invalid mirror namespace {:?}",
                self.namespace
            )));
        }
        Ok(format!("\"{}\"", self.namespace))
    }

    /// Coarse candidate selection over the mirror, mirroring the PG
    /// scan's predicates. Mirror-namespace tables are never proposed
    /// here (the mirror does not mirror itself); when
    /// `include_mirror_namespace` is set, that subset comes from the
    /// source-PG scan instead. Ordered by (table, partition, kind),
    /// history before TTL, as the PG scan returns them.
    pub async fn scan_candidates(
        &self,
        now_ms: i64,
        retention_ms: i64,
        ttl_enabled: bool,
    ) -> Result<Vec<CleanupCandidate>> {
        let ns = self.checked_namespace()?;
        let cutoff = now_ms.saturating_sub(retention_ms);
        let sql = format!(
            "WITH stats AS (
               SELECT p.table_id AS table_id, p.partition_desc AS partition_desc,
                      MIN(p.timestamp) AS oldest, MAX(p.timestamp) AS latest,
                      COUNT(p.timestamp) = COUNT(*) AS times_known,
                      MAX(p.timestamp) FILTER (WHERE p.commit_op IN ('CompactionCommit', 'UpdateCommit')) AS replaced
               FROM {ns}.partition_info p
               GROUP BY p.table_id, p.partition_desc
             )
             SELECT s.table_id, s.partition_desc, s.oldest, s.latest, s.times_known, s.replaced,
                    t.table_path, t.properties
             FROM stats s
             JOIN {ns}.table_info t ON t.table_id = s.table_id
             WHERE t.table_namespace <> {}",
            sql_string(&self.namespace)
        );
        let mut candidates = Vec::new();
        for batch in self.session.sql(&sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let table_id = row.text("table_id")?;
                let partition_desc = row.text("partition_desc")?;
                let oldest = opt_i64(&row, "oldest")?;
                let latest = opt_i64(&row, "latest")?;
                let replaced = opt_i64(&row, "replaced")?;
                let times_known =
                    matches!(row.value("times_known")?, ScalarValue::Boolean(Some(true)));
                let meta = parse_table_meta(
                    &row.text("properties")?,
                    self.namespace.clone(),
                    opt_text(&row, "table_path")?,
                );
                if oldest.is_some_and(|o| o < cutoff)
                    && oldest.is_some_and(|o| replaced.is_some_and(|r| o < r))
                {
                    candidates.push(CleanupCandidate {
                        table_id: table_id.clone(),
                        partition_desc: partition_desc.clone(),
                        kind: CleanupKind::History,
                    });
                }
                if ttl_enabled
                    && times_known
                    && let (Some(latest), Some(ttl_days)) = (latest, meta.ttl_days)
                    && i128::from(latest)
                        .saturating_add(i128::from(ttl_days) * 86_400_000)
                        <= i128::from(now_ms)
                {
                    candidates.push(CleanupCandidate {
                        table_id,
                        partition_desc,
                        kind: CleanupKind::PartitionTtl,
                    });
                }
            }
        }
        if self.include_mirror_namespace {
            candidates.extend(
                self.scan_mirror_namespace_candidates(now_ms, retention_ms, ttl_enabled)
                    .await?,
            );
        }
        candidates.sort_by(|a, b| {
            (
                &a.table_id,
                &a.partition_desc,
                a.kind != CleanupKind::History,
            )
                .cmp(&(
                    &b.table_id,
                    &b.partition_desc,
                    b.kind != CleanupKind::History,
                ))
        });
        candidates.dedup();
        Ok(candidates)
    }

    /// The mirror tables' own cleanup candidates, from the source-PG
    /// scan restricted to the mirror namespace (the mirror cannot
    /// propose its own tables).
    async fn scan_mirror_namespace_candidates(
        &self,
        now_ms: i64,
        retention_ms: i64,
        ttl_enabled: bool,
    ) -> Result<Vec<CleanupCandidate>> {
        let pool = self.source.pooled_client().lock().await.clone();
        let db = pool
            .get(lakesoul_metadata::QueryType::RO)
            .await
            .map_err(|e| invalid(e.to_string()))?;
        let mirror_tables: HashSet<String> = db
            .query(
                "select table_id from table_info where table_namespace = $1",
                &[&self.namespace],
            )
            .await
            .map_err(|e| invalid(e.to_string()))?
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect();
        let mut candidates = self
            .source
            .scan_partition_cleanup_candidates(now_ms, retention_ms, ttl_enabled, true)
            .await
            .map_err(|e| invalid(e.to_string()))?;
        candidates.retain(|c| mirror_tables.contains(&c.table_id));
        Ok(candidates)
    }

    /// Build the plan for one candidate from mirror rows plus the
    /// source-PG protection/freshness point checks. Any mirror defect
    /// (SQL error, stale head, mirror-namespace table) is an `Err` and
    /// the caller falls back to the PG planner for correctness.
    pub async fn plan(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
        retention_ms: i64,
    ) -> Result<PlanResult> {
        let ns = self.checked_namespace()?;
        let tid = sql_string(&candidate.table_id);
        let pd = sql_string(&candidate.partition_desc);

        // Table metadata (path, TTL, vector flag, namespace gate).
        let meta = self.fetch_table_meta(&ns, &candidate.table_id).await?;
        if meta.table_namespace == self.namespace {
            return Err(invalid("mirror tables are planned from source PG"));
        }

        // Version log with snapshot ids and pinned flags.
        let versions_sql = format!(
            "SELECT p.version, p.timestamp, p.commit_op, p.pinned, \
                    mirror_snapshot(p.snapshot) AS ids \
             FROM {ns}.partition_info p \
             WHERE p.table_id = {tid} AND p.partition_desc = {pd} \
             ORDER BY p.version"
        );
        let mut versions: Vec<VersionRow> = Vec::new();
        let mut pinned_flags: Vec<bool> = Vec::new();
        for batch in self.session.sql(&versions_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let snapshot = snapshot_ids(row.value("ids")?)
                    .map_err(|_| invalid("incomplete partition snapshot"))?
                    .into_iter()
                    .map(|id| Uuid::from_u64_pair(id.high, id.low))
                    .collect::<Vec<_>>();
                pinned_flags.push(opt_bool(&row, "pinned")?.unwrap_or(true));
                versions.push(VersionRow {
                    number: i32::try_from(row.value("version")?)
                        .map_err(|_| invalid("version out of range"))?,
                    timestamp: opt_i64(&row, "timestamp")?,
                    snapshot,
                    op: opt_text(&row, "commit_op")?.unwrap_or_default(),
                    protected: false,
                });
            }
        }
        if versions.is_empty() {
            return Err(invalid("partition vanished from mirror"));
        }
        let mirror_head = versions.last().map(|v| v.number).unwrap_or(0);

        // Referenced commits: flags first (null-safe), then ops.
        let ids: BTreeSet<Uuid> = versions
            .iter()
            .flat_map(|v| v.snapshot.iter().copied())
            .collect();
        let (commits, commits_incomplete) =
            self.fetch_commits(&ns, candidate, &ids).await?;

        let has_uncommitted = if candidate.kind == CleanupKind::PartitionTtl {
            let sql = format!(
                "SELECT COUNT(*) AS n FROM {ns}.data_commit_info \
                 WHERE table_id = {tid} AND partition_desc = {pd} \
                 AND COALESCE(committed, false) = false"
            );
            let mut found = false;
            for batch in self.session.sql(&sql).await?.collect().await? {
                if batch.num_rows() > 0 && Row(&batch, 0).i64("n")? > 0 {
                    found = true;
                }
            }
            found
        } else {
            false
        };

        // Source-PG protections and freshness: the mirror head must be
        // the source head, and IVM cursor/pending protections fold
        // into each version's protected flag.
        let (cursors, pending, pg_head) = self.pg_protections(candidate).await?;
        if pg_head != mirror_head {
            return Err(invalid(format!(
                "stale mirror for {} {}: mirror head {mirror_head}, source head {pg_head}",
                candidate.table_id, candidate.partition_desc
            )));
        }
        let ttl = candidate.kind == CleanupKind::PartitionTtl;
        for (version, pinned) in versions.iter_mut().zip(&pinned_flags) {
            let cursor_protected = if ttl {
                !cursors.is_empty()
            } else {
                cursors
                    .iter()
                    .any(|last| *last <= i64::from(version.number))
            };
            let pending_protected = if ttl {
                !pending.is_empty()
            } else {
                pending.contains(&version.number)
            };
            version.protected = *pinned || cursor_protected || pending_protected;
        }

        Ok(build_partition_clean_plan(
            candidate,
            now_ms,
            retention_ms,
            meta.table_path,
            meta.ttl_days,
            meta.vector,
            false,
            (mirror_head, String::new()),
            versions,
            has_uncommitted,
            commits,
            commits_incomplete,
        ))
    }

    async fn fetch_table_meta(&self, ns: &str, table_id: &str) -> Result<TableMeta> {
        let sql = format!(
            "SELECT table_namespace, table_path, properties FROM {ns}.table_info \
             WHERE table_id = {}",
            sql_string(table_id)
        );
        let mut found = None;
        for batch in self.session.sql(&sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                if found.is_some() {
                    return Err(invalid("duplicate mirrored table_id"));
                }
                let row = Row(&batch, i);
                found = Some(parse_table_meta(
                    &row.text("properties")?,
                    row.text("table_namespace")?,
                    opt_text(&row, "table_path")?,
                ));
            }
        }
        found.ok_or_else(|| invalid("missing mirrored table_info"))
    }

    async fn fetch_commits(
        &self,
        ns: &str,
        candidate: &CleanupCandidate,
        ids: &BTreeSet<Uuid>,
    ) -> Result<(BTreeMap<Uuid, CommitRow>, Option<&'static str>)> {
        let tid = sql_string(&candidate.table_id);
        let pd = sql_string(&candidate.partition_desc);
        let id_list = ids
            .iter()
            .map(|id| sql_string(&id.to_string()))
            .collect::<Vec<_>>()
            .join(", ");
        // Flags for every referenced commit (no unnest: null file_ops
        // on uncommitted rows must not sink the query).
        let flags_sql = format!(
            "SELECT commit_id, committed, pinned FROM {ns}.data_commit_info \
             WHERE table_id = {tid} AND partition_desc = {pd} AND commit_id IN ({id_list})"
        );
        if ids.is_empty() {
            return Ok((BTreeMap::new(), None));
        }
        let mut flags: BTreeMap<Uuid, (bool, Option<bool>)> = BTreeMap::new();
        let mut incomplete: Option<&'static str> = None;
        for batch in self.session.sql(&flags_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let id = Uuid::parse_str(&row.text("commit_id")?).map_err(invalid)?;
                let committed = opt_bool(&row, "committed")?;
                let pinned = opt_bool(&row, "pinned")?;
                if committed != Some(true) {
                    incomplete.get_or_insert("incomplete referenced commit");
                    continue;
                }
                flags.insert(id, (true, pinned));
            }
        }
        let ops_sql = format!(
            "SELECT commit_id, op.path AS path, op.file_op AS file_op FROM \
             (SELECT commit_id, unnest(mirror_file_ops(file_ops)) AS op \
              FROM {ns}.data_commit_info \
              WHERE table_id = {tid} AND partition_desc = {pd} \
              AND commit_id IN ({id_list}) AND committed = true)"
        );
        let mut paths: BTreeMap<Uuid, BTreeSet<String>> = BTreeMap::new();
        let mut retained: BTreeMap<Uuid, BTreeSet<String>> = BTreeMap::new();
        for batch in self.session.sql(&ops_sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                let id = Uuid::parse_str(&row.text("commit_id")?).map_err(invalid)?;
                let Some((_, pinned)) = flags.get(&id) else {
                    continue;
                };
                let path = row.text("path")?;
                let file_op = row.text("file_op")?;
                paths.entry(id).or_default().insert(path.clone());
                if file_op != "del" || *pinned != Some(false) {
                    retained.entry(id).or_default().insert(path);
                }
            }
        }
        let mut commits = BTreeMap::new();
        for (id, (_, pinned)) in flags {
            commits.insert(
                id,
                CommitRow {
                    retained_paths: retained.remove(&id).unwrap_or_default(),
                    paths: paths.remove(&id).unwrap_or_default(),
                    pinned: pinned.unwrap_or(true),
                },
            );
        }
        Ok((commits, incomplete))
    }

    /// Source-PG point checks read_plan performs inline: head version,
    /// IVM cursor last_versions, IVM pending versions for this
    /// partition. Missing IVM tables (discovery never ensured) mean no
    /// protections, matching the PG planner's optional-table checks.
    async fn pg_protections(
        &self,
        candidate: &CleanupCandidate,
    ) -> Result<(Vec<i64>, Vec<i32>, i32)> {
        let pool = self.source.pooled_client().lock().await.clone();
        let db = pool
            .get(lakesoul_metadata::QueryType::RO)
            .await
            .map_err(|e| invalid(e.to_string()))?;
        let head: Option<i32> = db
            .query_opt(
                "select max(version) from partition_info where table_id=$1 and partition_desc=$2",
                &[&candidate.table_id, &candidate.partition_desc],
            )
            .await
            .map_err(|e| invalid(e.to_string()))?
            .and_then(|r| r.get::<_, Option<i32>>(0));
        let head = head.ok_or_else(|| invalid("partition absent from source PG"))?;
        let opt_row = db
            .query_one(
                "select to_regclass('ivm.cursors') is not null, to_regclass('ivm.pending_versions') is not null",
                &[],
            )
            .await
            .map_err(|e| invalid(e.to_string()))?;
        let has_cursors: bool = opt_row.get(0);
        let has_pending: bool = opt_row.get(1);
        let cursors = if has_cursors {
            db.query(
                "select last_version from ivm.cursors where source_table_id=$1 and partition_desc=$2",
                &[&candidate.table_id, &candidate.partition_desc],
            )
            .await
            .map_err(|e| invalid(e.to_string()))?
            .into_iter()
            .map(|r| r.get::<_, i64>(0))
            .collect()
        } else {
            Vec::new()
        };
        let pending = if has_pending {
            db.query(
                "select version from ivm.pending_versions where table_id=$1 and partition_desc=$2",
                &[&candidate.table_id, &candidate.partition_desc],
            )
            .await
            .map_err(|e| invalid(e.to_string()))?
            .into_iter()
            .map(|r| r.get::<_, i32>(0))
            .collect()
        } else {
            Vec::new()
        };
        Ok((cursors, pending, head))
    }
}

fn opt_i64(row: &Row, name: &str) -> Result<Option<i64>> {
    match row.value(name)? {
        ScalarValue::Int64(v) => Ok(v),
        ScalarValue::Int32(v) => Ok(v.map(i64::from)),
        ScalarValue::Null => Ok(None),
        other => Err(invalid(format!(
            "expected bigint for {name}, got {other:?}"
        ))),
    }
}

fn opt_bool(row: &Row, name: &str) -> Result<Option<bool>> {
    match row.value(name)? {
        ScalarValue::Boolean(v) => Ok(v),
        ScalarValue::Null => Ok(None),
        other => Err(invalid(format!(
            "expected boolean for {name}, got {other:?}"
        ))),
    }
}

fn opt_text(row: &Row, name: &str) -> Result<Option<String>> {
    match row.value(name)? {
        ScalarValue::Utf8(v) | ScalarValue::Utf8View(v) | ScalarValue::LargeUtf8(v) => {
            Ok(v)
        }
        ScalarValue::Null => Ok(None),
        other => Err(invalid(format!("expected text for {name}, got {other:?}"))),
    }
}
