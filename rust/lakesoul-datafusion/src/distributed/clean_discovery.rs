// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Partition-cleanup discovery against the metadata mirror.
//!
//! The mirror carries the same three replicated tables as compaction
//! discovery (`partition_info`, `data_commit_info`, `table_info` in the
//! mirror namespace), so candidate selection and per-partition planning
//! run over the mirror instead of per-candidate source-PG log replays.
//! The plan computation itself is the shared
//! `build_partition_clean_plan` in lakesoul-metadata, and applying a
//! plan still revalidates against source PG inside the apply
//! transaction, so a stale mirror can only cause a replan, never a
//! wrong retirement.
//!
//! Two backends, same fallback contract as compaction:
//! - `sql`: one coarse stats scan over the mirror per tick, detail
//!   SQL per candidate partition.
//! - `ivm`: the stats aggregates (oldest/latest/replaced timestamps
//!   per partition, plus a distinct view of partitions with unknown
//!   timestamps) are maintained incrementally over a sink of the
//!   mirror `partition_info`; the tick refreshes them and applies the
//!   time predicates to the aggregate rows. Detail rows still come
//!   from the mirror per candidate.
//!
//! Time eligibility (retention cutoff, TTL age) is evaluated at tick
//! time with the tick's `now_ms` in both backends; only the structural
//! inputs differ. Any discovery failure falls back to the SQL scan
//! (ivm mode) or to the caller's source-PG planner (per candidate).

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

#[cfg(feature = "ivm")]
use super::compaction_discovery::{DiscoveryRegistrations, DiscoverySessionFactory};

fn invalid(msg: impl ToString) -> DataFusionError {
    DataFusionError::Execution(msg.to_string())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiscoveryMode {
    Sql,
    Ivm,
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

/// One partition's coarse stats row, from either backend; the time
/// predicates shared by both live in `filter_candidates`.
struct StatsRow {
    table_id: String,
    partition_desc: String,
    oldest: Option<i64>,
    latest: Option<i64>,
    times_known: bool,
    replaced: Option<i64>,
    properties: String,
}

fn filter_candidates(
    rows: Vec<StatsRow>,
    now_ms: i64,
    retention_ms: i64,
    ttl_enabled: bool,
) -> Vec<CleanupCandidate> {
    let cutoff = now_ms.saturating_sub(retention_ms);
    let mut candidates = Vec::new();
    for row in rows {
        if row.oldest.is_some_and(|o| o < cutoff)
            && row
                .oldest
                .is_some_and(|o| row.replaced.is_some_and(|r| o < r))
        {
            candidates.push(CleanupCandidate {
                table_id: row.table_id.clone(),
                partition_desc: row.partition_desc.clone(),
                kind: CleanupKind::History,
            });
        }
        if ttl_enabled {
            let meta = parse_table_meta(&row.properties, String::new(), None);
            if row.times_known
                && let (Some(latest), Some(ttl_days)) = (row.latest, meta.ttl_days)
                && i128::from(latest).saturating_add(i128::from(ttl_days) * 86_400_000)
                    <= i128::from(now_ms)
            {
                candidates.push(CleanupCandidate {
                    table_id: row.table_id,
                    partition_desc: row.partition_desc,
                    kind: CleanupKind::PartitionTtl,
                });
            }
        }
    }
    candidates
}

/// Mirror-based cleanup discovery. Holds the catalog session the
/// mirror tables are registered in (the factory's local session, same
/// as compaction's SQL scan) plus, in IVM mode, a plain session and
/// runtime for the stats views. The source-PG client serves the point
/// checks a mirror cannot answer (IVM cursor/pending protections and
/// the head-version freshness gate).
pub struct MirrorCleanDiscovery {
    session: Arc<SessionContext>,
    source: MetaDataClientRef,
    namespace: String,
    include_mirror_namespace: bool,
    ivm_view_buckets: u32,
    mode: DiscoveryMode,
    #[cfg(feature = "ivm")]
    ivm_runtime: Option<Arc<lakesoul_ivm::IvmRuntime>>,
    #[cfg(feature = "ivm")]
    ivm_session: Option<SessionContext>,
    #[cfg(feature = "ivm")]
    ivm_value_columns: Option<(String, String, String)>,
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
            ivm_view_buckets: super::compaction_discovery::DEFAULT_IVM_VIEW_BUCKETS,
            mode: DiscoveryMode::Sql,
            #[cfg(feature = "ivm")]
            ivm_runtime: None,
            #[cfg(feature = "ivm")]
            ivm_session: None,
            #[cfg(feature = "ivm")]
            ivm_value_columns: None,
        }
    }

    /// Set the hash bucket count for newly created IVM cleanup views.
    /// Existing view tables keep their recorded layout.
    pub fn with_ivm_view_buckets(mut self, buckets: u32) -> Self {
        self.ivm_view_buckets = buckets;
        self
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

    /// Coarse candidate selection. Mirror-namespace tables are never
    /// proposed from the mirror (the mirror does not mirror itself);
    /// when `include_mirror_namespace` is set, that subset comes from
    /// the source-PG scan instead. Ordered by (table, partition, kind),
    /// history before TTL, as the PG scan returns them.
    pub async fn scan_candidates(
        &self,
        now_ms: i64,
        retention_ms: i64,
        ttl_enabled: bool,
    ) -> Result<Vec<CleanupCandidate>> {
        let mut candidates = match self.mode {
            DiscoveryMode::Ivm => match self.scan_candidates_ivm(now_ms).await {
                Ok(rows) => filter_candidates(rows, now_ms, retention_ms, ttl_enabled),
                Err(error) => {
                    tracing::warn!(%error, "IVM cleanup scan failed; using mirror SQL scan");
                    filter_candidates(
                        self.scan_stats_sql().await?,
                        now_ms,
                        retention_ms,
                        ttl_enabled,
                    )
                }
            },
            DiscoveryMode::Sql => filter_candidates(
                self.scan_stats_sql().await?,
                now_ms,
                retention_ms,
                ttl_enabled,
            ),
        };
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

    /// Coarse stats over the mirror tables in one SQL pass.
    async fn scan_stats_sql(&self) -> Result<Vec<StatsRow>> {
        let ns = self.checked_namespace()?;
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
                    t.properties
             FROM stats s
             JOIN {ns}.table_info t ON t.table_id = s.table_id
             WHERE t.table_namespace <> {}",
            sql_string(&self.namespace)
        );
        let mut rows = Vec::new();
        for batch in self.session.sql(&sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                rows.push(StatsRow {
                    table_id: row.text("table_id")?,
                    partition_desc: row.text("partition_desc")?,
                    oldest: opt_i64(&row, "oldest")?,
                    latest: opt_i64(&row, "latest")?,
                    times_known: matches!(
                        row.value("times_known")?,
                        ScalarValue::Boolean(Some(true))
                    ),
                    replaced: opt_i64(&row, "replaced")?,
                    properties: row.text("properties")?,
                });
            }
        }
        Ok(rows)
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

        // Source-PG protections and freshness: a mirror behind the
        // source head is the normal sync-lag case and is safe to plan
        // from (apply revalidates against source PG and replans on
        // drift); a mirror ahead of the source, or a partition the
        // source no longer has, is inconsistent and falls back.
        let (cursors, pending, pg_head) = self.pg_protections(candidate).await?;
        if pg_head < mirror_head {
            return Err(invalid(format!(
                "mirror ahead of source for {} {}: mirror head {mirror_head}, source head {pg_head}",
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
        if ids.is_empty() {
            return Ok((BTreeMap::new(), None));
        }
        // Flags for every referenced commit (no unnest: null file_ops
        // on uncommitted rows must not sink the query).
        let flags_sql = format!(
            "SELECT commit_id, committed, pinned FROM {ns}.data_commit_info \
             WHERE table_id = {tid} AND partition_desc = {pd} AND commit_id IN ({id_list})"
        );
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

    /// Switch to IVM candidate discovery: build the runtime and stats
    /// views in the mirror namespace and bootstrap them once. On any
    /// failure the discovery stays on the SQL backend and the caller
    /// logs the fallback.
    #[cfg(feature = "ivm")]
    pub async fn ensure_ivm_views(
        &mut self,
        source: &lakesoul_metadata::MetaDataClient,
    ) -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use lakesoul_ivm::{
            IVM_COUNT_COLUMN, IVM_EPOCH_COLUMN, IVM_NONNULL_COUNT_COLUMN,
            IVM_ROW_KINDS_COLUMN, IVM_SUM_COLUMN, IvmMetadata, IvmRuntime,
            IvmRuntimeConfig, IvmTable, IvmTableOptions, MinMaxKind,
            min_max_groups_mv_schema_for, row_mv_schema_for,
        };
        if self.ivm_view_buckets == 0 {
            return Err(invalid("discovery view bucket count must be positive"));
        }
        let ns_name = if valid_mirror_namespace(&self.namespace) {
            self.namespace.clone()
        } else {
            return Err(invalid(format!(
                "invalid mirror namespace {:?}",
                self.namespace
            )));
        };
        let ns = format!("\"{ns_name}\"");
        // The executor plans against this plain session: the LakeSoul
        // catalog hides IVM-internal tables, so every table the
        // statements reference is registered here as a provider below.
        let mut session_config = SessionConfig::new();
        session_config
            .options_mut()
            .sql_parser
            .enable_ident_normalization = false;
        let session = SessionContext::new_with_config(session_config);
        register_mirror_functions(&session);
        session
            .sql(&format!("CREATE SCHEMA IF NOT EXISTS {ns}"))
            .await
            .map_err(|error| invalid(error.to_string()))?
            .collect()
            .await
            .map_err(|error| invalid(error.to_string()))?;
        let pool = source.pooled_client().lock().await.clone();
        let registrations: DiscoveryRegistrations =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let config = IvmRuntimeConfig::from_session(&session).with_session_factory(
            Arc::new(DiscoverySessionFactory::new(
                session.copied_config(),
                ns_name.clone(),
                registrations.clone(),
            )),
        );
        let runtime = Arc::new(IvmRuntime::new(
            source.clone(),
            IvmMetadata::from_pool(pool),
            config,
        ));
        runtime
            .init_schema()
            .await
            .map_err(|error| invalid(error.to_string()))?;
        let mirror_info = |name: &'static str| {
            let ns_name = ns_name.clone();
            async move {
                source
                    .get_table_info_by_table_name(name, &ns_name)
                    .await
                    .map_err(|error| invalid(error.to_string()))
            }
        };
        let part_info = mirror_info("partition_info").await?.ok_or_else(|| {
            invalid(format!("mirror partition_info not found in {ns_name}"))
        })?;
        let commits_info = mirror_info("data_commit_info").await?.ok_or_else(|| {
            invalid(format!("mirror data_commit_info not found in {ns_name}"))
        })?;
        let table_info_info = mirror_info("table_info").await?.ok_or_else(|| {
            invalid(format!("mirror table_info not found in {ns_name}"))
        })?;
        let parent_path = commits_info
            .table_path
            .rsplit_once('/')
            .map(|(parent, _)| parent.to_string())
            .filter(|parent| !parent.is_empty())
            .ok_or_else(|| invalid("mirror table path has no parent directory"))?;
        let part_table = IvmTable::from_table_info(&part_info)
            .map_err(|error| invalid(error.to_string()))?;
        let commits_table = IvmTable::from_table_info(&commits_info)
            .map_err(|error| invalid(error.to_string()))?;
        let table_info_table = IvmTable::from_table_info(&table_info_info)
            .map_err(|error| invalid(error.to_string()))?;

        let text_field = |schema: &Schema, name: &str| -> Arc<Field> {
            schema
                .field_with_name(name)
                .map(|field| Arc::new(field.clone()))
                .unwrap_or_else(|_| Arc::new(Field::new(name, DataType::Utf8, true)))
        };
        let group_keys = vec!["table_id".to_string(), "partition_desc".to_string()];
        let versions_schema = row_mv_schema_for(
            &part_table.schema,
            &[
                "table_id",
                "partition_desc",
                "version",
                "commit_op",
                "timestamp",
                "snapshot",
                "pinned",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>(),
        )
        .map_err(|error| invalid(error.to_string()))?;
        let value_column_of = |schema: &SchemaRef| -> String {
            schema
                .fields()
                .iter()
                .find(|f| {
                    !group_keys.contains(&f.name().clone())
                        && f.name() != IVM_ROW_KINDS_COLUMN
                        && f.name() != IVM_EPOCH_COLUMN
                        && f.name() != IVM_SUM_COLUMN
                        && f.name() != IVM_COUNT_COLUMN
                        && f.name() != IVM_NONNULL_COUNT_COLUMN
                })
                .map(|f| f.name().clone())
                .unwrap_or_else(|| "value".to_string())
        };
        let min_max_schema = |kind: MinMaxKind| -> Result<SchemaRef> {
            min_max_groups_mv_schema_for(
                &versions_schema,
                &group_keys,
                &[],
                Some("timestamp"),
                None,
                kind,
            )
            .map_err(|error| invalid(error.to_string()))
        };
        let oldest_schema = min_max_schema(MinMaxKind::Min)?;
        let latest_schema = min_max_schema(MinMaxKind::Max)?;
        let replaced_schema = min_max_schema(MinMaxKind::Max)?;
        let oldest_column = value_column_of(&oldest_schema);
        let latest_column = value_column_of(&latest_schema);
        let replaced_column = value_column_of(&replaced_schema);
        let unknown_schema = Arc::new(Schema::new(vec![
            text_field(&part_table.schema, "table_id"),
            text_field(&part_table.schema, "partition_desc"),
            Arc::new(Field::new(IVM_SUM_COLUMN, DataType::Int64, true)),
            Arc::new(Field::new(IVM_COUNT_COLUMN, DataType::Int64, false)),
            Arc::new(Field::new(IVM_NONNULL_COUNT_COLUMN, DataType::Int64, false)),
            Arc::new(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false)),
            Arc::new(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false)),
        ]));
        let tables: Vec<(&str, SchemaRef, Vec<String>, Vec<String>)> = vec![
            (
                "clean_versions",
                versions_schema,
                vec!["table_id".into(), "partition_desc".into(), "version".into()],
                vec!["table_id".into(), "partition_desc".into()],
            ),
            (
                "clean_oldest",
                oldest_schema,
                group_keys.clone(),
                group_keys.clone(),
            ),
            (
                "clean_latest",
                latest_schema,
                group_keys.clone(),
                group_keys.clone(),
            ),
            (
                "clean_replaced",
                replaced_schema,
                group_keys.clone(),
                group_keys.clone(),
            ),
            (
                "clean_unknown",
                unknown_schema,
                group_keys.clone(),
                group_keys.clone(),
            ),
        ];
        for (name, schema, primary_keys, bucket_columns) in &tables {
            if source
                .get_table_info_by_table_name(name, &ns_name)
                .await
                .map_err(|error| invalid(error.to_string()))?
                .is_some()
            {
                continue;
            }
            let mut options = IvmTableOptions::new(
                *name,
                format!("{parent_path}/{name}"),
                schema.clone(),
            )
            .with_namespace(ns_name.clone())
            .with_domain(part_info.domain.clone())
            .with_creator(part_info.creator.clone())
            .with_primary_keys(primary_keys.clone())
            .with_bucket_columns(bucket_columns.clone())
            .with_cdc_column(IVM_ROW_KINDS_COLUMN);
            // Discovery views span all target tables, so their layout is a
            // coordinator setting rather than one target table's bucket count.
            // Existing tables keep their layout until recreated.
            options.hash_bucket_num = self.ivm_view_buckets.to_string();
            runtime
                .create_table(options)
                .await
                .map_err(|error| invalid(error.to_string()))?;
        }
        let mut registered: Vec<IvmTable> =
            vec![part_table, commits_table, table_info_table];
        for (name, ..) in &tables {
            let info = source
                .get_table_info_by_table_name(name, &ns_name)
                .await
                .map_err(|error| invalid(error.to_string()))?
                .ok_or_else(|| {
                    invalid(format!("clean discovery view {name} not found"))
                })?;
            registered.push(
                IvmTable::from_table_info(&info)
                    .map_err(|error| invalid(error.to_string()))?,
            );
        }
        for table in registered {
            let provider: Arc<dyn datafusion::catalog::TableProvider> =
                Arc::new(runtime.table_provider(&table));
            session
                .register_table(table.table_name.as_str(), provider.clone())
                .map_err(|error| invalid(error.to_string()))?;
            let qualified = format!("{ns_name}.{}", table.table_name);
            session
                .register_table(qualified.as_str(), provider.clone())
                .map_err(|error| invalid(error.to_string()))?;
            registrations.lock().unwrap().push((qualified, provider));
        }
        self.ivm_value_columns = Some((oldest_column, latest_column, replaced_column));
        self.ivm_runtime = Some(runtime);
        self.ivm_session = Some(session);
        let executor = self.ivm_executor();
        for statement in self.ivm_statements(&ns) {
            executor
                .execute(&statement)
                .await
                .map_err(|error| invalid(error.to_string()))?;
        }
        self.mode = DiscoveryMode::Ivm;
        Ok(())
    }

    #[cfg(not(feature = "ivm"))]
    pub async fn ensure_ivm_views(
        &mut self,
        _source: &lakesoul_metadata::MetaDataClient,
    ) -> Result<()> {
        Err(invalid("IVM feature is not enabled"))
    }

    #[cfg(feature = "ivm")]
    fn ivm_executor(&self) -> lakesoul_ivm::IvmSqlExecutor {
        lakesoul_ivm::IvmSqlExecutor::with_shared_runtime(
            self.ivm_runtime.clone().expect("clean IVM runtime ensured"),
        )
        .with_session(self.ivm_session.clone().expect("clean IVM session ensured"))
        .with_refresh_upstream(true)
    }

    #[cfg(feature = "ivm")]
    fn ivm_statements(&self, ns: &str) -> Vec<String> {
        let (oldest_column, latest_column, replaced_column) = self
            .ivm_value_columns
            .clone()
            .expect("clean IVM value columns derived at ensure");
        vec![
            format!(
                "INSERT INTO {ns}.clean_versions \
                 SELECT table_id, partition_desc, version, commit_op, timestamp, snapshot, pinned \
                 FROM {ns}.partition_info"
            ),
            format!(
                "INSERT INTO {ns}.clean_oldest \
                 SELECT table_id, partition_desc, MIN(timestamp) AS {oldest_column} \
                 FROM {ns}.clean_versions GROUP BY table_id, partition_desc"
            ),
            format!(
                "INSERT INTO {ns}.clean_latest \
                 SELECT table_id, partition_desc, MAX(timestamp) AS {latest_column} \
                 FROM {ns}.clean_versions GROUP BY table_id, partition_desc"
            ),
            format!(
                "INSERT INTO {ns}.clean_replaced \
                 SELECT table_id, partition_desc, MAX(timestamp) AS {replaced_column} \
                 FROM {ns}.clean_versions \
                 WHERE commit_op IN ('CompactionCommit', 'UpdateCommit') \
                 GROUP BY table_id, partition_desc"
            ),
            format!(
                "INSERT INTO {ns}.clean_unknown \
                 SELECT DISTINCT table_id, partition_desc FROM {ns}.clean_versions \
                 WHERE timestamp IS NULL"
            ),
        ]
    }

    /// Refresh the stats views and read candidates from them. The
    /// aggregate statements execute upstream-first (the versions sink
    /// refreshes on the first one, the rest are window checks), then
    /// one join over the small per-partition aggregates applies the
    /// same shape as the SQL scan.
    #[cfg(feature = "ivm")]
    async fn scan_stats_ivm(&self) -> Result<Vec<StatsRow>> {
        let ns = self.checked_namespace()?;
        let (oldest_column, latest_column, replaced_column) = self
            .ivm_value_columns
            .clone()
            .ok_or_else(|| invalid("clean IVM views not ensured"))?;
        let executor = self.ivm_executor();
        for statement in self.ivm_statements(&ns) {
            executor
                .execute(&statement)
                .await
                .map_err(|error| invalid(error.to_string()))?;
        }
        let session = self
            .ivm_session
            .as_ref()
            .expect("clean IVM session ensured");
        let sql = format!(
            "SELECT o.table_id, o.partition_desc, o.{oldest_column} AS oldest, \
                    l.{latest_column} AS latest, \
                    u.table_id IS NULL AS times_known, \
                    r.{replaced_column} AS replaced, t.properties \
             FROM {ns}.clean_oldest o \
             JOIN {ns}.clean_latest l \
               ON l.table_id = o.table_id AND l.partition_desc = o.partition_desc \
             LEFT JOIN {ns}.clean_replaced r \
               ON r.table_id = o.table_id AND r.partition_desc = o.partition_desc \
             LEFT JOIN {ns}.clean_unknown u \
               ON u.table_id = o.table_id AND u.partition_desc = o.partition_desc \
             JOIN {ns}.table_info t ON t.table_id = o.table_id \
             WHERE t.table_namespace <> {}",
            sql_string(&self.namespace)
        );
        let mut rows = Vec::new();
        for batch in session.sql(&sql).await?.collect().await? {
            for i in 0..batch.num_rows() {
                let row = Row(&batch, i);
                rows.push(StatsRow {
                    table_id: row.text("table_id")?,
                    partition_desc: row.text("partition_desc")?,
                    oldest: opt_i64(&row, "oldest")?,
                    latest: opt_i64(&row, "latest")?,
                    times_known: matches!(
                        row.value("times_known")?,
                        ScalarValue::Boolean(Some(true))
                    ),
                    replaced: opt_i64(&row, "replaced")?,
                    properties: row.text("properties")?,
                });
            }
        }
        Ok(rows)
    }

    #[cfg(feature = "ivm")]
    async fn scan_candidates_ivm(&self, _now_ms: i64) -> Result<Vec<StatsRow>> {
        self.scan_stats_ivm().await
    }

    #[cfg(not(feature = "ivm"))]
    async fn scan_candidates_ivm(&self, _now_ms: i64) -> Result<Vec<StatsRow>> {
        Err(invalid("IVM feature is not enabled"))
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
