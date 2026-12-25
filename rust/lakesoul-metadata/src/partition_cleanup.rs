// SPDX-License-Identifier: Apache-2.0

//! Plan against the primary, then atomically retire metadata and enqueue
//! physical deletion in the existing discard queue.

use std::collections::{BTreeMap, BTreeSet};
use std::time::SystemTime;
use tokio_postgres::{IsolationLevel, Transaction};
use uuid::Uuid;

use crate::{LakeSoulMetaDataError, MetaDataClient, QueryType, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CleanupKind {
    History,
    PartitionTtl,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanupCandidate {
    pub table_id: String,
    pub partition_desc: String,
    pub kind: CleanupKind,
}

#[derive(Debug, PartialEq, Eq)]
pub struct PartitionCleanPlan {
    candidate: CleanupCandidate,
    now_ms: i64,
    retention_ms: i64,
    head: (i32, String),
    table_path: String,
    ttl_days: Option<i32>,
    needs_reader_guard: bool,
    versions: Vec<i32>,
    commits: Vec<Uuid>,
    paths: Vec<String>,
}

impl PartitionCleanPlan {
    pub fn versions(&self) -> &[i32] {
        &self.versions
    }
    pub fn commits(&self) -> &[Uuid] {
        &self.commits
    }
    pub fn paths(&self) -> &[String] {
        &self.paths
    }
    pub fn candidate(&self) -> &CleanupCandidate {
        &self.candidate
    }
    /// Plan equality for apply-time revalidation. A mirror-derived plan
    /// carries no source-PG xmin for its head row (the mirror does not
    /// replicate it), so the xmin string is excluded; the head version
    /// and every retired version/commit/path must still match exactly.
    pub fn same_plan(&self, other: &Self) -> bool {
        self.candidate == other.candidate
            && self.now_ms == other.now_ms
            && self.retention_ms == other.retention_ms
            && self.head.0 == other.head.0
            && self.table_path == other.table_path
            && self.ttl_days == other.ttl_days
            && self.needs_reader_guard == other.needs_reader_guard
            && self.versions == other.versions
            && self.commits == other.commits
            && self.paths == other.paths
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PlanResult {
    Ready(PartitionCleanPlan),
    Skip,
    Deferred(&'static str),
}

#[derive(Debug, PartialEq, Eq)]
pub enum ApplyResult {
    Applied,
    Replan,
    Deferred(&'static str),
}

/// One partition version row as fetched for planning, from source PG or
/// from the metadata mirror. `protected` already folds in every
/// protection source the caller applies (pinned, IVM cursor/pending
/// protections); the builder only interprets the flag.
pub struct VersionRow {
    pub number: i32,
    pub timestamp: Option<i64>,
    pub snapshot: Vec<Uuid>,
    pub op: String,
    pub protected: bool,
}

/// One referenced commit as fetched for planning: every distinct file
/// path it touches (`paths`) and the subset that stays live while the
/// commit is retained (`retained_paths`: non-delete ops, plus delete ops
/// of pinned commits).
pub struct CommitRow {
    pub retained_paths: BTreeSet<String>,
    pub paths: BTreeSet<String>,
    pub pinned: bool,
}

async fn has_active_readers(
    tx: &Transaction<'_>,
    table_id: &str,
    lease_check_at: Option<SystemTime>,
) -> Result<bool> {
    Ok(tx
        .query_one(
            "select exists(select 1 from index_read_lease l
              where l.expires_at > coalesce($2::timestamptz, statement_timestamp())
                and ((l.kind='snapshot' and l.index_prefix=$1)
                  or exists(select 1 from data_commit_info d
                    cross join lateral unnest(d.file_ops) f
                    cross join lateral unnest(l.data_files) p(path)
                    where d.table_id=$1
                      and regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') =
                          regexp_replace(regexp_replace(p.path,'^file:/+','/'),'^s3a://','s3://'))))",
            &[&table_id, &lease_check_at],
        )
        .await?
        .get(0))
}

async fn read_plan(
    tx: &Transaction<'_>,
    candidate: &CleanupCandidate,
    now_ms: i64,
    retention_ms: i64,
    lease_check_at: Option<SystemTime>,
) -> Result<PlanResult> {
    let table_id = &candidate.table_id;
    let part = &candidate.partition_desc;
    let ttl = candidate.kind == CleanupKind::PartitionTtl;
    let Some(table) = tx
        .query_opt(
            "select table_path, properties::jsonb->>'partition.ttl',
        jsonb_typeof(properties::jsonb->'vector_index_columns')='array'
        from table_info where table_id=$1",
            &[table_id],
        )
        .await?
    else {
        return Ok(PlanResult::Skip);
    };
    let Some(table_path) = table.get::<_, Option<String>>(0).filter(|s| !s.is_empty())
    else {
        return Ok(PlanResult::Deferred("missing table path"));
    };
    let ttl_days = table
        .get::<_, Option<String>>(1)
        .and_then(|s| s.parse::<i32>().ok())
        .filter(|n| *n >= 0);
    if ttl && ttl_days.is_none() {
        return Ok(PlanResult::Skip);
    }
    let vector = table.get::<_, Option<bool>>(2) == Some(true);
    let opt = tx
        .query_one(
            "select to_regclass('ivm.cursors') is not null,
        to_regclass('ivm.pending_versions') is not null",
            &[],
        )
        .await?;
    let mut protected = String::from("coalesce(p.pinned,true)");
    if opt.get::<_, bool>(0) {
        protected.push_str(" or exists(select 1 from ivm.cursors c where c.source_table_id=p.table_id and c.partition_desc=p.partition_desc");
        if !ttl {
            protected.push_str(" and c.last_version<=p.version");
        }
        protected.push(')');
    }
    if opt.get::<_, bool>(1) {
        protected.push_str(" or exists(select 1 from ivm.pending_versions v where v.table_id=p.table_id and v.partition_desc=p.partition_desc");
        if !ttl {
            protected.push_str(" and v.version=p.version");
        }
        protected.push(')');
    }
    let sql = format!(
        "select version,timestamp,snapshot,commit_op,({protected}),xmin::text
        from partition_info p where table_id=$1 and partition_desc=$2 order by version"
    );
    let rows = tx.query(&sql, &[table_id, part]).await?;
    let Some(last) = rows.last() else {
        return Ok(PlanResult::Skip);
    };
    let head = (last.get::<_, i32>(0), last.get::<_, String>(5));
    let mut versions = Vec::with_capacity(rows.len());
    for r in rows {
        let Some(snapshot) = r
            .try_get::<_, Option<Vec<Option<Uuid>>>>(2)?
            .and_then(|ids| ids.into_iter().collect::<Option<Vec<_>>>())
        else {
            return Ok(PlanResult::Deferred("incomplete partition snapshot"));
        };
        versions.push(VersionRow {
            number: r.get(0),
            timestamp: r.get(1),
            snapshot,
            op: r.get::<_, Option<String>>(3).unwrap_or_default(),
            protected: r.get(4),
        });
    }
    let has_uncommitted = ttl
        && tx
            .query_one(
                "select exists(select 1 from data_commit_info where table_id=$1 and partition_desc=$2 and committed is not true)",
                &[table_id, part],
            )
            .await?
            .get::<_, bool>(0);
    let active_readers =
        vector && has_active_readers(tx, table_id, lease_check_at).await?;
    let ids: Vec<_> = versions
        .iter()
        .flat_map(|v| v.snapshot.iter().copied())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut commits = BTreeMap::new();
    let mut commits_incomplete: Option<&'static str> = None;
    for r in tx
        .query(
            "select commit_id, pinned, committed and file_ops is not null,
        array(select distinct f.path from unnest(file_ops) f),
        array(select distinct f.path from unnest(file_ops) f
              where f.file_op is distinct from 'del' or pinned is not false)
        from data_commit_info
        where table_id=$1 and partition_desc=$2 and commit_id=any($3)",
            &[table_id, part, &ids],
        )
        .await?
    {
        if r.get::<_, Option<bool>>(2) != Some(true) {
            commits_incomplete.get_or_insert("incomplete referenced commit");
            continue;
        }
        let paths = r.try_get::<_, Vec<Option<String>>>(3)?;
        let Some(paths) = paths.into_iter().collect::<Option<BTreeSet<_>>>() else {
            commits_incomplete.get_or_insert("missing file path");
            continue;
        };
        if paths.contains("") {
            commits_incomplete.get_or_insert("empty file path");
            continue;
        }
        commits.insert(
            r.get::<_, Uuid>(0),
            CommitRow {
                retained_paths: r.try_get::<_, Vec<String>>(4)?.into_iter().collect(),
                pinned: r.get::<_, Option<bool>>(1).unwrap_or(true),
                paths,
            },
        );
    }
    Ok(build_partition_clean_plan(
        candidate,
        now_ms,
        retention_ms,
        Some(table_path),
        ttl_days,
        vector,
        active_readers,
        head,
        versions,
        has_uncommitted,
        commits,
        commits_incomplete,
    ))
}

/// The pure core of `read_plan`: given one partition's version log, its
/// referenced commits, and the protections/flags the caller folded in,
/// decide the retirement set. Shared by the source-PG planner (which
/// fetches these rows from PG) and the mirror-SQL/IVM discovery (which
/// fetches the same rows from the metadata mirror), so both paths must
/// produce identical plans on identical inputs.
///
/// `commits_incomplete` is the first fetch-level defect reason, if any;
/// a merely short `commits` map (rows absent entirely) is reported here
/// as "missing referenced commit". `active_readers` is only consulted
/// for vector tables, at the same point the PG planner checks leases.
#[allow(clippy::too_many_arguments)]
pub fn build_partition_clean_plan(
    candidate: &CleanupCandidate,
    now_ms: i64,
    retention_ms: i64,
    table_path: Option<String>,
    ttl_days: Option<i32>,
    vector: bool,
    active_readers: bool,
    head: (i32, String),
    versions: Vec<VersionRow>,
    has_uncommitted: bool,
    commits: BTreeMap<Uuid, CommitRow>,
    commits_incomplete: Option<&'static str>,
) -> PlanResult {
    let ttl = candidate.kind == CleanupKind::PartitionTtl;
    if ttl && ttl_days.is_none() {
        return PlanResult::Skip;
    }
    let Some(table_path) = table_path.filter(|s| !s.is_empty()) else {
        return PlanResult::Deferred("missing table path");
    };
    if ttl {
        let cutoff = now_ms.saturating_sub(i64::from(ttl_days.unwrap()) * 86_400_000);
        if versions
            .iter()
            .any(|v| v.timestamp.is_none_or(|t| t > cutoff))
        {
            return PlanResult::Skip;
        }
        if has_uncommitted {
            return PlanResult::Deferred("uncommitted partition write");
        }
        if versions.iter().any(|v| v.protected) {
            return PlanResult::Deferred("protected partition");
        }
    }
    // A replacement row stays an anchor when the publisher carried concurrent
    // appends into its snapshot: those appends follow the replacement commit
    // and the retained set below keeps their commits and files.
    let is_anchor = |v: &VersionRow| {
        !v.snapshot.is_empty()
            && matches!(v.op.as_str(), "UpdateCommit" | "CompactionCommit")
    };
    let anchor = versions.iter().rev().find(|v| is_anchor(v));
    if !ttl && anchor.and_then(|v| v.timestamp).is_none() {
        return PlanResult::Skip;
    }
    let cutoff = now_ms.saturating_sub(retention_ms);
    let selected: BTreeSet<_> = versions
        .iter()
        .filter(|v| {
            ttl || (!v.protected
                && anchor.is_some_and(|a| {
                    v.number < a.number
                        && v.timestamp
                            .zip(a.timestamp)
                            .is_some_and(|(t, b)| t < cutoff && t < b)
                }))
        })
        .map(|v| v.number)
        .collect();
    if selected.is_empty() {
        return PlanResult::Skip;
    }
    if vector && active_readers {
        return PlanResult::Deferred("active reader");
    }
    if let Some(reason) = commits_incomplete {
        return PlanResult::Deferred(reason);
    }
    let ids: Vec<_> = versions
        .iter()
        .flat_map(|v| v.snapshot.iter().copied())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if commits.len() != ids.len() {
        return PlanResult::Deferred("missing referenced commit");
    }
    if ttl && commits.values().any(|c| c.pinned) {
        return PlanResult::Deferred("pinned commit");
    }
    let retained: BTreeSet<_> = versions
        .iter()
        .filter(|v| !selected.contains(&v.number))
        .flat_map(|v| v.snapshot.iter().copied())
        .chain(commits.iter().filter(|(_, c)| c.pinned).map(|(id, _)| *id))
        .collect();
    let kept_paths: BTreeSet<_> = retained
        .iter()
        .flat_map(|id| commits[id].retained_paths.iter())
        .collect();
    // Leveled compaction already registers replaced paths. Only histories
    // before an old-format replacement (or UpdateCommit) need file cleanup.
    let switch = versions
        .iter()
        .filter(|v| {
            is_anchor(v)
                && (v.op == "UpdateCommit"
                    || commits[&v.snapshot[0]]
                        .paths
                        .iter()
                        .all(|p| p.contains("compact_")))
        })
        .map(|v| v.number)
        .max();
    let paths: BTreeSet<_> = versions
        .iter()
        .filter(|v| {
            selected.contains(&v.number) && (ttl || switch.is_some_and(|s| v.number < s))
        })
        .flat_map(|v| &v.snapshot)
        .filter(|id| !retained.contains(*id))
        .flat_map(|id| &commits[id].paths)
        .filter(|p| !kept_paths.contains(p))
        .cloned()
        .collect();
    if !ttl && !paths.is_empty() && kept_paths.is_empty() {
        return PlanResult::Deferred("empty retained file list");
    }
    PlanResult::Ready(PartitionCleanPlan {
        candidate: candidate.clone(),
        now_ms,
        retention_ms,
        head,
        table_path,
        ttl_days: if ttl { ttl_days } else { None },
        needs_reader_guard: vector,
        versions: selected.into_iter().collect(),
        commits: ids
            .into_iter()
            .filter(|id| !retained.contains(id))
            .collect(),
        paths: paths.into_iter().collect(),
    })
}

async fn scan_candidates(
    db: &tokio_postgres::Client,
    now_ms: i64,
    retention_ms: i64,
    ttl_enabled: bool,
    include_mirror_namespace: bool,
) -> Result<Vec<CleanupCandidate>> {
    if retention_ms < 0 {
        return Err(LakeSoulMetaDataError::Internal(
            "negative cleanup retention".into(),
        ));
    }
    let cutoff = now_ms.saturating_sub(retention_ms);
    // Coarse discovery only. read_plan checks the replacement snapshot,
    // protections and live references before a candidate can be applied.
    let rows = db.query(
        "with stats as (
            select table_id, partition_desc, min(timestamp) as oldest,
                   max(timestamp) as latest, count(*) = count(timestamp) as times_known,
                   max(timestamp) filter (where commit_op in ('CompactionCommit','UpdateCommit')) as replaced
            from partition_info group by table_id, partition_desc
         ), policies as (
            select table_id, case
                when not $3::boolean then null
                when (properties->>'partition.ttl') ~ '^-0+$' then 0
                else substring(properties->>'partition.ttl' from '^[+]?0*([0-9]{1,10})$')::bigint
                end as ttl_days
            from table_info
            where $4::boolean or table_namespace <> 'lakesoul_meta'
         ), candidates as (
            select s.table_id, s.partition_desc, 'history' as kind
            from stats s join policies p using (table_id)
            where s.oldest < $1 and s.oldest < s.replaced
            union all
            select s.table_id, s.partition_desc, 'ttl' as kind
            from stats s join policies p using (table_id)
            where $3 and s.times_known and p.ttl_days <= 2147483647
              and s.latest::numeric + p.ttl_days * 86400000 <= $2::bigint
         )
         select table_id, partition_desc, kind from candidates
         order by table_id, partition_desc, kind",
        &[&cutoff, &now_ms, &ttl_enabled, &include_mirror_namespace],
    ).await?;
    rows.into_iter()
        .map(|row| {
            let kind = match row.try_get::<_, &str>(2)? {
                "history" => CleanupKind::History,
                "ttl" => CleanupKind::PartitionTtl,
                other => {
                    return Err(LakeSoulMetaDataError::Internal(format!(
                        "unknown cleanup kind {other}"
                    )));
                }
            };
            Ok(CleanupCandidate {
                table_id: row.try_get(0)?,
                partition_desc: row.try_get(1)?,
                kind,
            })
        })
        .collect()
}

impl MetaDataClient {
    pub async fn scan_partition_cleanup_candidates(
        &self,
        now_ms: i64,
        retention_ms: i64,
        ttl_enabled: bool,
        include_mirror_namespace: bool,
    ) -> Result<Vec<CleanupCandidate>> {
        let pool = self.pooled_client().lock().await.clone();
        let conn = pool.get(QueryType::RW).await?;
        scan_candidates(
            &conn,
            now_ms,
            retention_ms,
            ttl_enabled,
            include_mirror_namespace,
        )
        .await
    }

    pub async fn plan_partition_cleanup(
        &self,
        candidate: &CleanupCandidate,
        now_ms: i64,
        retention_ms: i64,
    ) -> Result<PlanResult> {
        if retention_ms < 0 {
            return Err(LakeSoulMetaDataError::Internal(
                "negative cleanup retention".into(),
            ));
        }
        let pool = self.pooled_client().lock().await.clone();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .read_only(true)
            .isolation_level(IsolationLevel::RepeatableRead)
            .start()
            .await?;
        let result = read_plan(&tx, candidate, now_ms, retention_ms, None).await?;
        tx.commit().await?;
        Ok(result)
    }

    pub async fn apply_partition_cleanup(
        &self,
        plan: &PartitionCleanPlan,
    ) -> Result<ApplyResult> {
        let pool = self.pooled_client().lock().await.clone();
        let mut conn = pool.get(QueryType::RW).await?;
        apply_transaction(&mut conn, plan).await
    }
}

async fn apply_transaction(
    db: &mut tokio_postgres::Client,
    plan: &PartitionCleanPlan,
) -> Result<ApplyResult> {
    let tx = db
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    let result = match apply(&tx, plan).await {
        Err(LakeSoulMetaDataError::PostgresError(e))
            if e.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE) =>
        {
            tx.rollback().await?;
            return Ok(ApplyResult::Deferred("metadata writer active"));
        }
        other => other?,
    };
    tx.commit().await?;
    Ok(result)
}

async fn apply(tx: &Transaction<'_>, plan: &PartitionCleanPlan) -> Result<ApplyResult> {
    let key = &plan.candidate;
    // Row-locking the previous head does not prevent a JVM writer inserting
    // head+1. Hold these locks only for metadata revalidation/publication,
    // never for object-store IO. Back off immediately behind active writers.
    // Cap each lock wait, including lease updates and discard conflicts.
    // Keep a shorter timeout already imposed on this session.
    tx.query_one(
        "select set_config('lock_timeout',
            least(coalesce(nullif(setting::bigint, 0), 1000), 1000)::text, true)
         from pg_settings where name='lock_timeout'",
        &[],
    )
    .await?;
    tx.batch_execute(
        "lock table partition_info, data_commit_info in share row exclusive mode nowait",
    )
    .await?;
    if tx
        .query_opt(
            "select table_id from table_info where table_id=$1 for share nowait",
            &[&key.table_id],
        )
        .await?
        .is_none()
    {
        return Ok(ApplyResult::Replan);
    }
    let ivm=tx.query_one("select to_regclass('ivm.cursors') is not null, to_regclass('ivm.pending_versions') is not null",&[]).await?;
    if ivm.get::<_, bool>(0) {
        tx.batch_execute("lock table ivm.cursors in share mode nowait")
            .await?;
    }
    if ivm.get::<_, bool>(1) {
        tx.batch_execute("lock table ivm.pending_versions in share mode nowait")
            .await?;
    }
    let lease_check_at = if plan.needs_reader_guard {
        let acquired:bool=tx.query_one("select pg_try_advisory_xact_lock(hashtextextended('lakesoul:data:retention',73409521))",&[]).await?.get(0);
        if !acquired {
            return Ok(ApplyResult::Deferred("reader acquisition in progress"));
        }
        // Use one instant on both sides of the expiry boundary. A renewal
        // either conflicts with the sweep or its old lease still counts as live.
        let at: SystemTime = tx
            .query_one("select clock_timestamp()", &[])
            .await?
            .try_get(0)?;
        tx.execute(
            "delete from index_read_lease where expires_at <= $1",
            &[&at],
        )
        .await?;
        Some(at)
    } else {
        None
    };
    match read_plan(tx, key, plan.now_ms, plan.retention_ms, lease_check_at).await? {
        PlanResult::Ready(current) if plan.same_plan(&current) => {}
        PlanResult::Deferred(reason) => return Ok(ApplyResult::Deferred(reason)),
        _ => return Ok(ApplyResult::Replan),
    }
    tx.execute("insert into discard_compressed_file_info(file_path,table_path,partition_desc,timestamp,t_date)
        select path,$1,$2,floor(extract(epoch from statement_timestamp())*1000)::bigint,statement_timestamp()::date
        from unnest($3::text[]) p(path) on conflict(file_path) do nothing",
        &[&plan.table_path,&key.partition_desc,&plan.paths]).await?;
    tx.execute("delete from partition_info where table_id=$1 and partition_desc=$2 and version=any($3)",
        &[&key.table_id,&key.partition_desc,&plan.versions]).await?;
    tx.execute("delete from data_commit_info where table_id=$1 and partition_desc=$2 and commit_id=any($3)",
        &[&key.table_id,&key.partition_desc,&plan.commits]).await?;
    Ok(ApplyResult::Applied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
    use tokio_postgres::Client;

    async fn fixture() -> Result<Client> {
        let url = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
        let (db, connection) =
            tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        db.batch_execute(r#"
            create temp table table_info(table_id text, table_path text, properties jsonb, table_namespace text default 'default');
            create temp table partition_info(table_id text, partition_desc text, version int,
                timestamp bigint, snapshot uuid[], commit_op text, pinned bool default false);
            create temp table data_commit_info(table_id text, partition_desc text,
                commit_id uuid, file_ops public.data_file_op[], committed bool default true,
                pinned bool default false);
            create temp table discard_compressed_file_info(file_path text primary key,
                table_path text, partition_desc text, timestamp bigint, t_date date);
            create temp table index_read_lease(kind text, index_prefix text,
                data_files text[], expires_at timestamptz);
            insert into table_info values ('cleanup-test','file:///tmp/cleanup-test','{"partition.ttl":"1"}');
            insert into data_commit_info(table_id,partition_desc,commit_id,file_ops) values
              ('cleanup-test','p','00000000-0000-0000-0000-000000000001',
                array[row('old','add',10,'')::public.data_file_op,row('shared','add',10,'')::public.data_file_op]),
              ('cleanup-test','p','00000000-0000-0000-0000-000000000002',
                array[row('shared','add',10,'')::public.data_file_op,row('new','add',10,'')::public.data_file_op,row('old','del',10,'')::public.data_file_op]);
            insert into partition_info(table_id,partition_desc,version,timestamp,snapshot,commit_op)
            select table_id, partition_desc, row_number() over(order by commit_id)::int, 1+(row_number() over(order by commit_id)),
                array[commit_id], case when right(commit_id::text,1)='1' then 'AppendCommit' else 'UpdateCommit' end
            from data_commit_info;
        "#).await?;
        Ok(db)
    }

    #[tokio::test]
    async fn pg_scan_emits_history_and_optional_ttl_candidates() -> Result<()> {
        let db = fixture().await?;
        let history = CleanupCandidate {
            table_id: "cleanup-test".into(),
            partition_desc: "p".into(),
            kind: CleanupKind::History,
        };
        let ttl = CleanupCandidate {
            kind: CleanupKind::PartitionTtl,
            ..history.clone()
        };
        let now = 86_400_003;
        assert_eq!(
            scan_candidates(&db, now, 100, false, false).await?,
            std::slice::from_ref(&history)
        );
        assert_eq!(
            scan_candidates(&db, now - 1, 100, true, false).await?,
            std::slice::from_ref(&history)
        );
        assert_eq!(
            scan_candidates(&db, now, 100, true, false).await?,
            [history, ttl]
        );
        db.execute("update table_info set table_namespace='lakesoul_meta'", &[])
            .await?;
        assert!(
            scan_candidates(&db, now, 100, true, false)
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn negative_zero_ttl_is_due_in_scan_and_plan() -> Result<()> {
        let mut db = fixture().await?;
        db.execute(
            r#"update table_info set properties='{"partition.ttl":"-0"}'"#,
            &[],
        )
        .await?;
        let candidates = scan_candidates(&db, 3, 100, true, false).await?;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].kind, CleanupKind::PartitionTtl);
        let tx = db.transaction().await?;
        assert!(matches!(
            read_plan(&tx, &candidates[0], 3, 100, None).await?,
            PlanResult::Ready(_)
        ));
        tx.rollback().await?;
        Ok(())
    }

    async fn plan(db: &mut Client, kind: CleanupKind) -> Result<PlanResult> {
        let tx = db.transaction().await?;
        let key = CleanupCandidate {
            table_id: "cleanup-test".into(),
            partition_desc: "p".into(),
            kind,
        };
        let result = read_plan(&tx, &key, 90_000_000, 100, None).await?;
        tx.commit().await?;
        Ok(result)
    }

    #[tokio::test]
    async fn history_anchors_on_replacement_with_carried_appends() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            r#"insert into data_commit_info(table_id,partition_desc,commit_id,file_ops) values
                  ('cleanup-test','p','00000000-0000-0000-0000-000000000003',
                    array[row('late','add',10,'')::public.data_file_op]);
               update data_commit_info
                 set file_ops = array[row('compact_2','add',10,'')::public.data_file_op]
                 where commit_id='00000000-0000-0000-0000-000000000002';
               update partition_info
                 set snapshot=array['00000000-0000-0000-0000-000000000002'::uuid,
                                '00000000-0000-0000-0000-000000000003'::uuid],
                     commit_op='CompactionCommit'
                 where version=2;
               insert into partition_info(table_id,partition_desc,version,timestamp,snapshot,commit_op)
                 values ('cleanup-test','p',3,4,
                         array['00000000-0000-0000-0000-000000000002'::uuid,
                               '00000000-0000-0000-0000-000000000003'::uuid],
                         'AppendCommit');"#,
        )
        .await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan")
        };
        assert_eq!(plan.versions(), &[1]);
        assert_eq!(plan.commits(), &[Uuid::from_u128(1)]);
        assert_eq!(plan.paths(), &["old".to_string(), "shared".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn history_keeps_reused_file_and_duplicate_apply_replans() -> Result<()> {
        let mut db = fixture().await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan")
        };
        assert_eq!(plan.versions(), &[1]);
        assert_eq!(plan.commits(), &[Uuid::from_u128(1)]);
        assert_eq!(plan.paths(), &["old".to_string()]);
        let tx = db.transaction().await?;
        assert_eq!(apply(&tx, &plan).await?, ApplyResult::Applied);
        tx.commit().await?;
        let row = db
            .query_one(
                "select (select array_agg(version) from partition_info),
            (select array_agg(commit_id) from data_commit_info),
            (select array_agg(file_path) from discard_compressed_file_info)",
                &[],
            )
            .await?;
        assert_eq!(row.get::<_, Vec<i32>>(0), [2]);
        assert_eq!(row.get::<_, Vec<Uuid>>(1), [Uuid::from_u128(2)]);
        assert_eq!(row.get::<_, Vec<String>>(2), ["old"]);
        let tx = db.transaction().await?;
        assert_eq!(apply(&tx, &plan).await?, ApplyResult::Replan);
        tx.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    async fn history_defers_on_active_vector_reader() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            r#"update table_info set properties='{"vector_index_columns":["v"]}';
               insert into index_read_lease(kind,index_prefix,data_files,expires_at)
               values ('snapshot','cleanup-test','{}'::text[], now() + interval '1 hour');"#,
        )
        .await?;
        let tx = db.transaction().await?;
        let key = CleanupCandidate {
            table_id: "cleanup-test".into(),
            partition_desc: "p".into(),
            kind: CleanupKind::History,
        };
        assert_eq!(
            read_plan(&tx, &key, 90_000_000, 100, None).await?,
            PlanResult::Deferred("active reader")
        );
        tx.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    async fn apply_rechecks_active_vector_reader_under_lock() -> Result<()> {
        let mut db = fixture().await?;
        db.execute(
            r#"update table_info set properties='{"vector_index_columns":["v"]}'"#,
            &[],
        )
        .await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan")
        };
        db.execute(
            r#"insert into index_read_lease(kind,index_prefix,data_files,expires_at)
               values ('snapshot','cleanup-test','{}'::text[], now() + interval '1 hour')"#,
            &[],
        )
        .await?;
        for _ in 0..50 {
            let tx = db.transaction().await?;
            match apply(&tx, &plan).await {
                Ok(ApplyResult::Deferred("reader acquisition in progress")) => {
                    tx.rollback().await?;
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Ok(result) => {
                    tx.rollback().await?;
                    assert_eq!(result, ApplyResult::Deferred("active reader"));
                    return Ok(());
                }
                Err(error) => {
                    tx.rollback().await?;
                    return Err(error);
                }
            }
        }
        panic!("advisory lock stayed busy");
    }

    #[tokio::test]
    async fn apply_sweeps_expired_vector_reader_lease() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            r#"update table_info set properties='{"vector_index_columns":["v"]}';
               insert into index_read_lease(kind,index_prefix,data_files,expires_at)
               values ('snapshot','cleanup-test','{}'::text[], now() - interval '1 hour');"#,
        )
        .await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan")
        };
        for _ in 0..50 {
            let tx = db.transaction().await?;
            match apply(&tx, &plan).await {
                Ok(ApplyResult::Deferred("reader acquisition in progress")) => {
                    tx.rollback().await?;
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Ok(ApplyResult::Applied) => {
                    tx.commit().await?;
                    let leases: i64 = db
                        .query_one("select count(*) from index_read_lease", &[])
                        .await?
                        .get(0);
                    assert_eq!(leases, 0, "expired lease must be swept");
                    return Ok(());
                }
                Ok(result) => {
                    tx.rollback().await?;
                    panic!("unexpected apply result: {result:?}");
                }
                Err(error) => {
                    tx.rollback().await?;
                    return Err(error);
                }
            }
        }
        panic!("advisory lock stayed busy");
    }

    #[tokio::test]
    async fn lease_expiring_between_sweep_and_probe_defers_history() -> Result<()> {
        let mut db = fixture().await?;
        db.execute(
            r#"update table_info set properties='{"vector_index_columns":["v"]}'"#,
            &[],
        )
        .await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan");
        };
        // Make the lease expire after the sweep's cutoff, before read_plan.
        // The statement trigger fires even when the sweep deletes zero rows.
        db.batch_execute("
            insert into index_read_lease values ('snapshot','cleanup-test','{}',now()+interval '1 hour');
            create function pg_temp.expire_after_sweep() returns trigger language plpgsql as $$
            begin
                update index_read_lease set expires_at=clock_timestamp();
                return null;
            end $$;
            create trigger expire_after_sweep after delete on index_read_lease
            for each statement execute function pg_temp.expire_after_sweep();
        ").await?;
        // Serialize with other tests using the global retention lock.
        let tx = db.transaction().await?;
        tx.query_one("select pg_advisory_xact_lock(hashtextextended('lakesoul:data:retention',73409521))", &[]).await?;
        assert_eq!(
            apply(&tx, &plan).await?,
            ApplyResult::Deferred("active reader")
        );
        tx.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    async fn discard_insert_lock_timeout_defers_and_rolls_back() -> Result<()> {
        let mut db = fixture().await?;
        let PlanResult::Ready(plan) = plan(&mut db, CleanupKind::History).await? else {
            panic!("expected history plan");
        };
        let (mut blocker, connection) = tokio_postgres::connect(
            &pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?,
            tokio_postgres::NoTls,
        )
        .await?;
        tokio::spawn(connection);
        let pid: i32 = db.query_one("select pg_backend_pid()", &[]).await?.get(0);
        let lock = blocker.transaction().await?;
        lock.query_one("select pg_advisory_xact_lock(29762,$1)", &[&pid])
            .await?;
        // Inject contention at the discard INSERT without touching shared metadata.
        db.batch_execute(
            "
            set lock_timeout=0;
            create function pg_temp.block_insert() returns trigger language plpgsql as $$
            begin
                perform pg_advisory_xact_lock(29762, pg_backend_pid());
                return new;
            end $$;
            create trigger block_insert before insert on discard_compressed_file_info
            for each row execute function pg_temp.block_insert();
        ",
        )
        .await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            apply_transaction(&mut db, &plan),
        )
        .await
        .expect("apply did not bound the lock wait")?;
        assert!(matches!(result, ApplyResult::Deferred(_)));
        lock.rollback().await?;
        assert_eq!(
            db.query_one("show lock_timeout", &[])
                .await?
                .get::<_, String>(0),
            "0"
        );
        assert_eq!(
            apply_transaction(&mut db, &plan).await?,
            ApplyResult::Applied
        );
        Ok(())
    }

    #[tokio::test]
    async fn ttl_rechecks_policy_and_new_partition_activity_before_apply() -> Result<()> {
        let mut db = fixture().await?;
        let PlanResult::Ready(ttl) = plan(&mut db, CleanupKind::PartitionTtl).await?
        else {
            panic!("expected TTL plan")
        };
        assert_eq!(ttl.versions(), &[1, 2]);
        assert_eq!(
            ttl.paths(),
            &["new".to_string(), "old".to_string(), "shared".to_string()]
        );
        let tx = db.transaction().await?;
        tx.execute("update table_info set properties='{}'", &[])
            .await?;
        assert_eq!(apply(&tx, &ttl).await?, ApplyResult::Replan);
        tx.rollback().await?;
        let tx = db.transaction().await?;
        tx.execute("insert into partition_info select table_id,partition_desc,3,89999999,snapshot,'AppendCommit',false from partition_info where version=2",&[]).await?;
        assert_eq!(apply(&tx, &ttl).await?, ApplyResult::Replan);
        tx.rollback().await?;
        let tx = db.transaction().await?;
        assert_eq!(apply(&tx, &ttl).await?, ApplyResult::Applied);
        assert_eq!(
            tx.query_one("select count(*) from partition_info", &[])
                .await?
                .get::<_, i64>(0),
            0
        );
        assert_eq!(
            tx.query_one("select count(*) from discard_compressed_file_info", &[])
                .await?
                .get::<_, i64>(0),
            3
        );
        tx.rollback().await?;
        Ok(())
    }

    #[tokio::test]
    async fn missing_file_ops_and_pinned_partition_defer_cleanup() -> Result<()> {
        let mut db = fixture().await?;
        db.execute("update partition_info set pinned=true where version=2", &[])
            .await?;
        assert!(matches!(
            plan(&mut db, CleanupKind::PartitionTtl).await?,
            PlanResult::Deferred(_)
        ));
        db.execute("update data_commit_info set file_ops=null", &[])
            .await?;
        assert!(matches!(
            plan(&mut db, CleanupKind::History).await?,
            PlanResult::Deferred(_)
        ));
        Ok(())
    }
}
