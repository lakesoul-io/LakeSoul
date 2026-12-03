// SPDX-License-Identifier: Apache-2.0

//! Source-PG discard queue. The caller supplies object deletion so that a
//! database acknowledgement can only follow a completed file + sidecar delete.

use std::collections::{HashMap, HashSet};
use std::future::Future;

use tokio_postgres::{Client, Transaction};

use crate::{LakeSoulMetaDataError, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscardCursor {
    pub timestamp_ms: i64,
    pub path: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PathDecision {
    WouldDelete,
    Protected(String),
    Deleted,
    Changed,
    Failed(String),
}

#[derive(Debug)]
pub struct DiscardPageResult {
    /// None at end of scan. Resume at the beginning on the next sweep.
    pub next: Option<DiscardCursor>,
    pub results: Vec<(String, PathDecision)>,
}

struct DiscardRow {
    cursor: DiscardCursor,
    generation: String,
    owners: Vec<String>,
    vector: bool,
}

async fn assess_discard(
    tx: &Transaction<'_>,
    rows: &[DiscardRow],
    cutoff: i64,
) -> Result<HashMap<String, String>> {
    let paths: Vec<_> = rows.iter().map(|r| r.cursor.path.clone()).collect();
    // Unknown or shared table paths require a global protection probe.
    let owners: Option<Vec<_>> = rows
        .iter()
        .map(|r| match r.owners.as_slice() {
            [owner] => Some(owner.clone()),
            _ => None,
        })
        .collect();
    let ivm = tx
        .query_one(
            "select to_regclass('ivm.cursors') is not null,
                to_regclass('ivm.pending_versions') is not null",
            &[],
        )
        .await?;
    // A version with no recorded time is still retained: its snapshot
    // identifies exactly which paths must survive, without deferring the
    // whole table.
    let mut retained = String::from(
        "pi.pinned or pi.timestamp is null or pi.timestamp >= $2 or pi.version = (
             select max(h.version) from partition_info h
             where (h.table_id,h.partition_desc) = (pi.table_id,pi.partition_desc))",
    );
    if ivm.get::<_, bool>(0) {
        retained.push_str(
            " or exists (select 1 from ivm.cursors c
            where (c.source_table_id,c.partition_desc) = (pi.table_id,pi.partition_desc)
              and c.last_version <= pi.version)",
        );
    }
    if ivm.get::<_, bool>(1) {
        retained.push_str(" or exists (select 1 from ivm.pending_versions v
            where (v.table_id,v.partition_desc,v.version) = (pi.table_id,pi.partition_desc,pi.version))");
    }
    // Match commit paths and discard paths after normalizing file:/ and
    // s3a:/s3: spellings. Return the discard path as the key, not the commit
    // path, so the caller can match protection to the queue row.
    let sql = format!(
        "with wanted as (
          select path, regexp_replace(regexp_replace(path,'^file:/+','/'),'^s3a://','s3://') as canonical
          from unnest($1::text[]) p(path)
        ), retained as (
          select pi.table_id, pi.partition_desc, pi.snapshot from partition_info pi
          where ($3::text[] is null or pi.table_id = any($3)) and ({retained})
        ), refs as (
          select r.table_id, d.commit_id, d.file_ops from retained r
          cross join lateral unnest(r.snapshot) ref(id)
          left join data_commit_info d on (d.table_id,d.partition_desc,d.commit_id)
                                      = (r.table_id,r.partition_desc,ref.id)
        )
        select w.path, 'pinned commit' from wanted w
        where exists (
          select 1 from data_commit_info d
          cross join lateral unnest(d.file_ops) f
          where d.pinned and ($3::text[] is null or d.table_id = any($3))
            and regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') = w.canonical
        )
        union
        select w.path, 'retained snapshot' from wanted w
        where exists (
          select 1 from refs
          cross join lateral unnest(refs.file_ops) f
          where f.file_op = 'add'
            and regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') = w.canonical
        )
        union
        select null::text, table_id from refs where commit_id is null or file_ops is null
        union
        select null::text, table_id from retained where snapshot is null"
    );
    let mut protected = HashMap::new();
    let mut incomplete = HashSet::<String>::new();
    for row in tx.query(&sql, &[&paths, &cutoff, &owners]).await? {
        if let Some(path) = row.get::<_, Option<String>>(0) {
            protected.insert(path, row.get(1));
        } else {
            incomplete.insert(row.get(1));
        }
    }
    for row in rows {
        // Missing metadata cannot identify the paths that it would protect.
        if !incomplete.is_empty()
            && (row.owners.len() != 1 || incomplete.contains(&row.owners[0]))
        {
            protected.insert(
                row.cursor.path.clone(),
                "incomplete retained snapshot".into(),
            );
        }
    }
    Ok(protected)
}

/// Called under the retention lock shared with snapshot acquisition. Expiring
/// leases by DELETE synchronizes with concurrent heartbeats.
async fn assess_readers(
    tx: &Transaction<'_>,
    candidates: &[&DiscardRow],
    shadow: bool,
) -> Result<HashMap<String, String>> {
    let paths: Vec<_> = candidates.iter().map(|r| r.cursor.path.as_str()).collect();
    let owners: Option<Vec<_>> = candidates
        .iter()
        .map(|r| match r.owners.as_slice() {
            [owner] => Some(owner.as_str()),
            _ => None,
        })
        .collect();
    if !shadow {
        tx.query_one("select pg_advisory_xact_lock(hashtextextended('lakesoul:data:retention',73409521))", &[]).await?;
        tx.execute(
            "delete from index_read_lease where expires_at <= clock_timestamp()",
            &[],
        )
        .await?;
    }
    // Use the same statement snapshot to classify paths and write their fences.
    // A pin committed since the discard probe must win over retirement.
    let fences = if shadow {
        ""
    } else {
        ", fences as (
            insert into index_drop(kind,index_prefix,reason)
            select 'data_file',canonical,'original data cleanup retirement fence'
            from decisions where reason is null on conflict(kind,index_prefix) do nothing
        )"
    };
    let rows = tx.query(&format!("with wanted as (
            select path, regexp_replace(regexp_replace(path,'^file:/+','/'),'^s3a://','s3://') as canonical
            from unnest($1::text[]) p(path)
        ), decisions as materialized (
            select w.*, case
                when exists (select 1 from index_read_lease l cross join lateral unnest(l.data_files) f(path)
                    where l.expires_at > clock_timestamp() and
                    regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') = w.canonical)
                    then 'active reader'
                when exists (select 1 from data_commit_info d cross join lateral unnest(d.file_ops) f
                    where d.pinned and ($2::text[] is null or d.table_id = any($2)) and
                    regexp_replace(regexp_replace(f.path,'^file:/+','/'),'^s3a://','s3://') = w.canonical)
                    then 'pinned commit'
            end as reason from wanted w
        ){fences}
        select path, reason from decisions where reason is not null"),
        &[&paths, &owners]).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

async fn read_page(
    tx: &Transaction<'_>,
    cutoff_ms: i64,
    after: Option<&DiscardCursor>,
    limit: usize,
    fetch: i64,
) -> Result<(Vec<DiscardRow>, bool)> {
    let base = "select d.file_path,d.timestamp,d.xmin::text,
        array(select t.table_id from table_info t where t.table_path=d.table_path order by t.table_id),
        exists(select 1 from table_info t where t.table_path=d.table_path
            and jsonb_typeof(t.properties::jsonb->'vector_index_columns')='array')
        from discard_compressed_file_info d where d.timestamp <= $1";
    let order = " order by d.timestamp,d.file_path limit $2";
    let page = match after {
        Some(c) => {
            tx.query(
                &format!("{base} and (d.timestamp,d.file_path) > ($3,$4){order}"),
                &[&cutoff_ms, &fetch, &c.timestamp_ms, &c.path],
            )
            .await?
        }
        None => {
            tx.query(&format!("{base}{order}"), &[&cutoff_ms, &fetch])
                .await?
        }
    };
    let more = page.len() > limit;
    let rows: Vec<_> = page
        .into_iter()
        .take(limit)
        .map(|r| DiscardRow {
            cursor: DiscardCursor {
                path: r.get(0),
                timestamp_ms: r.get(1),
            },
            generation: r.get(2),
            owners: r.get(3),
            vector: r.get(4),
        })
        .collect();
    Ok((rows, more))
}

async fn assess_page(
    db: &mut Client,
    cutoff_ms: i64,
    after: Option<&DiscardCursor>,
    limit: usize,
    shadow: bool,
) -> Result<(
    Vec<DiscardRow>,
    Option<DiscardCursor>,
    HashMap<String, String>,
)> {
    let fetch = i64::try_from(limit)
        .ok()
        .filter(|n| *n > 0)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| {
            LakeSoulMetaDataError::Internal("invalid discard page size".into())
        })?;

    // Phase 1: read one page and decide what is still protected. Vector-index
    // tables retire their reader leases here; committing the fences before the
    // physical delete is what keeps a new reader out.
    let tx = db
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .read_only(shadow)
        .start()
        .await?;
    let (rows, more) = read_page(&tx, cutoff_ms, after, limit, fetch).await?;
    let next = rows.last().filter(|_| more).map(|r| r.cursor.clone());

    if rows.is_empty() {
        tx.commit().await?;
        return Ok((rows, next, HashMap::new()));
    }
    let mut protected = assess_discard(&tx, &rows, cutoff_ms).await?;
    let vector_candidates: Vec<_> = rows
        .iter()
        .filter(|r| r.vector && !protected.contains_key(&r.cursor.path))
        .collect();
    if !vector_candidates.is_empty() {
        protected.extend(assess_readers(&tx, &vector_candidates, shadow).await?);
    }
    // Fences and the expired-lease sweep must survive even when the later
    // delete or acknowledgement fails; the queue row is retried next sweep.
    tx.commit().await?;

    Ok((rows, next, protected))
}

pub async fn preview_discard_batch(
    db: &mut Client,
    cutoff_ms: i64,
    after: Option<&DiscardCursor>,
    limit: usize,
) -> Result<DiscardPageResult> {
    let (rows, next, mut protected) =
        assess_page(db, cutoff_ms, after, limit, true).await?;
    Ok(DiscardPageResult {
        next,
        results: rows
            .into_iter()
            .map(|r| {
                let path = r.cursor.path;
                let decision = protected
                    .remove(&path)
                    .map_or(PathDecision::WouldDelete, PathDecision::Protected);
                (path, decision)
            })
            .collect(),
    })
}

pub async fn clean_discard_batch<F, Fut>(
    db: &mut Client,
    cutoff_ms: i64,
    after: Option<&DiscardCursor>,
    limit: usize,
    mut delete_eligible: F,
) -> Result<DiscardPageResult>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = std::result::Result<(), String>>,
{
    let (rows, next, mut protected) =
        assess_page(db, cutoff_ms, after, limit, false).await?;
    let mut results = Vec::new();
    if rows.is_empty() {
        return Ok(DiscardPageResult { next, results });
    }
    // Phase 2: lock only the rows that passed the protection check, verify they
    // are still the same rows, then delete and acknowledge. This mirrors the
    // Flink deleteBatch shape: protect, fence, delete, acknowledge. The
    // generation check covers changes to the queue row only. New snapshot,
    // pin or IVM references after phase 1 are not rechecked before deletion.
    let eligible: Vec<_> = rows
        .iter()
        .filter(|r| !protected.contains_key(&r.cursor.path))
        .map(|r| r.cursor.path.clone())
        .collect();
    let tx = db
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await?;
    let locked: HashMap<String, String> = tx
        .query(
            "select file_path,xmin::text from discard_compressed_file_info
             where file_path=any($1::text[]) order by file_path for update",
            &[&eligible],
        )
        .await?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let mut completed = Vec::new();
    for row in rows {
        let path = row.cursor.path;
        let decision = if let Some(reason) = protected.remove(&path) {
            PathDecision::Protected(reason)
        } else if locked.get(&path) != Some(&row.generation) {
            PathDecision::Changed
        } else {
            match delete_eligible(path.clone()).await {
                Ok(()) => {
                    completed.push(path.clone());
                    PathDecision::Deleted
                }
                Err(e) => PathDecision::Failed(e),
            }
        };
        results.push((path, decision));
    }
    if !completed.is_empty() {
        tx.execute(
            "delete from discard_compressed_file_info where file_path=any($1::text[])",
            &[&completed],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(DiscardPageResult { next, results })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};
    use std::future::{Ready, ready};

    // One dedicated connection per test. All writable relations, including the
    // lease and fence tables, are temporary and disappear with the connection.
    async fn fixture() -> Result<Client> {
        let config = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
        let (db, connection) =
            tokio_postgres::connect(&config, tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        db.batch_execute("
            create temp table discard_compressed_file_info (
                file_path text primary key, table_path text, timestamp bigint);
            create temp table table_info (table_id text, table_path text, properties jsonb);
            create temp table data_commit_info (table_id text, partition_desc text,
                commit_id uuid, file_ops public.data_file_op[], pinned boolean);
            create temp table partition_info (table_id text, partition_desc text,
                version int, timestamp bigint, snapshot uuid[], pinned boolean);
            create temp table index_read_lease (expires_at timestamptz, data_files text[]);
            create temp table index_drop (kind text, index_prefix text, reason text,
                primary key(kind,index_prefix));
            insert into table_info values ('discard-fixture','root','{}');
        ").await?;
        Ok(db)
    }

    fn unexpected_delete(path: String) -> Ready<std::result::Result<(), String>> {
        panic!("unexpected physical delete of {path}")
    }

    async fn remaining(db: &Client) -> Result<Vec<String>> {
        Ok(db
            .query(
                "select file_path from discard_compressed_file_info order by file_path",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    #[tokio::test]
    async fn shadow_reports_vector_leases_without_retiring_or_acknowledging() -> Result<()>
    {
        let mut db = fixture().await?;
        db.batch_execute(r#"
            update table_info set properties='{"vector_index_columns":["v"]}';
            insert into discard_compressed_file_info values ('a','root',1),('b','root',1);
            insert into index_read_lease values
                (now()+interval '1 hour',array['a']), (now()-interval '1 hour',array['b']);
        "#).await?;
        let page = preview_discard_batch(&mut db, 10, None, 2).await?;
        assert_eq!(
            page.results,
            vec![
                ("a".into(), PathDecision::Protected("active reader".into())),
                ("b".into(), PathDecision::WouldDelete),
            ]
        );
        assert_eq!(remaining(&db).await?, ["a", "b"]);
        let counts=db.query_one("select (select count(*) from index_read_lease),(select count(*) from index_drop)",&[]).await?;
        assert_eq!((counts.get::<_, i64>(0), counts.get::<_, i64>(1)), (2, 0));
        Ok(())
    }

    #[tokio::test]
    async fn protected_page_advances_and_only_completed_rows_are_acknowledged()
    -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute("
            insert into discard_compressed_file_info values
                ('a','root',10),('b','root',10),('c','root',10),('d','root',10),('new','root',11);
            insert into data_commit_info values
                ('discard-fixture','p','00000000-0000-0000-0000-000000000001',
                    array[row('a','add',1,'')::public.data_file_op],true),
                ('discard-fixture','p','00000000-0000-0000-0000-000000000002',
                    array[row('b','add',1,'')::public.data_file_op],false);
            insert into partition_info values ('discard-fixture','p',1,0,
                array['00000000-0000-0000-0000-000000000002'::uuid],false);
        ").await?;
        let page = clean_discard_batch(&mut db, 10, None, 2, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![
                ("a".into(), PathDecision::Protected("pinned commit".into())),
                (
                    "b".into(),
                    PathDecision::Protected("retained snapshot".into())
                ),
            ]
        );
        let cursor = page.next.unwrap();
        assert_eq!(cursor.path, "b");
        let page = clean_discard_batch(&mut db, 10, Some(&cursor), 2, |path| {
            ready(if path == "d" {
                Err("sidecar unavailable".to_owned())
            } else {
                Ok(())
            })
        })
        .await?;
        assert_eq!(
            page.results,
            vec![
                ("c".into(), PathDecision::Deleted),
                (
                    "d".into(),
                    PathDecision::Failed("sidecar unavailable".into())
                )
            ]
        );
        assert!(page.next.is_none());
        assert_eq!(remaining(&db).await?, ["a", "b", "d", "new"]);
        clean_discard_batch(&mut db, 10, None, 5, |path| {
            assert_eq!(path, "d");
            ready(Ok(()))
        })
        .await?;
        assert_eq!(remaining(&db).await?, ["a", "b", "new"]);
        Ok(())
    }

    #[tokio::test]
    async fn execution_fences_only_unleased_files() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(r#"
            update table_info set properties='{"vector_index_columns":["v"]}';
            insert into discard_compressed_file_info values ('s3a://bucket/a','root',1),('s3a://bucket/b','root',1);
            insert into index_read_lease values (now()+interval '1 day',array['s3://bucket/a']),
                 (now()-interval '1 day',array['s3://bucket/b']);
        "#).await?;
        let page = clean_discard_batch(&mut db, 10, None, 2, |path| {
            assert_eq!(path, "s3a://bucket/b");
            ready(Ok(()))
        })
        .await?;
        assert_eq!(
            page.results,
            vec![
                (
                    "s3a://bucket/a".into(),
                    PathDecision::Protected("active reader".into())
                ),
                ("s3a://bucket/b".into(), PathDecision::Deleted)
            ]
        );
        assert_eq!(remaining(&db).await?, ["s3a://bucket/a"]);
        let fence = db
            .query_one(
                "select index_prefix from index_drop where kind='data_file'",
                &[],
            )
            .await?;
        assert_eq!(fence.get::<_, String>(0), "s3://bucket/b");
        let counts = db.query_one("select (select count(*) from index_read_lease),
            (select count(*) from index_drop), (select count(*) from discard_compressed_file_info)", &[]).await?;
        assert_eq!(
            (
                counts.get::<_, i64>(0),
                counts.get::<_, i64>(1),
                counts.get::<_, i64>(2)
            ),
            (1, 1, 1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn protection_matches_paths_across_schemes() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            "insert into discard_compressed_file_info values
                 ('file:///tmp/retained','root',10),
                 ('s3a://bucket/pinned','root',10);
             insert into data_commit_info values
                 ('discard-fixture','p','00000000-0000-0000-0000-000000000001',
                     array[row('file:/tmp/retained','add',1,'')::public.data_file_op],false),
                 ('discard-fixture','p','00000000-0000-0000-0000-000000000002',
                     array[row('s3://bucket/pinned','add',1,'')::public.data_file_op],true);
             insert into partition_info values
                 ('discard-fixture','p',1,0,
                     array['00000000-0000-0000-0000-000000000001'::uuid],false)",
        )
        .await?;
        let page = clean_discard_batch(&mut db, 10, None, 2, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![
                (
                    "file:///tmp/retained".into(),
                    PathDecision::Protected("retained snapshot".into())
                ),
                (
                    "s3a://bucket/pinned".into(),
                    PathDecision::Protected("pinned commit".into())
                ),
            ]
        );
        assert_eq!(
            remaining(&db).await?,
            ["file:///tmp/retained", "s3a://bucket/pinned"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn pin_visible_at_retirement_prevents_fence_and_delete() -> Result<()> {
        let mut db = fixture().await?;
        // The expired-lease sweep runs after the first protection probe. Use
        // its trigger to place the pin deterministically between both probes.
        db.batch_execute(r#"
            update table_info set properties='{"vector_index_columns":["v"]}';
            insert into discard_compressed_file_info values ('s3a://bucket/a','root',1);
            insert into data_commit_info values ('discard-fixture','p',
                '00000000-0000-0000-0000-000000000001',
                array[row('s3://bucket/a','add',1,'')::public.data_file_op], false);
            insert into index_read_lease values (now()-interval '1 day',array[]::text[]);
            create function pg_temp.pin_before_retirement() returns trigger language plpgsql as
            $$begin update data_commit_info set pinned=true; return old; end$$;
            create trigger pin_before_retirement after delete on index_read_lease
                for each row execute function pg_temp.pin_before_retirement();
        "#).await?;
        let page = clean_discard_batch(&mut db, 10, None, 1, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![(
                "s3a://bucket/a".into(),
                PathDecision::Protected("pinned commit".into())
            )]
        );
        assert_eq!(remaining(&db).await?, ["s3a://bucket/a"]);
        let fences: i64 = db
            .query_one("select count(*) from index_drop", &[])
            .await?
            .get(0);
        assert_eq!(fences, 0);
        Ok(())
    }

    #[tokio::test]
    async fn missing_commit_in_latest_snapshot_defers_discard() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            "insert into discard_compressed_file_info values ('a','root',1);
            insert into partition_info values ('discard-fixture','p',2,0,
                array['00000000-0000-0000-0000-000000000001'::uuid], false)",
        )
        .await?;
        let page = clean_discard_batch(&mut db, 10, None, 1, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![(
                "a".into(),
                PathDecision::Protected("incomplete retained snapshot".into())
            )]
        );
        assert_eq!(remaining(&db).await?, ["a"]);
        Ok(())
    }

    #[tokio::test]
    async fn retained_commit_with_null_file_ops_defers_discard_until_ops_are_known()
    -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            "insert into discard_compressed_file_info values ('a','root',1);
             insert into data_commit_info values ('discard-fixture','p',
                 '00000000-0000-0000-0000-000000000001', null, false);
             insert into partition_info values ('discard-fixture','p',2,0,
                 array['00000000-0000-0000-0000-000000000001'::uuid], false)",
        )
        .await?;
        let page = clean_discard_batch(&mut db, 10, None, 1, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![(
                "a".into(),
                PathDecision::Protected("incomplete retained snapshot".into())
            )]
        );
        assert_eq!(remaining(&db).await?, ["a"]);

        db.execute(
            "update data_commit_info set file_ops = '{}'::public.data_file_op[]
             where commit_id = '00000000-0000-0000-0000-000000000001'",
            &[],
        )
        .await?;
        let page = clean_discard_batch(&mut db, 10, None, 1, |path| {
            assert_eq!(path, "a");
            ready(Ok(()))
        })
        .await?;
        assert_eq!(page.results, vec![("a".into(), PathDecision::Deleted)]);
        assert!(remaining(&db).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn unknown_partition_time_retains_its_snapshot_paths() -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            "insert into discard_compressed_file_info values ('a','root',10);
             insert into data_commit_info values
                 ('discard-fixture','p','00000000-0000-0000-0000-000000000001',
                     array[row('a','add',1,'')::public.data_file_op],false),
                 ('discard-fixture','p','00000000-0000-0000-0000-000000000002',
                     array[row('other','add',1,'')::public.data_file_op],false);
             insert into partition_info values
                 ('discard-fixture','p',1,null,
                     array['00000000-0000-0000-0000-000000000001'::uuid],false),
                 ('discard-fixture','p',2,0,
                     array['00000000-0000-0000-0000-000000000002'::uuid],false)",
        )
        .await?;
        // v1 is neither latest nor pinned; only its NULL timestamp retains it.
        let page = clean_discard_batch(&mut db, 10, None, 1, unexpected_delete).await?;
        assert_eq!(
            page.results,
            vec![(
                "a".into(),
                PathDecision::Protected("retained snapshot".into())
            )]
        );
        assert_eq!(remaining(&db).await?, ["a"]);
        Ok(())
    }

    #[tokio::test]
    async fn failed_pg_ack_leaves_the_deleted_object_queued_for_idempotent_retry()
    -> Result<()> {
        let mut db = fixture().await?;
        db.batch_execute(
            "insert into discard_compressed_file_info values ('a','root',1);
            create function pg_temp.fail_ack() returns trigger language plpgsql as
            $$begin raise exception 'injected ack failure'; end$$;
            create trigger fail_ack before delete on discard_compressed_file_info
            for each row execute function pg_temp.fail_ack();",
        )
        .await?;
        let mut attempts = 0;
        let first = clean_discard_batch(&mut db, 10, None, 1, |_| {
            attempts += 1;
            ready(Ok(()))
        })
        .await;
        assert!(
            first
                .unwrap_err()
                .to_string()
                .contains("injected ack failure")
        );
        assert_eq!(attempts, 1);
        assert_eq!(remaining(&db).await?, ["a"]);
        db.batch_execute("drop trigger fail_ack on discard_compressed_file_info")
            .await?;
        clean_discard_batch(&mut db, 10, None, 1, |_| {
            attempts += 1;
            ready(Ok(()))
        })
        .await?;
        assert_eq!(attempts, 2);
        assert!(remaining(&db).await?.is_empty());
        Ok(())
    }
}
