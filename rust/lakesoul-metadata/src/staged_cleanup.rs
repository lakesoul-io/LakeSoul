// SPDX-License-Identifier: Apache-2.0

//! Reclaim stale staged data commits left by crashed or abandoned writers.
//!
//! A two-step writer stages `data_commit_info(committed=false)` before
//! publishing it. Definite failures are cleaned by the writer itself; a
//! process crash can still leave those rows behind, and they both accumulate
//! metadata and defer partition TTL cleanup. The sweep only selects rows
//! older than the caller's cutoff that are unpinned, unpublished and not
//! referenced by any partition snapshot, then deletes them and queues their
//! added files in the existing discard queue.

use tokio_postgres::{Client, IsolationLevel, Transaction};
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleStagedCommit {
    pub table_id: String,
    pub table_path: String,
    pub partition_desc: String,
    pub commit_id: Uuid,
    /// File paths the unpublished commit added (its own written files).
    pub paths: Vec<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StaleStagedSweepReport {
    pub shadow: bool,
    /// Number of stale commits selected in this page.
    pub candidates: usize,
    pub deleted_commits: u64,
    /// Number of file paths newly inserted into the discard queue.
    pub queued_paths: u64,
    pub batches: Vec<StaleStagedCommit>,
}

const SELECT_CANDIDATES: &str = "
with candidates as (
    select d.table_id, d.partition_desc, d.commit_id, d.file_ops, d.timestamp,
           t.table_path
    from data_commit_info d
    join table_info t on t.table_id = d.table_id
    where d.committed is not true
      and d.pinned is not true
      and d.timestamp is not null
      and d.timestamp < $1
      and not exists (
          select 1 from partition_info p
          where p.table_id = d.table_id
            and p.partition_desc = d.partition_desc
            and d.commit_id = any(p.snapshot)
      )
    order by d.timestamp, d.table_id, d.partition_desc, d.commit_id
    limit $2
";
const SELECT_FOR_UPDATE: &str = "    for update of d skip locked\n";
const SELECT_BODY: &str = "
)
select c.table_id, c.table_path, c.partition_desc, c.commit_id,
       coalesce((
           select array_agg(f.path order by f.path)
           from unnest(c.file_ops) f
           where f.file_op = 'add'
       ), '{}'::text[]) as paths
from candidates c
order by c.timestamp, c.table_id, c.partition_desc, c.commit_id
";

/// One page of the stale staged-commit sweep.
///
/// `shadow` only reads and reports candidates; otherwise the deletion and
/// discard-queue insert commit together in one transaction. Rows locked by
/// an active publisher are skipped (`skip locked`), and rows referenced by
/// any partition snapshot are never selected.
pub(crate) async fn sweep_page(
    db: &mut Client,
    cutoff_ms: i64,
    limit: usize,
    shadow: bool,
) -> Result<StaleStagedSweepReport> {
    if limit == 0 {
        return Ok(StaleStagedSweepReport {
            shadow,
            ..Default::default()
        });
    }
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let tx = db
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .read_only(shadow)
        .start()
        .await?;
    let query = if shadow {
        format!("{SELECT_CANDIDATES}{SELECT_BODY}")
    } else {
        format!("{SELECT_CANDIDATES}{SELECT_FOR_UPDATE}{SELECT_BODY}")
    };
    let rows = tx.query(&query, &[&cutoff_ms, &limit]).await?;
    let mut batches = Vec::with_capacity(rows.len());
    for row in rows {
        batches.push(StaleStagedCommit {
            table_id: row.get(0),
            table_path: row.get(1),
            partition_desc: row.get(2),
            commit_id: row.get(3),
            paths: row.get(4),
        });
    }

    let mut deleted_commits = 0u64;
    let mut queued_paths = 0u64;
    if !shadow && !batches.is_empty() {
        apply_page(&tx, &batches, &mut deleted_commits, &mut queued_paths).await?;
    }
    tx.commit().await?;
    Ok(StaleStagedSweepReport {
        shadow,
        candidates: batches.len(),
        deleted_commits,
        queued_paths,
        batches,
    })
}

async fn apply_page(
    tx: &Transaction<'_>,
    batches: &[StaleStagedCommit],
    deleted_commits: &mut u64,
    queued_paths: &mut u64,
) -> Result<()> {
    // Do not wait indefinitely behind an active metadata lock.
    tx.query_one(
        "select set_config('lock_timeout',
            least(coalesce(nullif(setting::bigint, 0), 1000), 1000)::text, true)
         from pg_settings where name='lock_timeout'",
        &[],
    )
    .await?;
    let delete = tx
        .prepare(
            "delete from data_commit_info
             where table_id = $1::TEXT and partition_desc = $2::TEXT
               and commit_id = $3::UUID
               and committed is not true and pinned is not true",
        )
        .await?;
    let queue = tx
        .prepare(
            "insert into discard_compressed_file_info
             (file_path, table_path, partition_desc, timestamp, t_date)
             values ($1, $2, $3,
                 floor(extract(epoch from statement_timestamp())*1000)::bigint,
                 statement_timestamp()::date)
             on conflict(file_path) do nothing",
        )
        .await?;
    for batch in batches {
        let deleted = tx
            .execute(
                &delete,
                &[&batch.table_id, &batch.partition_desc, &batch.commit_id],
            )
            .await?;
        if deleted == 0 {
            continue;
        }
        *deleted_commits += deleted;
        for path in &batch.paths {
            let inserted = tx
                .execute(&queue, &[path, &batch.table_path, &batch.partition_desc])
                .await?;
            *queued_paths += inserted;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{PRIMARY_URL_ENV_KEY, PRIMARY_URL_PROP_KEY, pg_config_from_env};

    async fn fixture() -> Result<Client> {
        let url = pg_config_from_env(PRIMARY_URL_PROP_KEY, PRIMARY_URL_ENV_KEY)?;
        let (db, connection) =
            tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        db.batch_execute(
            r#"
            create temp table table_info (
                table_id text primary key, table_namespace text default 'default',
                table_name text, table_path text, properties jsonb default '{}');
            create temp table partition_info (
                table_id text, partition_desc text, version int, snapshot uuid[]);
            create temp table data_commit_info (
                table_id text, partition_desc text, commit_id uuid,
                file_ops public.data_file_op[], committed bool default false,
                pinned bool default false, timestamp bigint,
                primary key (table_id, partition_desc, commit_id));
            create temp table discard_compressed_file_info (
                file_path text primary key, table_path text,
                partition_desc text, timestamp bigint, t_date date);
            insert into table_info(table_id, table_name, table_path)
                values ('t', 't', 'file:///tmp/t');
            insert into data_commit_info
                (table_id, partition_desc, commit_id, file_ops, committed, pinned, timestamp)
            values
                ('t', 'p', '00000000-0000-0000-0000-000000000001',
                 array[row('/tmp/added.parquet', 'add', 10, '')::public.data_file_op,
                       row('/tmp/existing.parquet', 'del', 10, '')::public.data_file_op],
                 false, false, 10),
                ('t', 'p', '00000000-0000-0000-0000-000000000002',
                 array[row('/tmp/recent.parquet', 'add', 10, '')::public.data_file_op],
                 false, false, 1000),
                ('t', 'p', '00000000-0000-0000-0000-000000000003',
                 array[row('/tmp/referenced.parquet', 'add', 10, '')::public.data_file_op],
                 false, false, 10),
                ('t', 'p', '00000000-0000-0000-0000-000000000004',
                 array[row('/tmp/pinned.parquet', 'add', 10, '')::public.data_file_op],
                 false, true, 10),
                ('t', 'p', '00000000-0000-0000-0000-000000000005',
                 array[row('/tmp/committed.parquet', 'add', 10, '')::public.data_file_op],
                 true, false, 10),
                ('t', 'p', '00000000-0000-0000-0000-000000000006',
                 array[row('/tmp/untimed.parquet', 'add', 10, '')::public.data_file_op],
                 false, false, null);
            insert into partition_info(table_id, partition_desc, version, snapshot)
                values ('t', 'p', 1,
                    array['00000000-0000-0000-0000-000000000003'::uuid]);
            "#,
        )
        .await?;
        Ok(db)
    }

    async fn commit_ids(db: &Client) -> Result<Vec<Uuid>> {
        Ok(db
            .query(
                "select commit_id from data_commit_info order by commit_id",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    async fn discard_paths(db: &Client) -> Result<Vec<String>> {
        Ok(db
            .query(
                "select file_path from discard_compressed_file_info order by file_path",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| row.get(0))
            .collect())
    }

    #[tokio::test]
    async fn sweep_removes_only_stale_unpublished_unreferenced_rows() -> Result<()> {
        let mut db = fixture().await?;
        let report = sweep_page(&mut db, 500, 100, false).await?;
        assert_eq!(report.candidates, 1);
        assert_eq!(report.deleted_commits, 1);
        assert_eq!(report.queued_paths, 1);
        assert_eq!(report.batches.len(), 1);
        assert_eq!(report.batches[0].paths, vec!["/tmp/added.parquet"]);
        assert_eq!(
            discard_paths(&db).await?,
            vec!["/tmp/added.parquet".to_string()],
            "only the unpublished commit's added file may be queued"
        );
        let remaining = commit_ids(&db).await?;
        assert!(
            !remaining
                .contains(&Uuid::parse_str("00000000-0000-0000-0000-000000000001")?)
        );
        assert_eq!(remaining.len(), 5);
        Ok(())
    }

    #[tokio::test]
    async fn shadow_sweep_previews_without_changing_metadata() -> Result<()> {
        let mut db = fixture().await?;
        let report = sweep_page(&mut db, 500, 100, true).await?;
        assert!(report.shadow);
        assert_eq!(report.candidates, 1);
        assert_eq!(report.deleted_commits, 0);
        assert_eq!(report.queued_paths, 0);
        assert_eq!(report.batches.len(), 1);
        assert_eq!(commit_ids(&db).await?.len(), 6);
        assert!(discard_paths(&db).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn sweep_is_paged() -> Result<()> {
        let mut db = fixture().await?;
        let first = sweep_page(&mut db, 500, 1, false).await?;
        assert_eq!(first.deleted_commits, 1);
        let second = sweep_page(&mut db, 500, 1, false).await?;
        assert_eq!(second.candidates, 0);
        assert_eq!(second.deleted_commits, 0);
        Ok(())
    }
}
