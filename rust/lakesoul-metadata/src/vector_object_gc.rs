// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Durable vector-object retirement. Metadata phases hold short prefix locks;
//! object-store I/O is deliberately absent from this module. Retired names stay
//! fenced in the registry so delayed publishers cannot resurrect them.

use super::*;

/// One committed deletion intent claimed by a collector. A generation is never
/// authority to invent object paths: only this exact filename is eligible.
#[derive(Debug, Clone)]
pub struct RetiredVectorObject {
    pub index_prefix: String,
    pub filename: String,
    pub declared_bytes: u64,
    pub claim_token: Uuid,
    pub table_id: String,
    pub table_path: String,
}

#[derive(Debug, Clone, Default)]
pub struct VectorObjectRetirementBatch {
    pub objects_retired: usize,
    pub claimed: Vec<RetiredVectorObject>,
}

/// Check both the new owner-only ledger and its publication trigger. The common
/// vector metadata trust boundary is independently checked by current-owner
/// admission before any retirement/claim. A missing installation defers work.
async fn registry_ready(tx: &tokio_postgres::Transaction<'_>) -> Result<bool> {
    let row = tx.query_one(
        "select exists (select 1 from pg_catalog.pg_class r \
          join pg_catalog.pg_class native on native.oid='public.table_info'::regclass \
          where r.oid=pg_catalog.to_regclass('public.vector_gc_object_registry') \
            and r.relkind='r' and r.relpersistence='p' and r.relowner=native.relowner \
            and not exists(select 1 from pg_catalog.aclexplode(r.relacl) a \
              where a.grantee=0 and a.privilege_type in ('INSERT','UPDATE','DELETE','TRUNCATE','TRIGGER','REFERENCES')) \
            and not exists( \
              with recursive grants(role_oid) as ( \
                select r.relowner \
                union select a.grantee from pg_catalog.aclexplode(r.relacl) a \
                  where a.privilege_type in ('INSERT','UPDATE','DELETE','TRUNCATE','TRIGGER','REFERENCES') \
                union select a.grantee from pg_catalog.pg_attribute c \
                  cross join lateral pg_catalog.aclexplode(c.attacl) a \
                  where c.attrelid=r.oid and c.attnum>0 and not c.attisdropped \
                    and a.privilege_type in ('INSERT','UPDATE','REFERENCES') \
                union select m.member from pg_catalog.pg_auth_members m \
                  join pg_catalog.pg_roles builtin on builtin.oid=m.roleid \
                  where builtin.rolname='pg_write_all_data' \
              ), writers(role_oid) as ( \
                select role_oid from grants \
                union select m.member from writers w \
                  join pg_catalog.pg_auth_members m on m.roleid=w.role_oid \
              ) \
              select 1 from writers w \
                left join pg_catalog.pg_roles writer on writer.oid=w.role_oid \
                where not coalesce(writer.rolsuper or writer.rolbypassrls \
                  or writer.oid=native.relowner \
                  or pg_catalog.pg_has_role(writer.oid,native.relowner,'MEMBER'),false)) \
            and (select count(*) from pg_catalog.pg_trigger t \
              join pg_catalog.pg_proc f on f.oid=t.tgfoid \
              where not t.tgisinternal and t.tgenabled='O' and f.proowner=native.relowner \
                and f.prosecdef and f.pronamespace='public'::regnamespace \
                and ((t.tgrelid='public.index_commit'::regclass \
                      and t.tgname='vector_gc_register_commit_refs' and f.proname='vector_gc_commit_guard' and t.tgtype=23) \
                  or (t.tgrelid='public.index_lease'::regclass \
                      and t.tgname='vector_gc_index_lease_fence' and f.proname='vector_gc_lease_guard' and t.tgtype=7) \
                  or (t.tgrelid=r.oid and t.tgname='vector_gc_registry_lifecycle' \
                      and f.proname='vector_gc_registry_guard' and t.tgtype=27)))=3)",
        &[],
    ).await?;
    Ok(row.try_get(0)?)
}

fn exact_segment_key(name: &str) -> bool {
    safe_vector_staging_key(name)
        && name.rsplit('/').next().is_some_and(|base| {
            (base.starts_with("cluster_") || base.starts_with("pack_"))
                && base.ends_with(".seg")
        })
}

impl IndexCatalog<VectorSegmentEntry> {
    /// Install only the vector-object ledger/publication fence. Existing Native
    /// schema, permissions and lock order are not changed. Explicit owner setup
    /// is required; collectors never install/repair the protocol implicitly.
    pub async fn install_vector_gc_registry(&self) -> Result<()> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "vector GC installation requires vector catalog",
            ));
        }
        self.core.ensure_tables().await?;
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn.transaction().await?;
        let trusted: bool = tx
            .query_one(
                "select exists(select 1 from pg_catalog.pg_class native \
              join pg_catalog.pg_roles role on role.rolname=current_user \
              where native.oid='public.table_info'::regclass \
                and (role.rolsuper or native.relowner=role.oid))",
                &[],
            )
            .await?
            .try_get(0)?;
        if !trusted {
            return Err(vector_replacement_conflict(
                "vector GC installation requires the metadata owner",
            ));
        }
        tx.batch_execute(include_str!(
            "../../../script/metadata-migrations/V4000007__vector_gc_registry.sql"
        ))
        .await?;
        if !registry_ready(&tx).await? {
            return Err(vector_replacement_conflict(
                "vector GC registry/fence did not pass owner validation",
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    /// Mark exact proven objects from old generations, then claim ready intents.
    /// This first protocol deliberately excludes same-generation replacement
    /// objects and mutation sidecars: legacy generation leases must keep their
    /// established meaning until those cases have separate retirement proofs.
    ///
    /// `None` is a conservative deferral. Every returned claim is committed;
    /// the collector may perform slow I/O only after this method returns.
    pub async fn retire_vector_objects(
        &self,
        index_prefix: &str,
        expected: &VectorGcAdmission<'_>,
        grace: Duration,
        keep_generations: usize,
        max_objects: usize,
        delete_lease: Duration,
    ) -> Result<Option<VectorObjectRetirementBatch>> {
        // The per-statement PostgreSQL timeout below bounds any request which
        // was already sent when this whole metadata phase is cancelled. A
        // commit outcome can be unknown here, so replay relies on durable rows.
        match tokio::time::timeout(
            Duration::from_millis(250),
            self.retire_vector_objects_inner(
                index_prefix,
                expected,
                grace,
                keep_generations,
                max_objects,
                delete_lease,
            ),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Ok(None),
        }
    }

    async fn retire_vector_objects_inner(
        &self,
        index_prefix: &str,
        expected: &VectorGcAdmission<'_>,
        grace: Duration,
        keep_generations: usize,
        max_objects: usize,
        delete_lease: Duration,
    ) -> Result<Option<VectorObjectRetirementBatch>> {
        if self.core.kind != IndexKind::Vector
            || !(1..=256).contains(&max_objects)
            || delete_lease < Duration::from_secs(3)
            || delete_lease > Duration::from_secs(300)
        {
            return Err(vector_replacement_conflict(
                "invalid vector retirement budget",
            ));
        }
        self.core.ensure_tables().await?;
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        tx.batch_execute(
            "set local lock_timeout='100ms'; set local statement_timeout='200ms'",
        )
        .await?;
        let prefix = normalize_index_prefix(index_prefix);
        let key = format!("lakesoul:index:vector:{prefix}");
        let locked: bool = tx.query_one(
            "select pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1,73409521))", &[&key],
        ).await?.try_get(0)?;
        if !locked || !registry_ready(&tx).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        let Some((shard_id, current_generation)) =
            vector_gc_current_owner(&tx, &prefix, expected).await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        if !vector_gc_history_fits(&tx, shard_id).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        // Expire only immediately lockable vector lease rows in this short
        // metadata transaction. A renewal already holding its row is skipped;
        // every row left behind remains protective for the whole phase.
        tx.execute(
            "delete from index_read_lease where ctid in (select ctid from index_read_lease \
              where kind='vector' and index_prefix=$1 and expires_at<=clock_timestamp() \
              limit 256 for update skip locked)", &[&prefix],
        ).await?;
        tx.execute(
            "delete from index_lease where ctid in (select ctid from index_lease \
              where shard_id=$1 and expires_at<=clock_timestamp() \
              limit 256 for update skip locked)",
            &[&shard_id],
        )
        .await?;
        let grace = grace.max(Duration::from_secs(300));
        let keep = i64::try_from(keep_generations.max(1)).unwrap_or(i64::MAX);
        let cutoff = current_generation.saturating_sub(keep - 1);
        let removable: Vec<i64> = tx.query(
            "select distinct c.generation from index_commit c where c.shard_id=$1 \
              and c.generation<$2 and c.superseded_at is not null \
              and c.superseded_at<=clock_timestamp()-make_interval(secs=>$3) \
              and not exists(select 1 from index_commit newer where newer.shard_id=$1 \
                and newer.generation=c.generation and newer.version>c.version) \
              and not exists(select 1 from index_lease l where l.shard_id=$1 and l.generation=c.generation) \
              and not exists(select 1 from index_read_lease l where l.kind='vector' \
                and l.index_prefix=$4 and l.generation=c.generation)",
            &[&shard_id, &cutoff, &grace.as_secs_f64(), &prefix],
        ).await?.into_iter().map(|row| row.get(0)).collect();
        let retained = collect_vector_retained_filenames_excluding::<VectorSegmentEntry>(
            &tx, shard_id, &prefix, &removable,
        )
        .await?;
        let protected =
            crate::maintenance::active_staging_prefixes_in_transaction(&tx, &prefix)
                .await?;
        let limit = i64::try_from(max_objects)
            .map_err(|_| vector_replacement_conflict("object budget overflow"))?;
        let candidates = tx.query(
            "select entry->>'filename' as filename, min((entry->>'file_size')::bigint) as min_bytes, \
                max((entry->>'file_size')::bigint) as max_bytes, \
                min(c.commit_id) as source_commit_id,min(c.generation) as source_generation \
              from index_commit c join public.index_source_snapshot p on p.commit_id=c.commit_id \
              cross join lateral jsonb_array_elements(c.segments) entry \
              where c.shard_id=$1 and c.generation=any($2::bigint[]) \
                and p.table_id=$3 and p.column_name=$4 and p.proof->>'table_path'=$5 \
                and p.protocol_version=$6 and p.visibility_complete \
                and jsonb_typeof(entry->'filename')='string' \
                and not(entry->>'filename'=any($7::text[])) \
                and not exists(select 1 from public.vector_gc_object_registry r \
                  where r.index_prefix=$8 and r.filename=entry->>'filename' and r.retired_at is not null) \
              group by entry->>'filename' order by entry->>'filename' limit $9",
            &[&shard_id, &removable, &expected.table_id, &expected.column,
              &crate::index_source::canonical_source_path(expected.table_path)?.trim_end_matches('/'),
              &crate::index_source::INDEX_SOURCE_PROTOCOL_VERSION, &retained, &prefix, &limit],
        ).await?;
        let mut batch = VectorObjectRetirementBatch::default();
        if !candidates.is_empty() {
            // A positive shard-row fence makes a stale REPEATABLE READ legacy
            // lease fail serialization in its INSERT trigger. No Native row or
            // data lock is touched, and this transaction performs no object I/O.
            tx.execute(
                "update index_shard set index_prefix=index_prefix where shard_id=$1",
                &[&shard_id],
            )
            .await?;
        }
        for row in candidates {
            let filename: String = row.try_get(0)?;
            let min_bytes: i64 = row.try_get(1)?;
            let max_bytes: i64 = row.try_get(2)?;
            let source_commit_id: i64 = row.try_get(3)?;
            let source_generation: i64 = row.try_get(4)?;
            if !exact_segment_key(&filename) || min_bytes <= 0 || min_bytes != max_bytes {
                return Err(vector_replacement_conflict(
                    "retired vector object identity/size is invalid or ambiguous",
                ));
            }
            if protected.iter().any(|base| {
                filename == *base
                    || filename
                        .strip_prefix(base)
                        .is_some_and(|rest| rest.starts_with('/'))
            }) {
                continue;
            }
            let changed = tx.execute(
                "insert into public.vector_gc_object_registry \
                  (index_prefix,filename,declared_bytes,owner_table_id,owner_table_path,owner_properties,owner_column,owner_epoch,retired_at,delete_after,source_commit_id,source_generation) \
                  values($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp(),clock_timestamp(),$9,$10) \
                  on conflict(index_prefix,filename) do update set declared_bytes=excluded.declared_bytes, \
                    owner_table_id=excluded.owner_table_id,owner_table_path=excluded.owner_table_path, \
                    owner_properties=excluded.owner_properties,owner_column=excluded.owner_column,owner_epoch=excluded.owner_epoch, \
                    retired_at=excluded.retired_at,delete_after=excluded.delete_after, \
                    source_commit_id=excluded.source_commit_id,source_generation=excluded.source_generation \
                  where vector_gc_object_registry.retired_at is null",
                &[&prefix, &filename, &min_bytes, &expected.table_id, &expected.table_path,
                  expected.table_properties, &expected.column, &i64::try_from(expected.index_epoch)
                    .map_err(|_| vector_replacement_conflict("GC epoch overflows"))?, &source_commit_id,&source_generation],
            ).await?;
            batch.objects_retired += changed as usize;
        }
        // Recheck ownership/current definition every retry before claiming old
        // intents. A changed property/path leaves the tombstone in place but
        // does not grant the new collector permission to delete it.
        let token = Uuid::new_v4();
        let epoch = i64::try_from(expected.index_epoch)
            .map_err(|_| vector_replacement_conflict("GC epoch overflows"))?;
        let rows = tx.query(
            "with ready as (select r.index_prefix,r.filename from public.vector_gc_object_registry r \
              where r.index_prefix=$1 and r.retired_at is not null and r.deleted_at is null \
                and r.delete_after<=clock_timestamp() and (r.claim_until is null or r.claim_until<=clock_timestamp()) \
                and r.owner_table_id=$2 and r.owner_table_path=$3 and r.owner_properties=$4 \
                and r.owner_column=$5 and r.owner_epoch=$6 and not(r.filename=any($7::text[])) \
                and not exists(select 1 from unnest($11::text[]) as protected(path) \
                  where r.filename=protected.path or starts_with(r.filename,protected.path||'/')) \
              order by r.filename limit $8 for update skip locked) \
             update public.vector_gc_object_registry r set claim_token=$9, \
                claim_until=clock_timestamp()+make_interval(secs=>$10),attempts=attempts+1 \
             from ready where r.index_prefix=ready.index_prefix and r.filename=ready.filename \
             returning r.filename,r.declared_bytes",
            &[&prefix,&expected.table_id,&expected.table_path,expected.table_properties,&expected.column,&epoch,&retained,
              &limit,&token,&delete_lease.as_secs_f64(),&protected],
        ).await?;
        for row in rows {
            let filename: String = row.try_get(0)?;
            let bytes: i64 = row.try_get(1)?;
            if !exact_segment_key(&filename) || bytes <= 0 {
                return Err(vector_replacement_conflict(
                    "persisted retirement claim is invalid",
                ));
            }
            if protected.iter().any(|base| {
                filename == *base
                    || filename
                        .strip_prefix(base)
                        .is_some_and(|rest| rest.starts_with('/'))
            }) {
                continue;
            }
            batch.claimed.push(RetiredVectorObject {
                index_prefix: prefix.clone(),
                filename,
                declared_bytes: bytes as u64,
                claim_token: token,
                table_id: expected.table_id.to_owned(),
                table_path: expected.table_path.to_owned(),
            });
        }
        tx.commit().await?;
        Ok(Some(batch))
    }

    /// Validate the unforgeable committed claim immediately before object I/O.
    /// No prefix or Native locks are retained after this method returns. A
    /// timeout/takeover may race later, but retirement is irreversible, so a
    /// delayed delete still cannot target an object a publisher can resurrect.
    pub async fn validate_vector_object_delete(
        &self,
        object: &RetiredVectorObject,
    ) -> Result<bool> {
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn.transaction().await?;
        tx.batch_execute("set local statement_timeout='200ms'")
            .await?;
        if !registry_ready(&tx).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        let declared = i64::try_from(object.declared_bytes).map_err(|_| {
            vector_replacement_conflict("delete claim byte count overflows")
        })?;
        let permitted: bool = tx.query_one(
            "select exists(select 1 from public.vector_gc_object_registry r \
              where r.index_prefix=$1 and r.filename=$2 and r.claim_token=$3 \
                and r.claim_until>clock_timestamp() and r.retired_at is not null \
                and r.delete_after<=clock_timestamp() and r.deleted_at is null \
                and r.declared_bytes=$4 and r.owner_table_id=$5 and r.owner_table_path=$6)",
            &[&object.index_prefix,&object.filename,&object.claim_token,&declared,&object.table_id,&object.table_path],
        ).await?.try_get(0)?;
        tx.commit().await?;
        Ok(permitted)
    }

    /// Acknowledge only the still-owned deletion attempt. Retired rows are never
    /// removed or made live again; retries after a crash remain idempotent.
    pub async fn finish_vector_object_delete(
        &self,
        object: &RetiredVectorObject,
        error: Option<&str>,
    ) -> Result<bool> {
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn.transaction().await?;
        tx.batch_execute(
            "set local lock_timeout='100ms'; set local statement_timeout='200ms'",
        )
        .await?;
        if !registry_ready(&tx).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        let error = error.map(|message| message.chars().take(1024).collect::<String>());
        let updated = tx.execute(
            "update public.vector_gc_object_registry set \
                deleted_at=case when $4::text is null then clock_timestamp() else null end, \
                claim_token=case when $4::text is null then null else claim_token end, \
                last_error=$4,claim_until=case when $4::text is null then null else clock_timestamp()+interval '1 second' end \
              where index_prefix=$1 and filename=$2 and claim_token=$3 and retired_at is not null and deleted_at is null",
            &[&object.index_prefix,&object.filename,&object.claim_token,&error],
        ).await?;
        tx.commit().await?;
        Ok(updated == 1)
    }
}
