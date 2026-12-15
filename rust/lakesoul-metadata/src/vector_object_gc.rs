// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Durable vector-object retirement. Metadata phases hold short prefix locks;
//! object-store I/O is deliberately absent from this module. Retired names stay
//! fenced in the registry so delayed publishers cannot resurrect them.

use super::*;

/// One committed deletion intent claimed by a collector. A generation is never
/// authority to invent object paths: only this exact filename is eligible.
#[derive(Debug, Clone)]
pub struct VectorGcAdmissionOwner {
    pub table_id: String,
    pub table_path: String,
    pub table_properties: serde_json::Value,
    pub column: String,
    pub index_epoch: u64,
}

impl VectorGcAdmissionOwner {
    pub fn admission(&self) -> VectorGcAdmission<'_> {
        VectorGcAdmission {
            table_id: &self.table_id,
            table_path: &self.table_path,
            table_properties: &self.table_properties,
            column: &self.column,
            index_epoch: self.index_epoch,
        }
    }
}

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
    /// A full candidate/claim page means another pass may have more work.
    pub more_work: bool,
    pub claimed: Vec<RetiredVectorObject>,
}

/// Check both the new owner-only ledger and its publication trigger. The common
/// vector metadata trust boundary is independently checked by current-owner
/// admission before any retirement/claim. A missing installation defers work.
async fn registry_ready(tx: &tokio_postgres::Transaction<'_>) -> Result<bool> {
    let row = tx.query_one(
        "select exists (select 1 from pg_catalog.pg_class r \
          join pg_catalog.pg_class native on native.oid=pg_catalog.to_regclass('public.table_info') \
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
                and ((t.tgrelid=pg_catalog.to_regclass('public.index_commit') \
                      and t.tgname='vector_gc_register_commit_refs' and f.proname='vector_gc_commit_guard' and t.tgtype=23) \
                  or (t.tgrelid=pg_catalog.to_regclass('public.index_lease') \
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
    /// Return whether the provisioned vector-GC registry and its publication
    /// fences are ready for use. This is intentionally read-only: production
    /// binaries must not install or repair metadata schema at runtime.
    pub async fn vector_gc_registry_ready(&self) -> Result<bool> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "vector GC readiness requires vector catalog",
            ));
        }
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn.transaction().await?;
        let ready = registry_ready(&tx).await?;
        tx.commit().await?;
        Ok(ready)
    }

    /// Discover the current table/source-proof owner for one vector shard.
    /// This is read-only and returns no admission for legacy, incomplete,
    /// ambiguous, or stale proofs. Retirement revalidates these fields in its
    /// own transaction before tombstoning any filename.
    pub async fn discover_vector_gc_admission(
        &self,
        index_prefix: &str,
    ) -> Result<Option<VectorGcAdmissionOwner>> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "vector GC admission requires vector catalog",
            ));
        }
        self.core.ensure_tables().await?;
        let pool = self.core.client.lock().await.primary_only();
        let rows = pool
            .query(
                "select p.proof,p.table_id,p.partition_desc,p.column_name,p.bucket_id, \
                    p.source_partition_version,p.index_epoch,p.schema_identity,p.codebook_id, \
                    p.protocol_version,p.visibility_complete,p.cdc_visibility_complete,t.table_id as current_table_id, \
                    t.table_path as current_table_path,t.properties::jsonb as current_properties \
                 from public.table_info t \
                 join index_shard s on s.kind='vector' and s.index_prefix=$1 \
                 join lateral (select commit_id,superseded_at from index_commit \
                     where shard_id=s.shard_id order by generation desc,version desc limit 1) c on true \
                 join public.index_source_snapshot p on p.commit_id=c.commit_id and p.table_id=t.table_id \
                 where c.superseded_at is null and p.visibility_complete \
                   and p.protocol_version=$2 and p.table_id=t.table_id limit 2",
                QueryType::RW,
                &[&index_prefix, &crate::index_source::INDEX_SOURCE_PROTOCOL_VERSION],
            )
            .await?;
        if rows.len() != 1 {
            return Ok(None);
        }
        let row = &rows[0];
        let proof = match crate::index_source::decode_proof(row) {
            Ok(proof) => proof,
            Err(_) => return Ok(None),
        };
        let table_id: String = row.try_get("current_table_id")?;
        let table_path: String = row.try_get("current_table_path")?;
        let table_properties: serde_json::Value = row.try_get("current_properties")?;
        let column: String = row.try_get("column_name")?;
        let index_epoch: i64 = row.try_get("index_epoch")?;
        let Ok(epoch) = u64::try_from(index_epoch) else {
            return Ok(None);
        };
        let canonical_path = crate::index_source::canonical_source_path(&table_path)?;
        let prefix_matches = match proof.index_prefix() {
            Ok(proof_prefix) => proof_prefix == index_prefix,
            Err(_) => false,
        };
        if proof.validate().is_err()
            || proof.table_id != table_id
            || proof.table_path != canonical_path.trim_end_matches('/')
            || crate::index_source::stable_table_properties(&proof.table_properties)
                != crate::index_source::stable_table_properties(&table_properties)
            || proof.column != column
            || proof.index_epoch != index_epoch
            || !proof.visibility_complete
            || !prefix_matches
        {
            return Ok(None);
        }
        Ok(Some(VectorGcAdmissionOwner {
            table_id,
            table_path,
            table_properties,
            column,
            index_epoch: epoch,
        }))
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
            // Packed references carry a byte range in the catalog
            // (`pack_x.seg#<off>:<len>`) while the registry fences object
            // names, so normalize to the stored object name.
            let filename = filename.split('#').next().unwrap_or(&filename).to_owned();
            // Only exact, unambiguous segment objects are deletable. Synthetic
            // or legacy descriptors (for example a bare data-file name that a
            // fixture publishes as a segment) are not ownership evidence: skip
            // them instead of failing the whole retirement page.
            if !exact_segment_key(&filename) || min_bytes <= 0 || min_bytes != max_bytes {
                if std::env::var_os("LAKESOUL_VECTOR_GC_TRACE").is_some() {
                    eprintln!(
                        "VECTOR_GC_SKIP_UNPROVEN prefix={prefix:?} filename={filename:?} \
                         min_bytes={min_bytes} max_bytes={max_bytes}"
                    );
                }
                continue;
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
        batch.more_work = rows.len() >= max_objects;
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

    /// Retire every object of a dropped vector prefix before its physical
    /// cleanup. Runs under the per-prefix lock while the drop tombstone is
    /// still present, so an explicit rebuild that cleared the prefix cannot
    /// race the registration. Live rows left by the deleted commits are
    /// retired by the same transaction, and listed objects that were never
    /// published (staging, mutation and selector sidecars) receive a tombstone
    /// as well. A later publication can no longer reference any of them.
    pub async fn register_dropped_vector_objects(
        &self,
        index_prefix: &str,
        owner: &VectorGcAdmissionOwner,
        objects: &[(String, u64)],
    ) -> Result<usize> {
        self.retire_dropped_vector_objects(index_prefix, owner, objects, false)
            .await
    }

    /// Mark the dropped prefix objects as physically deleted after the object
    /// sweep. Objects observed only by the sweep (created after the
    /// registration listing) are inserted directly as retired+deleted
    /// tombstones. Rows already retired by another collector are acknowledged
    /// only when their not-before watermark has passed and no delete claim is
    /// active; a claimed row is left to its owner so the ACK protocol cannot be
    /// bypassed.
    pub async fn finish_dropped_vector_objects(
        &self,
        index_prefix: &str,
        owner: &VectorGcAdmissionOwner,
        deleted: &[(String, u64)],
    ) -> Result<usize> {
        self.retire_dropped_vector_objects(index_prefix, owner, deleted, true)
            .await
    }

    async fn retire_dropped_vector_objects(
        &self,
        index_prefix: &str,
        owner: &VectorGcAdmissionOwner,
        objects: &[(String, u64)],
        deleted: bool,
    ) -> Result<usize> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "dropped vector object cleanup requires vector catalog",
            ));
        }
        let mut names: Vec<String> = Vec::with_capacity(objects.len());
        let mut sizes: Vec<i64> = Vec::with_capacity(objects.len());
        let mut seen = std::collections::HashSet::new();
        for (filename, bytes) in objects {
            if !safe_dropped_object_key(filename) {
                return Err(vector_replacement_conflict(
                    "dropped vector object name is not a safe relative key",
                ));
            }
            if !seen.insert(filename.as_str()) {
                continue;
            }
            names.push(filename.clone());
            sizes.push(i64::try_from(*bytes).map_err(|_| {
                vector_replacement_conflict("dropped vector object size overflows")
            })?);
        }
        let epoch = i64::try_from(owner.index_epoch)
            .map_err(|_| vector_replacement_conflict("GC epoch overflows"))?;
        self.core.ensure_tables().await?;
        let prefix = normalize_index_prefix(index_prefix);
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        tx.batch_execute("set local lock_timeout='2s'; set local statement_timeout='5s'")
            .await?;
        super::read_lease::lock_index_prefix(&tx, IndexKind::Vector, &prefix).await?;
        if !registry_ready(&tx).await? {
            tx.rollback().await?;
            return Err(vector_replacement_conflict(
                "the vector GC registry is not provisioned; apply the 4.1 metadata migration before dropping vector indexes",
            ));
        }
        let dropped: bool = tx
            .query_one(
                "select exists(select 1 from public.index_drop \
                  where kind='vector' and index_prefix=$1)",
                &[&prefix],
            )
            .await?
            .try_get(0)?;
        if !dropped {
            tx.rollback().await?;
            return Err(vector_replacement_conflict(
                "dropped vector index tombstone is missing; cleanup was superseded by an explicit rebuild",
            ));
        }
        // Retire any still-live publication row of the prefix first; an empty
        // object listing must not leave a deleted commit's filenames publishable.
        let live_retired = tx
            .execute(
                "update public.vector_gc_object_registry set \
                    owner_table_id=$2, owner_table_path=$3, owner_properties=$4, \
                    owner_column=$5, owner_epoch=$6, retired_at=now(), delete_after=now() \
                 where index_prefix=$1 and retired_at is null",
                &[
                    &prefix,
                    &owner.table_id,
                    &owner.table_path,
                    &owner.table_properties,
                    &owner.column,
                    &epoch,
                ],
            )
            .await?;
        let mut written = 0usize;
        for (name_chunk, size_chunk) in names.chunks(1024).zip(sizes.chunks(1024)) {
            let inserted = if deleted {
                // Sweep-only objects: retired and deleted in one tombstone.
                tx.execute(
                    "insert into public.vector_gc_object_registry \
                      (index_prefix,filename,declared_bytes,owner_table_id,owner_table_path, \
                       owner_properties,owner_column,owner_epoch,retired_at,delete_after,deleted_at) \
                     select $1, obj.filename, obj.declared_bytes, $2, $3, $4, $5, $6, \
                            now(), now(), clock_timestamp() \
                       from unnest($7::text[], $8::bigint[]) as obj(filename, declared_bytes) \
                     on conflict (index_prefix, filename) do update set \
                       owner_table_id=coalesce(vector_gc_object_registry.owner_table_id, excluded.owner_table_id), \
                       owner_table_path=coalesce(vector_gc_object_registry.owner_table_path, excluded.owner_table_path), \
                       owner_properties=coalesce(vector_gc_object_registry.owner_properties, excluded.owner_properties), \
                       owner_column=coalesce(vector_gc_object_registry.owner_column, excluded.owner_column), \
                       owner_epoch=coalesce(vector_gc_object_registry.owner_epoch, excluded.owner_epoch), \
                       retired_at=excluded.retired_at, delete_after=excluded.delete_after, \
                       deleted_at=excluded.deleted_at \
                     where vector_gc_object_registry.retired_at is null",
                    &[
                        &prefix,
                        &owner.table_id,
                        &owner.table_path,
                        &owner.table_properties,
                        &owner.column,
                        &epoch,
                        &name_chunk,
                        &size_chunk,
                    ],
                )
                .await?
            } else {
                tx.execute(
                    "insert into public.vector_gc_object_registry \
                      (index_prefix,filename,declared_bytes,owner_table_id,owner_table_path, \
                       owner_properties,owner_column,owner_epoch,retired_at,delete_after) \
                     select $1, obj.filename, obj.declared_bytes, $2, $3, $4, $5, $6, \
                            now(), now() \
                       from unnest($7::text[], $8::bigint[]) as obj(filename, declared_bytes) \
                     on conflict (index_prefix, filename) do nothing",
                    &[
                        &prefix,
                        &owner.table_id,
                        &owner.table_path,
                        &owner.table_properties,
                        &owner.column,
                        &epoch,
                        &name_chunk,
                        &size_chunk,
                    ],
                )
                .await?
            };
            written =
                written.saturating_add(usize::try_from(inserted).unwrap_or(usize::MAX));
        }
        let acknowledged = if deleted {
            tx.execute(
                "update public.vector_gc_object_registry \
                    set deleted_at=clock_timestamp() \
                  where index_prefix=$1 and retired_at is not null \
                    and deleted_at is null and claim_token is null \
                    and (delete_after is null or delete_after <= clock_timestamp())",
                &[&prefix],
            )
            .await?
        } else {
            0
        };
        tx.commit().await?;
        Ok(live_retired as usize + written + acknowledged as usize)
    }

    /// Record vector objects physically deleted by code paths that have no
    /// `index_drop` tombstone (content-addressed selector GC and unpublished
    /// build-output rollback).
    ///
    /// Each name becomes a retired+deleted tombstone. A live row for the same
    /// name is retired and acknowledged in the same transaction; a row already
    /// retired is acknowledged only when its not-before watermark has passed
    /// and no delete claim is active. Rows with an active claim are left to
    /// their owner so the bounded GC ACK protocol is not bypassed.
    pub async fn record_deleted_vector_objects(
        &self,
        index_prefix: &str,
        owner: Option<&VectorGcAdmissionOwner>,
        objects: &[(String, u64)],
    ) -> Result<usize> {
        if self.core.kind != IndexKind::Vector {
            return Err(vector_replacement_conflict(
                "deleted vector object registration requires vector catalog",
            ));
        }
        if objects.is_empty() {
            return Ok(0);
        }
        let mut names: Vec<String> = Vec::with_capacity(objects.len());
        let mut sizes: Vec<i64> = Vec::with_capacity(objects.len());
        let mut seen = std::collections::HashSet::new();
        for (filename, bytes) in objects {
            if !safe_dropped_object_key(filename) {
                return Err(vector_replacement_conflict(
                    "deleted vector object name is not a safe relative key",
                ));
            }
            if !seen.insert(filename.as_str()) {
                continue;
            }
            names.push(filename.clone());
            sizes.push(i64::try_from(*bytes).map_err(|_| {
                vector_replacement_conflict("deleted vector object size overflows")
            })?);
        }
        let owner_table_id = owner.map(|owner| owner.table_id.as_str());
        let owner_table_path = owner.map(|owner| owner.table_path.as_str());
        let owner_properties = owner.map(|owner| &owner.table_properties);
        let owner_column = owner.map(|owner| owner.column.as_str());
        let owner_epoch = match owner {
            Some(owner) => Some(
                i64::try_from(owner.index_epoch)
                    .map_err(|_| vector_replacement_conflict("GC epoch overflows"))?,
            ),
            None => None,
        };
        self.core.ensure_tables().await?;
        let prefix = normalize_index_prefix(index_prefix);
        let pool = self.core.client.lock().await.primary_only();
        let mut conn = pool.get(QueryType::RW).await?;
        let tx = conn
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        tx.batch_execute("set local lock_timeout='2s'; set local statement_timeout='5s'")
            .await?;
        super::read_lease::lock_index_prefix(&tx, IndexKind::Vector, &prefix).await?;
        if !registry_ready(&tx).await? {
            tx.rollback().await?;
            return Err(vector_replacement_conflict(
                "the vector GC registry is not provisioned; apply the 4.1 metadata migration before deleting vector index objects",
            ));
        }
        let mut written = 0usize;
        for (name_chunk, size_chunk) in names.chunks(1024).zip(sizes.chunks(1024)) {
            let inserted = tx
                .execute(
                    "insert into public.vector_gc_object_registry \
                      (index_prefix,filename,declared_bytes,owner_table_id,owner_table_path, \
                       owner_properties,owner_column,owner_epoch,retired_at,delete_after,deleted_at) \
                     select $1, obj.filename, obj.declared_bytes, $2, $3, $4, $5, $6, \
                            now(), now(), clock_timestamp() \
                       from unnest($7::text[], $8::bigint[]) as obj(filename, declared_bytes) \
                     on conflict (index_prefix, filename) do update set \
                       owner_table_id=coalesce(vector_gc_object_registry.owner_table_id, excluded.owner_table_id), \
                       owner_table_path=coalesce(vector_gc_object_registry.owner_table_path, excluded.owner_table_path), \
                       owner_properties=coalesce(vector_gc_object_registry.owner_properties, excluded.owner_properties), \
                       owner_column=coalesce(vector_gc_object_registry.owner_column, excluded.owner_column), \
                       owner_epoch=coalesce(vector_gc_object_registry.owner_epoch, excluded.owner_epoch), \
                       retired_at=excluded.retired_at, delete_after=excluded.delete_after, \
                       deleted_at=excluded.deleted_at \
                     where vector_gc_object_registry.retired_at is null",
                    &[
                        &prefix,
                        &owner_table_id,
                        &owner_table_path,
                        &owner_properties,
                        &owner_column,
                        &owner_epoch,
                        &name_chunk,
                        &size_chunk,
                    ],
                )
                .await?;
            written =
                written.saturating_add(usize::try_from(inserted).unwrap_or(usize::MAX));
        }
        let mut acknowledged = 0u64;
        for name_chunk in names.chunks(1024) {
            acknowledged += tx
                .execute(
                    "update public.vector_gc_object_registry \
                        set deleted_at=clock_timestamp() \
                      where index_prefix=$1 and filename = any($2::text[]) \
                        and retired_at is not null and deleted_at is null \
                        and claim_token is null \
                        and (delete_after is null or delete_after <= clock_timestamp())",
                    &[&prefix, &name_chunk],
                )
                .await?;
        }
        tx.commit().await?;
        Ok(written.saturating_add(usize::try_from(acknowledged).unwrap_or(usize::MAX)))
    }
}

/// A dropped object's prefix-relative key must fit the registry's identity
/// column and cannot escape the prefix. Staging, mutation and selector
/// sidecars are allowed here; only published segment references are validated
/// as segment payloads by the publication path.
fn safe_dropped_object_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 2048
        && !key.starts_with('/')
        && !key.contains('\\')
        && !key.contains("//")
        && !key.chars().any(char::is_control)
        && !key.split('/').any(|part| part == "." || part == "..")
}
