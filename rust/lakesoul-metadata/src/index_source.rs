// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Source proofs for vector commits, independent of cumulative segment metadata.
//!
//! Capture a coherent existing data snapshot, then call [`record_source_in_transaction`]
//! while publishing its derived vector-index commit. This module never publishes
//! or changes native data partitions. The caller owns index OCC and rollback.
//! This module neither publishes index objects nor enables a reader
//! fast path. Readers must compare a proof with their current coherent metadata
//! and pin the exact index commit before using it; missing legacy proofs are None.

use std::collections::HashSet;

use lakesoul_metadata_proto::entity::TableInfo;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::{Row, Transaction};
use uuid::Uuid;

use crate::{
    LakeSoulMetaDataError, PooledClient, QueryType, Result, VectorBatchMetadata,
};

// Bind runtime checks to the native catalog in public. Checking the resolved
// OIDs as well prevents a temporary or search-path shadow from supplying data.
macro_rules! secured_vector_relation {
    ($relation:literal) => {
        concat!(
            "exists (select 1 from pg_catalog.pg_class native \
             join pg_catalog.pg_class derived on derived.relowner = native.relowner \
             where native.oid = pg_catalog.to_regclass('public.table_info') \
               and native.oid = pg_catalog.to_regclass('table_info') \
               and native.relkind = 'r' and native.relpersistence = 'p' \
               and derived.oid = pg_catalog.to_regclass('public.", $relation, "') \
               and derived.oid = pg_catalog.to_regclass('", $relation, "') \
               and derived.relkind = 'r' and derived.relpersistence = 'p' \
               and derived.relrowsecurity and not derived.relforcerowsecurity \
               and (select pg_catalog.count(*) = 1 and coalesce(pg_catalog.bool_and( \
                   policy.polname = 'vector_metadata_read' and policy.polcmd = 'r' \
                   and policy.polroles = array[0::pg_catalog.oid] and policy.polqual is not null \
                   and pg_catalog.obj_description(policy.oid, 'pg_policy') = 'LakeSoul vector metadata security v1'), false) \
                   from pg_catalog.pg_policy policy where policy.polrelid = derived.oid) \
               and not exists (select 1 from pg_catalog.aclexplode(derived.relacl) acl \
                   where acl.grantee <> native.relowner \
                     and acl.privilege_type in ('TRUNCATE', 'TRIGGER', 'REFERENCES')))"
        )
    };
}
pub(crate) use secured_vector_relation;

// Proofs cannot authenticate a ledger writable by untrusted roles.  This is
// the legacy condition: it holds when every role that may write the relations
// is the metadata owner or otherwise trusted.  It is no longer sufficient on
// its own, because tenants legitimately write text-index rows in the shared
// ledger; see `secured_vector_ledger_relation!`.
macro_rules! trusted_shared_relations {
    ($count:literal, $first:literal $(, $rest:literal)* $(,)?) => {
        concat!(
            "exists (with recursive ledger as (\
             select rel.oid, rel.relowner, rel.relacl from (values (pg_catalog.to_regclass('public.",
            $first, "'), pg_catalog.to_regclass('", $first, "'))",
            $(", (pg_catalog.to_regclass('public.", $rest, "'), pg_catalog.to_regclass('", $rest, "'))",)*
            ") names (expected, resolved) \
             join pg_catalog.pg_class rel on rel.oid = names.expected \
             where names.expected = names.resolved and rel.relkind = 'r' and rel.relpersistence = 'p' \
         ), grants(role_oid) as (\
             select relowner from ledger \
             union \
             select acl.grantee from ledger l cross join lateral pg_catalog.aclexplode(l.relacl) acl \
             where acl.privilege_type in ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER', 'REFERENCES') \
             union \
             select acl.grantee from ledger l join pg_catalog.pg_attribute a on a.attrelid = l.oid \
             cross join lateral pg_catalog.aclexplode(a.attacl) acl \
             where a.attnum > 0 and not a.attisdropped \
               and acl.privilege_type in ('INSERT', 'UPDATE', 'REFERENCES') \
             union \
             select m.member from pg_catalog.pg_auth_members m \
             join pg_catalog.pg_roles r on r.oid = m.roleid where r.rolname = 'pg_write_all_data' \
         ), writers(role_oid) as (\
             select role_oid from grants \
             union \
             select m.member from writers w join pg_catalog.pg_auth_members m on m.roleid = w.role_oid \
         ) select 1 from pg_catalog.pg_class native \
           where native.oid = pg_catalog.to_regclass('public.table_info') \
             and (select pg_catalog.count(*) from ledger) = ", $count,
             " and not exists (select 1 from writers w \
                 left join pg_catalog.pg_roles r on r.oid = w.role_oid \
                 where not coalesce(r.rolsuper or r.rolbypassrls or r.oid = native.relowner \
                     or pg_catalog.pg_has_role(r.oid, native.relowner, 'MEMBER'), false)))"
        )
    };
}

// A relation belongs to the secured native installation and enforces
// row-level security.  On its own this proves no write isolation; the ledger
// check below requires the exact kind-scoped restrictive policies that keep
// vector rows service-owned.
macro_rules! rls_scoped_relation {
    ($relation:literal) => {
        concat!(
            "exists (select 1 from pg_catalog.pg_class native \
             join pg_catalog.pg_class derived on derived.relowner = native.relowner \
             where native.oid = pg_catalog.to_regclass('public.table_info') \
               and native.oid = pg_catalog.to_regclass('table_info') \
               and native.relkind = 'r' and native.relpersistence = 'p' \
               and derived.oid = pg_catalog.to_regclass('public.",
            $relation,
            "') \
               and derived.oid = pg_catalog.to_regclass('",
            $relation,
            "') \
               and derived.relkind = 'r' and derived.relpersistence = 'p' \
               and derived.relrowsecurity and not derived.relforcerowsecurity)"
        )
    };
}

// The shared index ledger stores text and vector rows.  Tenants must keep
// writing text rows for their own tables, so the tables cannot be restricted
// by privilege grants alone.  Instead, script/meta_rbac_init.sql installs
// restrictive RLS policies that deny INSERT and UPDATE on vector-kind shards
// and their commits to every role that does not bypass RLS.  DELETE stays
// writable because dropping a table/index removes ledger rows in the caller's
// tenant session; deletion cannot forge or modify a proof-covered commit.
// The marker comment ties this runtime check to those exact policies; the
// legacy "no untrusted writer grant" condition remains accepted for
// installations that never granted tenant writes.  TRUNCATE bypasses RLS, so
// it must still be reserved to trusted roles.
macro_rules! secured_vector_ledger_relation {
    ($relation:literal) => {
        concat!(
            "exists (select 1 from pg_catalog.pg_class native \
             join pg_catalog.pg_class derived on derived.relowner = native.relowner \
             where native.oid = pg_catalog.to_regclass('public.table_info') \
               and native.oid = pg_catalog.to_regclass('table_info') \
               and native.relkind = 'r' and native.relpersistence = 'p' \
               and derived.oid = pg_catalog.to_regclass('public.", $relation, "') \
               and derived.oid = pg_catalog.to_regclass('", $relation, "') \
               and derived.relkind = 'r' and derived.relpersistence = 'p' \
               and derived.relrowsecurity and not derived.relforcerowsecurity \
               and (select pg_catalog.count(*) = 2 \
                      and pg_catalog.count(*) filter (where policy.polcmd = 'a' \
                          and policy.polqual is null and policy.polwithcheck is not null) = 1 \
                      and pg_catalog.count(*) filter (where policy.polcmd = 'w' \
                          and policy.polqual is not null and policy.polwithcheck is not null) = 1 \
                      and pg_catalog.bool_and(not policy.polpermissive \
                          and policy.polroles = array[0::pg_catalog.oid]) \
                    from pg_catalog.pg_policy policy \
                    where policy.polrelid = derived.oid \
                      and pg_catalog.obj_description(policy.oid, 'pg_policy') \
                          = 'LakeSoul vector ledger security v1') \
               and not exists (select 1 from pg_catalog.aclexplode(derived.relacl) acl \
                   left join pg_catalog.pg_roles r on r.oid = acl.grantee \
                   where acl.grantee <> native.relowner \
                     and acl.privilege_type in ('TRUNCATE', 'TRIGGER', 'REFERENCES') \
                     and not coalesce(r.rolsuper or r.rolbypassrls, false)))"
        )
    };
}

macro_rules! trusted_vector_ledger {
    () => {
        concat!(
            "(",
            trusted_shared_relations!(2, "index_commit", "index_shard"),
            " or (",
            secured_vector_ledger_relation!("index_commit"),
            " and ",
            secured_vector_ledger_relation!("index_shard"),
            "))"
        )
    };
}

// Vector GC also reads leases and drop tombstones.  Those rows stay writable
// by tenant roles by design (readers must take read leases), and their RLS
// policies scope every row to the tenant's own tables, so they cannot affect
// another table's objects.  Legacy installations with no tenant grants are
// accepted wholesale; RLS-backed installations must enforce RLS on all five
// relations and the kind-scoped vector policies on the commit/shard pair.
macro_rules! trusted_vector_gc_ledger {
    () => {
        concat!(
            "(",
            trusted_shared_relations!(
                5,
                "index_commit",
                "index_shard",
                "index_read_lease",
                "index_lease",
                "index_drop",
            ),
            " or (",
            secured_vector_ledger_relation!("index_commit"),
            " and ",
            secured_vector_ledger_relation!("index_shard"),
            " and ",
            rls_scoped_relation!("index_read_lease"),
            " and ",
            rls_scoped_relation!("index_lease"),
            " and ",
            rls_scoped_relation!("index_drop"),
            "))"
        )
    };
}

macro_rules! secured_source_query {
    ($($query:literal),+ $(,)?) => {
        concat!(
            "with vector_metadata_security as materialized (select ",
            secured_vector_relation!("index_source_snapshot"),
            " and ",
            trusted_vector_ledger!(),
            " as allowed), index_source_snapshot as not materialized (\
                select proof.* from public.index_source_snapshot proof \
                where (select allowed from vector_metadata_security)) ",
            $($query),+
        )
    };
}

macro_rules! source_head_token_query {
    ($prefix_predicate:literal) => {
        secured_source_query!(
            "select s.index_prefix, c.commit_id, c.generation, c.version, \
                p.protocol_version, p.source_partition_version, \
                pi.version as current_partition_version, p.index_epoch, p.codebook_id, \
                coalesce(p.visibility_complete, false) as visibility_complete, \
                coalesce(p.table_guard = pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_object( \
                    'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
                    'ipc',pg_catalog.encode(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea),'hex'), \
                    'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
                    'properties',(t.properties::pg_catalog.jsonb - 'vector_index_epoch' - 'vector_index_available'))::pg_catalog.text,'UTF8')),false) as table_guard_current \
             from public.index_shard s join lateral ( \
                select ci.commit_id, ci.generation, ci.version from public.index_commit ci \
                where ci.shard_id = s.shard_id and ci.superseded_at is null \
                order by ci.generation desc, ci.version desc limit 1 \
             ) c on true \
             left join index_source_snapshot p on p.commit_id = c.commit_id \
             left join public.table_info t on t.table_id = p.table_id \
             left join lateral (select version from public.partition_info \
                where table_id = p.table_id and partition_desc = p.partition_desc \
                order by version desc limit 1) pi on true \
             where s.kind = 'vector' \
               and not exists (select 1 from public.index_drop d \
                   where d.kind = s.kind and d.index_prefix = s.index_prefix) and ",
            $prefix_predicate
        )
    };
}
const SOURCE_HEAD_TOKEN_SQL: &str = source_head_token_query!("s.index_prefix = $1");
const SOURCE_HEAD_TOKENS_SQL: &str =
    source_head_token_query!("s.index_prefix = any($1::pg_catalog.text[])");

macro_rules! secured_queue_sequence {
    () => {
        "exists (select 1 from pg_catalog.pg_class seq \
         join pg_catalog.pg_class native on native.relowner = seq.relowner \
         where native.oid = pg_catalog.to_regclass('public.table_info') \
           and seq.oid = pg_catalog.to_regclass('public.maintenance_queue_lease_token_seq') \
           and seq.oid = pg_catalog.to_regclass('maintenance_queue_lease_token_seq') \
           and seq.relkind = 'S' and seq.relpersistence = 'p' \
           and not exists (select 1 from pg_catalog.aclexplode(seq.relacl) a \
               left join pg_catalog.pg_roles r on r.oid = a.grantee \
               where a.grantee <> native.relowner \
                 and not coalesce(r.rolsuper or r.rolbypassrls, false)))"
    };
}

macro_rules! trusted_vector_writer {
    () => {
        "exists (select 1 from pg_catalog.pg_class c \
         join pg_catalog.pg_roles r on r.rolname = current_user \
         where c.oid = pg_catalog.to_regclass('public.table_info') \
           and (c.relowner = r.oid or r.rolsuper or r.rolbypassrls))"
    };
}

pub(crate) enum VectorMetadataRelation {
    Source,
    Queue,
    TextQueue,
}

pub(crate) async fn require_vector_metadata_writer(
    tx: &Transaction<'_>,
    relation: VectorMetadataRelation,
) -> Result<()> {
    let query = match relation {
        VectorMetadataRelation::Source => concat!(
            "select ",
            secured_vector_relation!("index_source_snapshot"),
            ", ",
            trusted_vector_writer!(),
            ", ",
            trusted_vector_ledger!()
        ),
        VectorMetadataRelation::Queue => concat!(
            "select ",
            secured_vector_relation!("maintenance_queue"),
            " and ",
            secured_queue_sequence!(),
            ", ",
            trusted_vector_writer!(),
            ", true"
        ),
        // Text targets live in a separate owner-only relation so the legacy
        // vector queue keeps its original key and old workers stay compatible.
        // The new relation intentionally has no tenant grants: only the
        // metadata owner (which runs the unified maintenance worker) may write
        // it.  It reuses the existing fenced lease-token sequence.
        VectorMetadataRelation::TextQueue => concat!(
            "select ",
            secured_queue_sequence!(),
            " and exists (select 1 from pg_catalog.pg_class native \
                join pg_catalog.pg_class derived on derived.relowner = native.relowner \
                where native.oid = pg_catalog.to_regclass('public.table_info') \
                  and native.oid = pg_catalog.to_regclass('table_info') \
                  and derived.oid = pg_catalog.to_regclass('public.text_maintenance_queue') \
                  and derived.oid = pg_catalog.to_regclass('text_maintenance_queue') \
                  and derived.relkind = 'r' and derived.relpersistence = 'p' \
                  and not exists (select 1 from pg_catalog.aclexplode(derived.relacl) acl \
                      where acl.grantee <> native.relowner \
                        and acl.privilege_type in ('SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER', 'REFERENCES'))), ",
            trusted_vector_writer!(),
            ", true"
        ),
    };
    let row = tx.query_one(query, &[]).await?;
    if !row.try_get::<_, bool>(0)? {
        return Err(conflict(
            "metadata maintenance requires the provisioned owner-only metadata schema (run meta_init.sql and the metadata migration runner)",
        ));
    }
    if !row.try_get::<_, bool>(1)? {
        return Err(LakeSoulMetaDataError::Internal(
            "metadata maintenance requires the metadata owner or a BYPASSRLS service role"
                .into(),
        ));
    }
    if !row.try_get::<_, bool>(2)? {
        return Err(conflict(
            "verified vector maintenance requires vector ledger rows writable only by trusted metadata roles (apply the current RBAC script or restrict ledger writes)",
        ));
    }
    Ok(())
}

const VECTOR_GC_METADATA_SECURED_SQL: &str = concat!(
    "select ",
    secured_vector_relation!("index_source_snapshot"),
    " and ",
    secured_vector_relation!("maintenance_queue"),
    " and ",
    secured_queue_sequence!(),
    " and ",
    trusted_vector_writer!(),
    " and ",
    trusted_vector_gc_ledger!()
);

pub(crate) async fn vector_gc_metadata_secured_in_transaction(
    tx: &Transaction<'_>,
) -> Result<bool> {
    let row = tx.query_one(VECTOR_GC_METADATA_SECURED_SQL, &[]).await?;
    Ok(row.try_get(0)?)
}

/// Released vector-search protocol. Version 3 carries CDC-aware visibility
/// evidence; the feature is unreleased, so older protocols are not accepted.
pub const INDEX_SOURCE_PROTOCOL_VERSION: i32 = 3;

/// Whether these table properties configure LakeSoul CDC row visibility.
/// The vector builder must account for CDC tombstones before publishing a
/// verified proof for such a table.
pub fn table_properties_use_cdc(properties: &Value) -> bool {
    let use_cdc = match properties.get("use_cdc") {
        None | Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(Value::String(value)) => value.eq_ignore_ascii_case("true"),
        Some(_) => true,
    };
    let change_column = properties
        .get("lakesoul_cdc_change_column")
        .and_then(Value::as_str)
        .is_some_and(|column| !column.trim().is_empty());
    use_cdc || change_column
}

/// CDC change column used by the vector builder, matching the native default
/// when `use_cdc` is enabled without an explicit column property.
pub fn table_cdc_column(properties: &Value) -> Option<String> {
    if !table_properties_use_cdc(properties) {
        return None;
    }
    Some(
        properties
            .get("lakesoul_cdc_change_column")
            .and_then(Value::as_str)
            .filter(|column| !column.trim().is_empty())
            .unwrap_or("rowKinds")
            .to_string(),
    )
}

/// Reject malformed CDC/visibility table properties before a publisher claims
/// complete row visibility. Unknown shapes must fail closed rather than make
/// `table_properties_use_cdc` guess.
pub fn validate_visibility_properties(properties: &Value) -> Result<()> {
    if !properties.is_object() {
        return Err(conflict("table properties must be a JSON object"));
    }
    match properties.get("use_cdc") {
        None | Some(Value::Bool(_)) => {}
        Some(Value::String(value))
            if value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("false") => {}
        Some(_) => {
            return Err(conflict(
                "unknown use_cdc value; refusing vector source proof",
            ));
        }
    }
    match properties.get("lakesoul_cdc_change_column") {
        None => {}
        Some(Value::String(_)) => {}
        Some(_) => {
            return Err(conflict(
                "unknown CDC change column; refusing vector source proof",
            ));
        }
    }
    Ok(())
}

/// Read the vector index epoch from table properties. Missing legacy epoch
/// properties mean zero; malformed epochs never do.
pub fn table_index_epoch(properties: &Value) -> Result<i64> {
    index_epoch(properties)
}

/// Opaque schema identity bound into a proof. Prefer the IPC hash when the
/// writer persisted it, otherwise canonicalize the schema JSON so equivalent
/// formatting does not change the identity.
pub fn table_schema_identity(table: &TableInfo) -> Result<String> {
    if table.table_schema_arrow_ipc_json_hash.is_empty() {
        let schema: Value = serde_json::from_str(&table.table_schema)?;
        Ok(serde_json::to_string(&schema)?)
    } else {
        Ok(table.table_schema_arrow_ipc_json_hash.clone())
    }
}

// Bound both the request work and the JSON proof payload of a cold lookup.
const MAX_VECTOR_PROOF_LOOKUP_RAW_IDS: usize = 1024;
const MAX_VECTOR_PROOF_LOOKUP_IDS: usize = 256;
const MAX_VECTOR_PROOF_LOOKUP_BYTES: i64 = 16 * 1024 * 1024;
const MAX_VECTOR_PROOF_LOOKUP_SINGLE_BYTES: i64 = 4 * 1024 * 1024;

/// Coordinate derived vector publishers with existing vector readers/retirement.
/// Native writers are unchanged and may advance the data frontier independently;
/// readers must still check the exact source proof before using the index.
pub(crate) async fn lock_vector_publication(
    tx: &Transaction<'_>,
    table_id: &str,
) -> Result<()> {
    tx.query_one("select pg_catalog.pg_advisory_xact_lock_shared(pg_catalog.hashtextextended('lakesoul:data:retention',73409521))", &[]).await?;
    let key = format!("lakesoul:data:{table_id}");
    tx.query_one(
        "select pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1,73409521))",
        &[&key],
    )
    .await?;
    Ok(())
}

/// File precedence in the logical source snapshot, never segment birth/version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexSourceFile {
    /// Full canonical identity, including the object-store authority.
    pub path: String,
    /// Zero-based order within this shard after active-file replay. Gaps caused
    /// by deleted files or other buckets are removed without sorting paths.
    pub logical_file_order: u64,
}

/// Exact metadata schema guard, separate from the caller's opaque schema identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexSourceSchema {
    pub table_schema: String,
    pub partition_spec: String,
    pub arrow_ipc: Vec<u8>,
    pub arrow_ipc_json_hash: String,
}

impl IndexSourceSchema {
    fn capture(table: &TableInfo) -> Self {
        Self {
            table_schema: table.table_schema.clone(),
            partition_spec: table.partitions.clone(),
            arrow_ipc: table.table_schema_arrow_ipc.clone(),
            arrow_ipc_json_hash: table.table_schema_arrow_ipc_json_hash.clone(),
        }
    }
}

/// A publisher's claims that cannot be inferred from file coverage alone.
#[derive(Debug, Clone)]
pub struct IndexSourceCapture {
    pub partition_desc: String,
    pub column: String,
    pub bucket_id: u32,
    pub index_epoch: i64,
    /// Exact, opaque identity supplied by the schema-aware builder.
    pub schema_identity: String,
    /// Exact, opaque identity supplied by the codebook-aware builder.
    pub codebook_id: String,
    /// Only a trusted publisher that resolved row visibility may set this true.
    /// Even exact file coverage does not establish visibility completeness.
    pub visibility_complete: bool,
}

/// Immutable proof attached to one index commit, with no IndexCommitView changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexSourceSnapshot {
    pub protocol_version: i32,
    pub table_id: String,
    pub table_path: String,
    /// Logical metadata partition descriptor, independent of physical directories.
    pub partition_desc: String,
    pub column: String,
    pub bucket_id: u32,
    pub source_partition_version: i32,
    pub index_epoch: i64,
    pub schema_identity: String,
    pub codebook_id: String,
    pub visibility_complete: bool,
    /// True only when row visibility includes CDC delete/tombstone resolution.
    /// Only meaningful together with `visibility_complete`.
    pub cdc_visibility_complete: bool,
    pub schema: IndexSourceSchema,
    /// Exact properties guard also binds index configuration changes to capture.
    pub table_properties: Value,
    /// Canonical UUID strings in partition snapshot order. Strings avoid adding
    /// a uuid/serde feature dependency; publication parses and checks every UUID.
    pub metadata_snapshot: Vec<String>,
    pub source_files: Vec<IndexSourceFile>,
}

impl IndexSourceSnapshot {
    /// Capture from a coherent primary snapshot and a complete canonical shard
    /// file group in its actual metadata order. No path/basename sorting occurs.
    /// Unknown bucket filenames, aliases repeated in a group, or partial coverage
    /// fail closed. Capture does not inspect or infer claims from index segments.
    pub fn capture(
        snapshot: &VectorBatchMetadata,
        canonical_file_group: &[String],
        claim: IndexSourceCapture,
    ) -> Result<Self> {
        let table = &snapshot.table_info;
        let mut partitions = snapshot.partitions.iter().filter(|partition| {
            partition.table_id == table.table_id
                && partition.partition_desc == claim.partition_desc
        });
        let partition = partitions.next().ok_or_else(|| {
            conflict("source partition is missing from metadata snapshot")
        })?;
        if partitions.next().is_some() {
            return Err(conflict(
                "source partition is duplicated in metadata snapshot",
            ));
        }
        let table_path = canonical_table_path(&table.table_path)?;
        let active: Vec<String> = snapshot
            .data_files
            .iter()
            .filter(|file| file.partition_desc == claim.partition_desc)
            .map(|file| canonical_source_path(&file.path))
            .collect::<Result<_>>()?;
        let expected = shard_files(&table_path, &active, claim.bucket_id)?;
        // Require the supplied group to already have full canonical identities.
        // In particular, never turn a basename into a proof of an object path.
        if canonical_file_group != expected {
            return Err(conflict("source file coverage or metadata order differs"));
        }
        let proof = Self {
            protocol_version: INDEX_SOURCE_PROTOCOL_VERSION,
            table_id: table.table_id.clone(),
            table_path,
            partition_desc: claim.partition_desc,
            column: claim.column,
            bucket_id: claim.bucket_id,
            source_partition_version: partition.version,
            index_epoch: claim.index_epoch,
            schema_identity: claim.schema_identity,
            codebook_id: claim.codebook_id,
            visibility_complete: claim.visibility_complete,
            cdc_visibility_complete: {
                let properties: Value = serde_json::from_str(&table.properties)?;
                claim.visibility_complete && table_properties_use_cdc(&properties)
            },
            schema: IndexSourceSchema::capture(table),
            table_properties: serde_json::from_str(&table.properties)?,
            metadata_snapshot: partition
                .snapshot
                .iter()
                .map(|id| Uuid::from_u64_pair(id.high, id.low).to_string())
                .collect(),
            source_files: ordered_files(expected),
        };
        proof.validate()?;
        Ok(proof)
    }

    /// Check the proof's shape and identities, without asserting currentness or
    /// reader eligibility. Completeness remains an explicit publisher claim.
    pub fn validate(&self) -> Result<()> {
        if self.protocol_version != INDEX_SOURCE_PROTOCOL_VERSION
            || self.table_id.is_empty()
            || self.schema_identity.is_empty()
            || self.codebook_id.is_empty()
            || self.source_partition_version < 0
            || self.index_epoch < 0
        {
            return Err(conflict("invalid source proof protocol or identity"));
        }
        if canonical_table_path(&self.table_path)? != self.table_path
            || index_epoch(&self.table_properties)? != self.index_epoch
        {
            return Err(conflict(
                "noncanonical table path or inconsistent index epoch",
            ));
        }
        let cdc_table = table_properties_use_cdc(&self.table_properties);
        if self.cdc_visibility_complete && (!cdc_table || !self.visibility_complete) {
            return Err(conflict(
                "CDC visibility marker requires CDC table and complete visibility",
            ));
        }
        if cdc_table && self.visibility_complete && !self.cdc_visibility_complete {
            return Err(conflict(
                "CDC table proof must resolve CDC tombstone visibility",
            ));
        }
        self.index_prefix()?;
        self.snapshot_ids()?;
        let paths: Vec<String> =
            self.source_files.iter().map(|f| f.path.clone()).collect();
        if ordered_files(shard_files(&self.table_path, &paths, self.bucket_id)?)
            != self.source_files
        {
            return Err(conflict("invalid source file identities or logical order"));
        }
        Ok(())
    }

    /// Whether `self` may be published as a delta on top of `old` without
    /// retraining: same table/shard/config/epoch, same CDC visibility mode,
    /// and the captured source snapshot only advanced by appending files.
    pub fn allows_delta_from(&self, old: &Self) -> bool {
        old.protocol_version == INDEX_SOURCE_PROTOCOL_VERSION
            && old.visibility_complete
            && old.cdc_visibility_complete == self.cdc_visibility_complete
            && old.table_id == self.table_id
            && old.table_path == self.table_path
            && old.partition_desc == self.partition_desc
            && old.column == self.column
            && old.bucket_id == self.bucket_id
            && old.index_epoch == self.index_epoch
            && old.schema_identity == self.schema_identity
            && old.schema == self.schema
            // Availability and epoch are derived state; the epoch is compared
            // explicitly above, while the stable definition must match exactly.
            && stable_table_properties(&old.table_properties)
                == stable_table_properties(&self.table_properties)
            && old.source_partition_version <= self.source_partition_version
            && self.source_files.starts_with(&old.source_files)
            && self.metadata_snapshot.starts_with(&old.metadata_snapshot)
            && (old.source_partition_version < self.source_partition_version
                || (old.metadata_snapshot == self.metadata_snapshot
                    && old.source_files == self.source_files))
    }

    fn snapshot_ids(&self) -> Result<Vec<Uuid>> {
        let mut seen = HashSet::new();
        self.metadata_snapshot
            .iter()
            .map(|text| {
                let id = Uuid::parse_str(text)?;
                if id.to_string() != *text || !seen.insert(id) {
                    return Err(conflict(
                        "noncanonical or duplicate source snapshot UUID",
                    ));
                }
                Ok(id)
            })
            .collect()
    }

    /// Catalog prefixes are store-relative; source file identities are not.
    pub(crate) fn index_prefix(&self) -> Result<String> {
        if !valid_component(&self.column) {
            return Err(conflict("invalid source vector column"));
        }
        let partition = if self.partition_desc == "-5" {
            "-5".to_string()
        } else {
            for entry in self.partition_desc.split(',') {
                let Some((key, _)) = entry.split_once('=') else {
                    return Err(conflict("invalid logical source partition descriptor"));
                };
                if !valid_component(key) || !entry.split('/').all(valid_component) {
                    return Err(conflict("invalid logical source partition path"));
                }
            }
            self.partition_desc.replace(',', "/")
        };
        let root = if let Some(s3) = self.table_path.strip_prefix("s3://") {
            s3.split_once('/').map(|(_, path)| path).unwrap_or("")
        } else if self.table_path.starts_with("file://") {
            // Remote file authorities have no established catalog convention.
            return Err(conflict(
                "remote file authority cannot identify a catalog shard",
            ));
        } else {
            &self.table_path
        };
        let root = root.trim_end_matches('/');
        let separator = if root.is_empty() && !self.table_path.starts_with('/') {
            ""
        } else {
            "/"
        };
        Ok(format!(
            "{root}{separator}_vector_index/{}/{partition}/{}",
            self.column, self.bucket_id
        ))
    }
}

/// Only aliases with an established identity mapping are normalized. S3
/// authorities remain part of identity; file://host is retained, not made local.
/// Relative paths, traversal, query/fragment suffixes and unknown schemes fail.
/// Table properties as they participate in proof identity.
///
/// `vector_index_available` and `vector_index_epoch` are derived state:
/// publishing a proven index flips the availability flag, and the epoch is
/// compared explicitly wherever it matters. Comparing them as part of the
/// table definition made every just-published proof look stale.
pub fn stable_table_properties(properties: &Value) -> Value {
    match properties {
        Value::Object(map) => {
            let mut map = map.clone();
            map.remove("vector_index_available");
            map.remove("vector_index_epoch");
            Value::Object(map)
        }
        other => other.clone(),
    }
}

pub fn canonical_source_path(path: &str) -> Result<String> {
    let canonical = if let Some(rest) = path.strip_prefix("s3a://") {
        format!("s3://{rest}")
    } else if let Some(rest) = path.strip_prefix("file:") {
        if !rest.starts_with('/') {
            return Err(conflict("relative file URI cannot prove source identity"));
        }
        if rest.starts_with("//") && !rest.starts_with("///") {
            path.to_string()
        } else {
            format!("/{}", rest.trim_start_matches('/'))
        }
    } else {
        path.to_string()
    };
    let object_path = if let Some(rest) = canonical
        .strip_prefix("s3://")
        .or_else(|| canonical.strip_prefix("file://"))
    {
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if authority.is_empty() || authority.contains(['?', '#', '\\', '\0', '@', ':']) {
            return Err(conflict("invalid source authority"));
        }
        path
    } else if let Some(local) = canonical.strip_prefix('/') {
        local
    } else {
        return Err(conflict(
            "source identity requires an absolute supported path",
        ));
    };
    let object_path = object_path.strip_suffix('/').unwrap_or(object_path);
    if !object_path.is_empty()
        && !object_path
            .split('/')
            .all(|part| valid_component(part) && !part.contains(['?', '#']))
    {
        return Err(conflict("invalid or ambiguous source path"));
    }
    Ok(canonical)
}

fn canonical_table_path(path: &str) -> Result<String> {
    let canonical = canonical_source_path(path)?;
    let root = canonical.trim_end_matches('/');
    Ok(if root.is_empty() {
        "/".to_string()
    } else {
        root.to_string()
    })
}

/// No bucket parser is exported by lakesoul-common. This deliberately strict
/// metadata-local parser accepts only part-<nonempty>_<ASCII digits>[.<extension>]
/// filenames, matching the writer convention also used by IO's bucket helper.
/// It supports parquet/vortex and compound extensions without guessing a bucket
/// from directories, a bare numeric basename, or an unknown file naming scheme.
pub fn source_file_bucket(path: &str) -> Result<u32> {
    let name = path.rsplit('/').next().unwrap_or("");
    let body = name
        .strip_prefix("part-")
        .ok_or_else(|| conflict("unknown source filename bucket convention"))?;
    let (stem, extension) = body.split_once('.').unwrap_or((body, ""));
    if body.contains('.')
        && (extension.is_empty() || extension.split('.').any(str::is_empty))
    {
        return Err(conflict("invalid source filename extension"));
    }
    let (identity, bucket) = stem
        .rsplit_once('_')
        .ok_or_else(|| conflict("source filename has no explicit bucket"))?;
    if identity.is_empty()
        || bucket.is_empty()
        || !bucket.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(conflict("invalid source filename bucket"));
    }
    bucket
        .parse()
        .map_err(|_| conflict("source bucket exceeds u32"))
}

fn valid_component(component: &str) -> bool {
    !component.is_empty()
        && component != "."
        && component != ".."
        && !component.contains(['/', '\\', '\0'])
}

/// Missing legacy epoch properties mean epoch zero; an explicit malformed epoch
/// never does. Exact properties equality still fences any index config change.
fn index_epoch(properties: &Value) -> Result<i64> {
    if !properties.is_object() {
        return Err(conflict("source table properties must be an object"));
    }
    let epoch = match properties.get("vector_index_epoch") {
        None => 0,
        Some(Value::String(value)) => value
            .parse::<i64>()
            .map_err(|_| conflict("invalid vector_index_epoch"))?,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| conflict("invalid vector_index_epoch"))?,
    };
    if epoch < 0 {
        return Err(conflict("negative vector_index_epoch"));
    }
    Ok(epoch)
}

fn shard_files(table_path: &str, paths: &[String], bucket: u32) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    let prefix = format!("{}/", table_path.trim_end_matches('/'));
    for path in paths {
        if canonical_source_path(path)? != *path || !path.starts_with(&prefix) {
            return Err(conflict(
                "source file is noncanonical or outside the table authority/root",
            ));
        }
        if !seen.insert(path) {
            return Err(conflict("duplicate canonical source file"));
        }
        if source_file_bucket(path)? == bucket {
            result.push(path.clone());
        }
    }
    Ok(result)
}

fn ordered_files(paths: Vec<String>) -> Vec<IndexSourceFile> {
    paths
        .into_iter()
        .enumerate()
        .map(|(order, path)| IndexSourceFile {
            path,
            logical_file_order: order as u64,
        })
        .collect()
}

fn conflict(message: &str) -> LakeSoulMetaDataError {
    LakeSoulMetaDataError::CommitConflict(message.to_string())
}

/// Ordinary derived-index publication boundary. Call after the index commit
/// insert in its transaction; propagate validation errors and roll it back.
/// Native data publication remains independent. No independent proof write is exposed.
///
/// The table share lock fences schema/epoch changes and drops. Concurrent source
/// advances are still the caller's OCC/publication-fencing responsibility; a
/// proof never promises the partition cannot advance after validation.
/// How a publication treats a DATA frontier that moved past its captured
/// snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceFrontier {
    /// The proof must describe the current frontier exactly (inline and
    /// request-bound publications).
    Exact,
    /// The proof may describe an ancestor frontier: the row of its
    /// `source_partition_version` must still exist with exactly the captured
    /// snapshot UUIDs, and the current frontier must be at or past it. A
    /// background catch-up publishes index progress this way; readers compare
    /// the proof version with the live frontier and verify the difference
    /// instead of trusting the index, so a lagging proof can never claim
    /// coverage it does not have.
    AllowLag,
}

pub(crate) async fn record_source_in_transaction(
    tx: &Transaction<'_>,
    commit_id: i64,
    proof: &IndexSourceSnapshot,
    frontier: SourceFrontier,
) -> Result<()> {
    proof.validate()?;
    require_vector_metadata_writer(tx, VectorMetadataRelation::Source).await?;
    let table = tx
        .query_opt(
            "select table_path, table_schema, table_schema_arrow_ipc, \
         table_schema_arrow_ipc_json_hash, properties, partitions from public.table_info \
         where table_id = $1 for share",
            &[&proof.table_id],
        )
        .await?
        .ok_or_else(|| conflict("source table no longer exists"))?;
    let schema = IndexSourceSchema {
        table_schema: table.try_get(1)?,
        partition_spec: table.try_get(5)?,
        arrow_ipc: table.try_get::<_, Option<Vec<u8>>>(2)?.unwrap_or_default(),
        arrow_ipc_json_hash: table.try_get::<_, Option<String>>(3)?.unwrap_or_default(),
    };
    let properties: Value = table.try_get(4)?;
    if canonical_table_path(&table.try_get::<_, String>(0)?)? != proof.table_path
        || schema != proof.schema
        || stable_table_properties(&properties)
            != stable_table_properties(&proof.table_properties)
        || index_epoch(&properties)? != proof.index_epoch
    {
        return Err(conflict(
            "source table/schema/index epoch changed before publication",
        ));
    }
    let snapshot: Vec<Uuid> = match frontier {
        SourceFrontier::Exact => {
            let partition = tx.query_opt(
                "select version, snapshot from public.partition_info \
                 where table_id = $1 and partition_desc = $2 order by version desc limit 1 for share",
                &[&proof.table_id, &proof.partition_desc],
            ).await?.ok_or_else(|| conflict("source partition no longer exists"))?;
            let snapshot: Vec<Uuid> = partition.try_get(1)?;
            if partition.try_get::<_, i32>(0)? != proof.source_partition_version
                || snapshot != proof.snapshot_ids()?
            {
                return Err(conflict(
                    "source partition version or UUID order changed before publication",
                ));
            }
            snapshot
        }
        SourceFrontier::AllowLag => {
            // An ancestor proof is only accepted when the frontier row it
            // describes still exists unchanged and the live frontier has moved
            // forward from it. A reset (frontier behind the proof, or the row
            // gone) is refused exactly like the strict path.
            let current = tx.query_opt(
                "select version from public.partition_info \
                 where table_id = $1 and partition_desc = $2 order by version desc limit 1 for share",
                &[&proof.table_id, &proof.partition_desc],
            ).await?.ok_or_else(|| conflict("source partition no longer exists"))?;
            let current_version: i32 = current.try_get(0)?;
            if current_version < proof.source_partition_version {
                return Err(conflict(
                    "source partition version moved backwards before publication",
                ));
            }
            let historical = tx
                .query_opt(
                    "select snapshot from public.partition_info \
                 where table_id = $1 and partition_desc = $2 and version = $3 for share",
                    &[
                        &proof.table_id,
                        &proof.partition_desc,
                        &proof.source_partition_version,
                    ],
                )
                .await?
                .ok_or_else(|| {
                    conflict("source partition of the captured version no longer exists")
                })?;
            let snapshot: Vec<Uuid> = historical.try_get(0)?;
            if snapshot != proof.snapshot_ids()? {
                return Err(conflict(
                    "source partition snapshot of the captured version changed",
                ));
            }
            snapshot
        }
    };
    let shard = tx.query_opt(
        "select s.kind, s.index_prefix from public.index_commit c \
         join public.index_shard s on s.shard_id = c.shard_id \
         where c.commit_id = $1 and c.superseded_at is null \
         and not exists (select 1 from public.index_commit newer where newer.shard_id = c.shard_id \
           and (newer.generation, newer.version) > (c.generation, c.version)) for share of c, s",
        &[&commit_id],
    ).await?.ok_or_else(|| conflict("source proof requires the current index commit"))?;
    if shard.try_get::<_, String>(0)? != "vector"
        || shard.try_get::<_, String>(1)? != proof.index_prefix()?
    {
        return Err(conflict(
            "source proof does not belong to the target vector shard",
        ));
    }
    let found: i64 = tx
        .query_one(
            "select pg_catalog.count(*) from public.data_commit_info where table_id = $1 \
         and partition_desc = $2 and commit_id = any($3::pg_catalog.uuid[])",
            &[&proof.table_id, &proof.partition_desc, &snapshot],
        )
        .await?
        .try_get(0)?;
    if found != snapshot.len() as i64 {
        return Err(conflict("source snapshot references missing data commits"));
    }
    // UUID snapshot ordinal, then file ordinal is the metadata precedence. Do
    // not order by timestamps, UUID value, path names, or segment birth_version.
    let rows = tx
        .query(
            "select f.path, pg_catalog.lower(f.file_op) as op \
         from pg_catalog.unnest($3::pg_catalog.uuid[]) with ordinality s(commit_id, snapshot_ord) \
         join public.data_commit_info d on d.table_id = $1 and d.partition_desc = $2 \
           and d.commit_id = s.commit_id \
         cross join lateral pg_catalog.unnest(d.file_ops) with ordinality \
           f(path, file_op, size, file_exist_cols, file_ord) \
         order by s.snapshot_ord, f.file_ord",
            &[&proof.table_id, &proof.partition_desc, &snapshot],
        )
        .await?;
    let mut seen = HashSet::new();
    let mut active = Vec::new();
    for row in rows.iter().rev() {
        let path = canonical_source_path(&row.try_get::<_, String>(0)?)?;
        let op: String = row.try_get(1)?;
        if op != "add" && op != "del" {
            return Err(conflict("unknown source file operation"));
        }
        if seen.insert(path.clone()) && op == "add" {
            active.push(path);
        }
    }
    active.reverse();
    if ordered_files(shard_files(&proof.table_path, &active, proof.bucket_id)?)
        != proof.source_files
    {
        return Err(conflict(
            "source active-file coverage or logical metadata order changed",
        ));
    }
    let json = serde_json::to_value(proof)?;
    // No upsert: attaching another (even identical) proof is a publication bug.
    tx.execute(
        "insert into public.index_source_snapshot \
         (commit_id, table_id, partition_desc, column_name, bucket_id, source_partition_version, \
          index_epoch, schema_identity, codebook_id, protocol_version, visibility_complete, \
          cdc_visibility_complete, proof, table_guard) \
         select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13, \
            pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_object( \
              'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
              'ipc',pg_catalog.encode(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea),'hex'), \
              'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
              'properties',(t.properties::pg_catalog.jsonb - 'vector_index_epoch' - 'vector_index_available'))::pg_catalog.text,'UTF8')) \
          from public.table_info t where t.table_id=$2",
        &[&commit_id, &proof.table_id, &proof.partition_desc, &proof.column,
          &i64::from(proof.bucket_id), &proof.source_partition_version, &proof.index_epoch,
          &proof.schema_identity, &proof.codebook_id, &proof.protocol_version,
          &proof.visibility_complete, &proof.cdc_visibility_complete, &json],
    ).await?;
    Ok(())
}

/// Copy immutable evidence from the exact predecessor of an encoded physical
/// replacement. Caller holds vector table/prefix locks and has inserted `new_id`.
/// Unlike ordinary publication, this does not claim to catch native DATA up:
/// native partition versions may advance, and readers still enforce exact/tail
/// eligibility. No caller-supplied replacement proof is accepted.
pub(crate) async fn record_derived_source_from_current(
    tx: &Transaction<'_>,
    new_id: i64,
    predecessor_id: i64,
    cut_id: i64,
    table_id: &str,
    partition_desc: &str,
    index_prefix: &str,
    epoch: i64,
) -> Result<()> {
    require_vector_metadata_writer(tx, VectorMetadataRelation::Source).await?;
    let rows=tx.query(
        "select p.commit_id,case when pg_catalog.octet_length(p.proof::pg_catalog.text)<=8388608 then p.proof else null end,p.protocol_version,p.visibility_complete,p.table_id,p.partition_desc,p.index_epoch,p.schema_identity,p.codebook_id, \
         coalesce(p.table_guard=pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_object( \
          'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
          'ipc',pg_catalog.encode(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea),'hex'), \
          'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
          'properties',(t.properties::pg_catalog.jsonb - 'vector_index_epoch' - 'vector_index_available'))::pg_catalog.text,'UTF8')),false),s.kind,s.index_prefix,pg_catalog.octet_length(p.proof::pg_catalog.text)::pg_catalog.int8 \
         ,p.cdc_visibility_complete \
         from public.index_source_snapshot p join public.index_commit c on c.commit_id=p.commit_id \
         join public.index_shard s on s.shard_id=c.shard_id join public.table_info t on t.table_id=p.table_id \
         where p.commit_id=any($1::pg_catalog.int8[])",
        &[&vec![cut_id,predecessor_id]],
    ).await?;
    let mut proofs = std::collections::HashMap::new();
    for row in rows {
        let id: i64 = row.try_get(0)?;
        if row.try_get::<_, i64>(12)? > 8 * 1024 * 1024 {
            return Err(conflict(
                "derived source proof exceeds publication metadata budget",
            ));
        }
        let proof: IndexSourceSnapshot = serde_json::from_value(row.try_get(1)?)?;
        proof.validate()?;
        if row.try_get::<_, i32>(2)? != INDEX_SOURCE_PROTOCOL_VERSION
            || !row.try_get::<_, bool>(3)?
            || row.try_get::<_, String>(4)? != proof.table_id
            || row.try_get::<_, String>(5)? != proof.partition_desc
            || row.try_get::<_, i64>(6)? != proof.index_epoch
            || row.try_get::<_, String>(7)? != proof.schema_identity
            || row.try_get::<_, String>(8)? != proof.codebook_id
            || !row.try_get::<_, bool>(9)?
            || row.try_get::<_, bool>(13)? != proof.cdc_visibility_complete
            || row.try_get::<_, String>(10)? != "vector"
            || row.try_get::<_, String>(11)? != index_prefix
            || !proof.visibility_complete
            || proof.table_id != table_id
            || proof.partition_desc != partition_desc
            || proof.index_epoch != epoch
            || proof.index_prefix()? != index_prefix
        {
            return Err(conflict(
                "encoded replacement source identity/definition/epoch is no longer valid",
            ));
        }
        proofs.insert(id, proof);
    }
    let cut = proofs.get(&cut_id).ok_or_else(|| {
        conflict("encoded replacement cut has no complete current-protocol source proof")
    })?;
    let current=proofs.get(&predecessor_id).ok_or_else(||conflict("encoded replacement predecessor has no complete current-protocol source proof"))?;
    if cut.schema != current.schema
        || stable_table_properties(&cut.table_properties)
            != stable_table_properties(&current.table_properties)
        || cut.schema_identity != current.schema_identity
        || cut.codebook_id != current.codebook_id
        || cut.column != current.column
        || cut.bucket_id != current.bucket_id
        || current.source_partition_version < cut.source_partition_version
        || !current
            .metadata_snapshot
            .starts_with(&cut.metadata_snapshot)
        || !current.source_files.starts_with(&cut.source_files)
    {
        return Err(conflict(
            "encoded replacement crossed incompatible source lineage",
        ));
    }
    let valid:bool=tx.query_one(
        "select exists(select 1 from public.index_commit n join public.index_commit p on p.shard_id=n.shard_id \
         where n.commit_id=$1 and p.commit_id=$2 and n.generation=p.generation \
         and n.version=p.version+1 and n.header=p.header and not exists( \
          select 1 from public.index_commit later where later.shard_id=n.shard_id \
           and(later.generation,later.version)>(n.generation,n.version)))",
        &[&new_id,&predecessor_id],
    ).await?.try_get(0)?;
    if !valid {
        return Err(conflict(
            "encoded replacement proof must derive from its exact current predecessor",
        ));
    }
    let inserted=tx.execute(
        "insert into public.index_source_snapshot(commit_id,table_id,partition_desc,column_name,bucket_id, \
         source_partition_version,index_epoch,schema_identity,codebook_id,protocol_version,visibility_complete, \
         cdc_visibility_complete,proof,table_guard) \
         select $1,table_id,partition_desc,column_name,bucket_id,source_partition_version,index_epoch, \
          schema_identity,codebook_id,protocol_version,visibility_complete,cdc_visibility_complete,proof,table_guard \
         from public.index_source_snapshot where commit_id=$2",
        &[&new_id,&predecessor_id],
    ).await?;
    if inserted != 1 {
        return Err(conflict(
            "encoded replacement predecessor proof disappeared",
        ));
    }
    Ok(())
}

/// A small catalog head. Neither this query nor proof lookup selects segments.
#[derive(Debug, Clone)]
pub struct IndexSourceHead {
    pub shard_id: i64,
    pub commit_id: i64,
    pub generation: i64,
    pub version: i64,
    pub mutation_head: Option<String>,
    pub mutation_records: i32,
    /// None for a legacy commit. Never synthesize proof from segment coverage.
    pub source: Option<IndexSourceSnapshot>,
}

/// Immutable head identity plus the current source frontier, without proof JSON
/// or cumulative segments. A token never establishes row visibility by itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSourceHeadToken {
    pub commit_id: i64,
    pub generation: i64,
    pub version: i64,
    pub protocol_version: Option<i32>,
    pub source_partition_version: Option<i32>,
    pub current_partition_version: Option<i32>,
    pub index_epoch: Option<i64>,
    pub codebook_id: Option<String>,
    pub visibility_complete: bool,
    pub table_guard_current: bool,
}

/// Reads always use the primary pool (RW), bypassing replica lag and TTL caches.
/// Construct with `metadata.pooled_client().lock().await.clone()`: the pool is an
/// Arc<Mutex<PooledClient>>, not a PooledClient itself. Apply the migration first.
#[derive(Debug, Clone)]
pub struct IndexSourceStore {
    client: PooledClient,
}

impl IndexSourceStore {
    pub fn new(client: PooledClient) -> Self {
        Self { client }
    }

    /// Query cache consumers use this small primary-consistent token first and
    /// fetch immutable proof/payload only when its commit identity changes.
    pub async fn head_token(
        &self,
        index_prefix: &str,
    ) -> Result<Option<IndexSourceHeadToken>> {
        self.client
            .query_opt(SOURCE_HEAD_TOKEN_SQL, QueryType::RW, &[&index_prefix])
            .await?
            .as_ref()
            .map(decode_head_token)
            .transpose()
    }

    /// Batch all shard head checks in one primary round trip.
    pub async fn head_tokens(
        &self,
        prefixes: &[String],
    ) -> Result<std::collections::HashMap<String, IndexSourceHeadToken>> {
        if prefixes.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        self.client
            .query(SOURCE_HEAD_TOKENS_SQL, QueryType::RW, &[&prefixes])
            .await?
            .iter()
            .map(|row| Ok((row.try_get("index_prefix")?, decode_head_token(row)?)))
            .collect()
    }

    /// Reconcile vector proofs after a native schema/property change without
    /// installing triggers or changing the native publication transaction.
    pub async fn has_stale_partition_head(
        &self,
        table_id: &str,
        partition_desc: &str,
        source_version: i32,
        index_epoch: i64,
    ) -> Result<bool> {
        Ok(self.client.query_opt(
            secured_source_query!("select exists (select 1 from index_source_snapshot p \
             join public.index_commit c on c.commit_id=p.commit_id \
             join public.index_shard s on s.shard_id=c.shard_id and s.kind='vector' \
             join public.table_info t on t.table_id=p.table_id \
             where p.table_id=$1 and p.partition_desc=$2 and c.superseded_at is null \
               and not exists(select 1 from public.index_commit newer where newer.shard_id=c.shard_id \
                   and newer.superseded_at is null and (newer.generation,newer.version)>(c.generation,c.version)) \
               and not exists(select 1 from public.index_drop d where d.kind=s.kind and d.index_prefix=s.index_prefix) \
               and (p.source_partition_version<>$3 or p.index_epoch<>$4 or not p.visibility_complete \
                 or p.protocol_version<>$5 or p.table_guard is distinct from pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_object( \
                   'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions, \
                   'ipc',pg_catalog.encode(coalesce(t.table_schema_arrow_ipc,''::pg_catalog.bytea),'hex'), \
                   'hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
                   'properties',(t.properties::pg_catalog.jsonb - 'vector_index_epoch' - 'vector_index_available'))::pg_catalog.text,'UTF8'))))"),
            QueryType::RW, &[&table_id,&partition_desc,&source_version,&index_epoch,&INDEX_SOURCE_PROTOCOL_VERSION],
        ).await?.map(|row| row.get(0)).unwrap_or(false))
    }

    /// Fetch exact proof CIDs in one primary statement. Missing, hidden, and
    /// pre-protocol proofs remain absent; a newer proof is never substituted.
    /// Oversized batches fail closed so the caller can use its existing fallback.
    pub async fn lookup_many(
        &self,
        commit_ids: &[i64],
    ) -> Result<std::collections::HashMap<i64, IndexSourceSnapshot>> {
        if commit_ids.len() > MAX_VECTOR_PROOF_LOOKUP_RAW_IDS {
            return Err(conflict("vector source proof batch exceeds raw CID budget"));
        }
        if commit_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let mut seen = HashSet::with_capacity(commit_ids.len());
        let unique = commit_ids
            .iter()
            .copied()
            .filter(|commit_id| seen.insert(*commit_id))
            .collect::<Vec<_>>();
        if unique.len() > MAX_VECTOR_PROOF_LOOKUP_IDS {
            return Err(conflict("vector source proof batch exceeds CID budget"));
        }
        let rows = self
            .client
            .query(
                secured_source_query!(
                    r#", requested as materialized (
                         select distinct pg_catalog.unnest($1::pg_catalog.int8[]) as requested_id
                     ), matched as not materialized (
                         select proof.*, pg_catalog.octet_length(proof.proof::pg_catalog.text)::pg_catalog.int8 as proof_bytes
                         from requested join index_source_snapshot proof
                           on proof.commit_id = requested.requested_id
                         where proof.protocol_version = $5
                     ), budget as materialized (
                         select (pg_catalog.count(*) > $2::pg_catalog.int8
                           or coalesce(pg_catalog.sum(proof_bytes), 0::pg_catalog.numeric) > $3::pg_catalog.int8
                           or coalesce(pg_catalog.max(proof_bytes), 0::pg_catalog.int8) > $4::pg_catalog.int8) as over_budget
                         from matched
                     ) select p.commit_id,
                         case when budget.over_budget then null::pg_catalog.jsonb else p.proof end as proof,
                         p.table_id, p.partition_desc, p.column_name, p.bucket_id,
                         p.source_partition_version, p.index_epoch, p.schema_identity, p.codebook_id,
                         p.protocol_version, p.visibility_complete,
                         p.cdc_visibility_complete, budget.over_budget
                     from matched p cross join budget"#
                ),
                QueryType::RW,
                &[
                    &unique,
                    &(MAX_VECTOR_PROOF_LOOKUP_IDS as i64),
                    &MAX_VECTOR_PROOF_LOOKUP_BYTES,
                    &MAX_VECTOR_PROOF_LOOKUP_SINGLE_BYTES,
                    &INDEX_SOURCE_PROTOCOL_VERSION,
                ],
            )
            .await?;
        let mut proofs = std::collections::HashMap::with_capacity(rows.len());
        for row in &rows {
            if row.try_get::<_, bool>("over_budget")? {
                return Err(conflict("vector source proof batch exceeds byte budget"));
            }
            let commit_id: i64 = row.try_get("commit_id")?;
            proofs.insert(commit_id, decode_proof(row)?);
        }
        Ok(proofs)
    }

    /// Scalar compatibility path and test oracle for exact source proofs.
    pub async fn lookup(&self, commit_id: i64) -> Result<Option<IndexSourceSnapshot>> {
        self.client.query_opt(
            secured_source_query!("select proof, table_id, partition_desc, column_name, bucket_id, \
             source_partition_version, index_epoch, schema_identity, codebook_id, \
             protocol_version, visibility_complete, cdc_visibility_complete from index_source_snapshot where commit_id = $1 and protocol_version = $2"),
            QueryType::RW, &[&commit_id, &INDEX_SOURCE_PROTOCOL_VERSION],
        ).await?.as_ref().map(decode_proof).transpose()
    }

    /// Worker-side proof budget, checked by PostgreSQL before transferring JSON.
    /// This does not change ordinary source publication or proof validation.
    pub async fn lookup_bounded(
        &self,
        commit_id: i64,
        max_bytes: u64,
    ) -> Result<Option<IndexSourceSnapshot>> {
        let max_bytes = i64::try_from(max_bytes)
            .map_err(|_| conflict("source proof budget overflow"))?;
        if max_bytes <= 0 {
            return Err(conflict("source proof budget must be positive"));
        }
        let row=self.client.query_opt(
            secured_source_query!("select case when pg_catalog.octet_length(proof::pg_catalog.text)::pg_catalog.int8<=$3 then proof else null end as proof,table_id,partition_desc,column_name,bucket_id, \
             source_partition_version,index_epoch,schema_identity,codebook_id,protocol_version,visibility_complete,cdc_visibility_complete,pg_catalog.octet_length(proof::pg_catalog.text)::pg_catalog.int8 as proof_bytes \
             from index_source_snapshot where commit_id=$1 and protocol_version=$2"),
            QueryType::RW,&[&commit_id,&INDEX_SOURCE_PROTOCOL_VERSION,&max_bytes],
        ).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.try_get::<_, i64>("proof_bytes")? > max_bytes {
            return Err(conflict(
                "source proof exceeds bounded worker metadata budget",
            ));
        }
        Ok(Some(decode_proof(&row)?))
    }

    /// `index_prefix` is the catalog's already normalized store-relative prefix.
    pub async fn head(&self, index_prefix: &str) -> Result<Option<IndexSourceHead>> {
        let row = self
            .client
            .query_opt(
                secured_source_query!(
                    "select c.shard_id, c.commit_id, c.generation, c.version, \
             c.mutation_head, c.mutation_records, p.proof, p.table_id, p.partition_desc, \
             p.column_name, p.bucket_id, p.source_partition_version, p.index_epoch, \
             p.schema_identity, p.codebook_id, p.protocol_version, p.visibility_complete, \
             p.cdc_visibility_complete \
             from public.index_shard s join public.index_commit c on c.shard_id = s.shard_id \
             left join index_source_snapshot p on p.commit_id = c.commit_id \
             where s.kind = 'vector' and s.index_prefix = $1 and c.superseded_at is null \
             and not exists (select 1 from public.index_drop d \
               where d.kind = s.kind and d.index_prefix = s.index_prefix) \
             order by c.generation desc, c.version desc limit 1"
                ),
                QueryType::RW,
                &[&index_prefix],
            )
            .await?;
        row.map(|row| {
            Ok(IndexSourceHead {
                shard_id: row.try_get("shard_id")?,
                commit_id: row.try_get("commit_id")?,
                generation: row.try_get("generation")?,
                version: row.try_get("version")?,
                mutation_head: row.try_get("mutation_head")?,
                mutation_records: row.try_get("mutation_records")?,
                source: if row.try_get::<_, Option<Value>>("proof")?.is_some() {
                    Some(decode_proof(&row)?)
                } else {
                    None
                },
            })
        })
        .transpose()
    }
}

fn decode_head_token(row: &Row) -> Result<IndexSourceHeadToken> {
    Ok(IndexSourceHeadToken {
        commit_id: row.try_get("commit_id")?,
        generation: row.try_get("generation")?,
        version: row.try_get("version")?,
        protocol_version: row.try_get("protocol_version")?,
        source_partition_version: row.try_get("source_partition_version")?,
        current_partition_version: row.try_get("current_partition_version")?,
        index_epoch: row.try_get("index_epoch")?,
        codebook_id: row.try_get("codebook_id")?,
        visibility_complete: row.try_get("visibility_complete")?,
        table_guard_current: row.try_get("table_guard_current")?,
    })
}

pub(crate) fn decode_proof(row: &Row) -> Result<IndexSourceSnapshot> {
    let proof: IndexSourceSnapshot = serde_json::from_value(row.try_get("proof")?)?;
    proof.validate()?;
    if row.try_get::<_, String>("table_id")? != proof.table_id
        || row.try_get::<_, String>("partition_desc")? != proof.partition_desc
        || row.try_get::<_, String>("column_name")? != proof.column
        || row.try_get::<_, i64>("bucket_id")? != i64::from(proof.bucket_id)
        || row.try_get::<_, i32>("source_partition_version")?
            != proof.source_partition_version
        || row.try_get::<_, i64>("index_epoch")? != proof.index_epoch
        || row.try_get::<_, String>("schema_identity")? != proof.schema_identity
        || row.try_get::<_, String>("codebook_id")? != proof.codebook_id
        || row.try_get::<_, i32>("protocol_version")? != proof.protocol_version
        || row.try_get::<_, bool>("visibility_complete")? != proof.visibility_complete
        || row.try_get::<_, bool>("cdc_visibility_complete")?
            != proof.cdc_visibility_complete
    {
        return Err(conflict("source proof columns disagree with JSON proof"));
    }
    Ok(proof)
}

#[cfg(test)]
#[path = "../tests/support/vector_metadata.rs"]
mod vector_metadata_fixture;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_batch_head_tokens_match_individual_heads() -> Result<()> {
        let client = crate::MetaDataClient::from_env().await?;
        let pool = client.pooled_client().lock().await.clone();
        let mut connection = pool.get(QueryType::RW).await?;
        let mut tx = connection.transaction().await?;
        let schema = format!("vector_head_test_{}", Uuid::new_v4().simple());
        tx.batch_execute(&format!(
            "create schema {schema}; set local search_path to {schema}, pg_catalog;
             create table table_info (
                table_id text primary key, table_path text, table_schema text, partitions text,
                table_schema_arrow_ipc bytea, table_schema_arrow_ipc_json_hash text,
                properties json
             );
             create table partition_info (table_id text, partition_desc text, version integer);
             create table index_shard (shard_id bigint primary key, kind text, index_prefix text);
             create table index_commit (
                commit_id bigint primary key, shard_id bigint, generation bigint, version bigint,
                superseded_at timestamptz
             );
             create table index_lease (lease_id bigint);
             create table index_read_lease (lease_id bigint);
             create table index_drop (kind text, index_prefix text);"
        ))
        .await?;
        for ddl in [
            vector_metadata_fixture::source_and_queue_ddl(),
            vector_metadata_fixture::security_ddl(),
        ] {
            tx.batch_execute(ddl).await?;
        }
        tx.batch_execute(
            "insert into table_info values ('table', '/tmp/table', '[]', ';', null, null, '{}');
             insert into partition_info values ('table', '-5', 2), ('table', '-5', 3);
             insert into index_shard values (1, 'vector', 'historical'), (2, 'vector', 'no-proof'),
                 (3, 'vector', 'new-generation'), (4, 'vector', 'dropped'), (5, 'text', 'text');
             insert into index_commit values
                 (1,1,1,1,null), (2,1,1,2,null), (3,1,1,3,null),
                 (4,2,1,1,null), (5,2,1,2,null),
                 (6,3,1,99,clock_timestamp()), (7,3,2,1,null),
                 (8,4,1,1,null), (9,5,1,1,null);
             insert into index_drop values ('vector', 'dropped'), ('text', 'historical');
             insert into index_source_snapshot (
                 commit_id, table_id, partition_desc, column_name, bucket_id,
                 source_partition_version, index_epoch, schema_identity, codebook_id,
                 protocol_version, visibility_complete, proof, table_guard
             ) select cid, 'table', '-5', 'vec', 0, 2, 0, 'schema', 'codebook', 3, true, '{}',
                 sha256(convert_to(jsonb_build_object(
                     'path',t.table_path,'schema',t.table_schema,'partitions',t.partitions,
                     'ipc','','hash','','properties',t.properties::jsonb)::text,'UTF8'))
             from table_info t cross join unnest(array[1,2,3,4,7,8]) c(cid);",
        )
        .await?;

        // The production trust anchor is public. Replace only that qualifier
        // when executing the real queries over this transaction-private schema.
        let single_sql = SOURCE_HEAD_TOKEN_SQL.replace("public.", &format!("{schema}."));
        let batch_sql = SOURCE_HEAD_TOKENS_SQL.replace("public.", &format!("{schema}."));
        let prefixes: Vec<_> = [
            "historical",
            "no-proof",
            "new-generation",
            "dropped",
            "text",
            "absent",
            "historical",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let batch = tx
            .query(batch_sql.as_str(), &[&prefixes])
            .await?
            .iter()
            .map(|row| Ok((row.try_get("index_prefix")?, decode_head_token(row)?)))
            .collect::<Result<std::collections::HashMap<String, IndexSourceHeadToken>>>(
            )?;
        assert_eq!(batch.len(), 3);
        for prefix in &prefixes {
            let single = tx
                .query_opt(single_sql.as_str(), &[prefix])
                .await?
                .as_ref()
                .map(decode_head_token)
                .transpose()?;
            assert_eq!(batch.get(prefix), single.as_ref());
        }
        let historical = &batch["historical"];
        assert_eq!(historical.commit_id, 3);
        assert_eq!(historical.source_partition_version, Some(2));
        assert_eq!(historical.current_partition_version, Some(3));
        assert!(historical.table_guard_current && historical.visibility_complete);
        assert_eq!(batch["no-proof"].commit_id, 5);
        assert_eq!(batch["no-proof"].protocol_version, None);
        assert_eq!(batch["new-generation"].generation, 2);
        assert!(batch["new-generation"].visibility_complete);

        // These grants affect only the UUID-private fixture ledger. Read access
        // alone is fine; table or column writes cannot authorize a proof or GC.
        tx.batch_execute("grant select on index_commit, index_shard to public")
            .await?;
        let gc_sql =
            VECTOR_GC_METADATA_SECURED_SQL.replace("public.", &format!("{schema}."));
        assert!(tx.query_one(gc_sql.as_str(), &[]).await?.get::<_, bool>(0));
        for grant in [
            "grant delete on index_commit to public",
            "grant update(version) on index_commit to public",
            "grant insert on index_shard to public",
            "grant trigger on index_shard to public",
        ] {
            let attempt = tx.transaction().await?;
            attempt.batch_execute(grant).await?;
            assert!(
                !attempt
                    .query_one(gc_sql.as_str(), &[])
                    .await?
                    .get::<_, bool>(0)
            );
            let first = attempt
                .query_one(single_sql.as_str(), &[&"historical"])
                .await?;
            let first = decode_head_token(&first)?;
            assert!(!first.visibility_complete && !first.table_guard_current);
            assert_eq!(first.protocol_version, None);
            let batch = attempt.query(batch_sql.as_str(), &[&prefixes]).await?;
            for head in &batch {
                let head = decode_head_token(head)?;
                assert!(!head.visibility_complete && !head.table_guard_current);
                assert_eq!(head.protocol_version, None);
            }
            attempt.rollback().await?;
        }
        for grant in [
            "grant delete on index_read_lease to public",
            "grant update(lease_id) on index_lease to public",
            "grant insert on index_drop to public",
        ] {
            let attempt = tx.transaction().await?;
            attempt.batch_execute(grant).await?;
            assert!(
                !attempt
                    .query_one(gc_sql.as_str(), &[])
                    .await?
                    .get::<_, bool>(0)
            );
            attempt.rollback().await?;
        }

        // The production RBAC script keeps tenant INSERT/UPDATE/DELETE grants
        // on these shared tables, because tenants maintain their own text
        // indexes and remove their ledger rows when dropping a table or index.
        // Its kind-scoped INSERT/UPDATE restrictive policies keep vector rows
        // service-owned instead.  Simulate that installation: the ledger must
        // stay trusted while those exact policies are present, and lose trust
        // as soon as one is missing.
        let ledger_grants = "grant select, insert, update, delete on \
             index_commit, index_shard, index_lease, index_read_lease, index_drop \
             to public";
        let ledger_policies = "
             alter table index_shard enable row level security;
             alter table index_commit enable row level security;
             alter table index_lease enable row level security;
             alter table index_read_lease enable row level security;
             alter table index_drop enable row level security;
             create policy index_shard_vector_insert_acl on index_shard as restrictive
                 for insert to public with check (kind <> 'vector');
             create policy index_shard_vector_update_acl on index_shard as restrictive
                 for update to public using (kind <> 'vector')
                 with check (kind <> 'vector');
             create policy index_commit_vector_insert_acl on index_commit as restrictive
                 for insert to public with check (not exists (
                     select 1 from index_shard s
                     where s.shard_id = index_commit.shard_id and s.kind = 'vector'));
             create policy index_commit_vector_update_acl on index_commit as restrictive
                 for update to public using (not exists (
                     select 1 from index_shard s
                     where s.shard_id = index_commit.shard_id and s.kind = 'vector'))
                 with check (not exists (
                     select 1 from index_shard s
                     where s.shard_id = index_commit.shard_id and s.kind = 'vector'));
             comment on policy index_shard_vector_insert_acl on index_shard
                 is 'LakeSoul vector ledger security v1';
             comment on policy index_shard_vector_update_acl on index_shard
                 is 'LakeSoul vector ledger security v1';
             comment on policy index_commit_vector_insert_acl on index_commit
                 is 'LakeSoul vector ledger security v1';
             comment on policy index_commit_vector_update_acl on index_commit
                 is 'LakeSoul vector ledger security v1'";
        tx.batch_execute(ledger_grants).await?;
        tx.batch_execute(ledger_policies).await?;
        assert!(tx.query_one(gc_sql.as_str(), &[]).await?.get::<_, bool>(0));
        let head = tx.query_one(single_sql.as_str(), &[&"historical"]).await?;
        let head = decode_head_token(&head)?;
        assert!(head.visibility_complete && head.table_guard_current);

        tx.batch_execute("drop policy index_commit_vector_update_acl on index_commit")
            .await?;
        assert!(!tx.query_one(gc_sql.as_str(), &[]).await?.get::<_, bool>(0));
        let head = tx.query_one(single_sql.as_str(), &[&"historical"]).await?;
        let head = decode_head_token(&head)?;
        assert!(!head.visibility_complete && !head.table_guard_current);
        assert_eq!(head.protocol_version, None);

        tx.rollback().await?;
        Ok(())
    }
}
